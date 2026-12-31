package com.thegucki.guckidb.table;

import com.thegucki.guckidb.index.BTreeIndex;
import com.thegucki.guckidb.storage.*;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.*;

public class Table implements AutoCloseable {
    public record TableStats(
            int dataPages, int indexPages, int liveRows,
            int tombstonedSlots, long walBytes,
            BufferPoolManager.Stats dataPool,
            BufferPoolManager.Stats indexPool
    ) {}
    public record CompactResult(
            int liveRows, int reclaimedTombstones,
            int oldDataPages, int newDataPages,
            int oldIndexPages, int newIndexPages
    ) {}
    public record PendingOp(WriteAheadLog.OpType opType, int key, String value) {}

    private boolean inTransaction = false;
    private int activeTxId = -1;
    private int nextTxId = 1;
    private final List<PendingOp> pendingOps = new ArrayList<>();
    // uncommited overlay. key -> new value (null means deleted in this tx)
    private final Map<Integer, String> pendingOverlay = new HashMap<>();

    private final Path dir;
    private final int poolSize;

    private DiskManager dataDisk;
    private DiskManager indexDisk;
    private BufferPoolManager dataBpm;
    private BufferPoolManager indexBpm;
    private BTreeIndex treeIndex;
    private final WriteAheadLog wal;

    private int currentDataPageId;

    private Table(Path dir, int poolSize) throws IOException {
        this.dir = dir;
        this.poolSize = poolSize;
        
        openStorage();

        this.wal = new WriteAheadLog(dir.resolve("wal.log"));
        recoverFromWal();
    }

    public static Table openOrCreate(Path dir, int poolSize) throws IOException {
        return new Table(dir, poolSize);
    }

    public void insert(int key, String value) throws IOException {
        if (get(key) != null) {
            throw new IllegalArgumentException("Key already exists: " + key);
        }
        if (inTransaction) {
            wal.logInsert(activeTxId, key, value);
            pendingOps.add(new PendingOp(WriteAheadLog.OpType.INSERT, key, value));
            pendingOverlay.put(key, value);
            return;
        }
        int txId = nextTxId++;
        wal.logBegin(txId);
        wal.logInsert(txId, key, value);
        wal.logCommit(txId);
        applyInsertOrReplace(key, value);
    }

    public boolean upsert(int key, String value) throws IOException {
        boolean exists = get(key) != null;
        if (inTransaction) {
            WriteAheadLog.OpType op = exists ? WriteAheadLog.OpType.UPDATE : WriteAheadLog.OpType.INSERT;
            if (exists) {
                wal.logUpdate(activeTxId, key, value);
            } else {
                wal.logInsert(activeTxId, key, value);
            }
            pendingOps.add(new PendingOp(op, key, value));
            pendingOverlay.put(key, value);
            return exists;
        }
        int txId = nextTxId++;
        wal.logBegin(txId);

        if (exists) {
            wal.logUpdate(txId, key, value);
        } else {
            wal.logInsert(txId, key, value);
        }
        wal.logCommit(txId);
        applyInsertOrReplace(key, value);
        return exists;
    }

    public boolean delete(int key) throws IOException {
        if (get(key) == null) return false;

        if (inTransaction) {
            wal.logDelete(activeTxId, key);
            pendingOps.add(new PendingOp(WriteAheadLog.OpType.DELETE, key, null));
            pendingOverlay.put(key, null);
            return true;
        }

        int txId = nextTxId++;
        wal.logBegin(txId);
        wal.logDelete(txId, key);
        wal.logCommit(txId);
        return applyDelete(key);
    }

    public boolean update(int key, String newValue) throws IOException {
        if (get(key) == null) return false;

        if (inTransaction) {
            wal.logUpdate(activeTxId, key, newValue);
            pendingOps.add(new PendingOp(WriteAheadLog.OpType.UPDATE, key, newValue));
            pendingOverlay.put(key, newValue);
            return true;
        }
        int txId = nextTxId++;
        wal.logBegin(txId);
        wal.logUpdate(txId, key, newValue);
        wal.logCommit(txId);
        return applyUpdate(key, newValue);
    }

    public void begin() throws IOException {
        if (inTransaction) {
            throw new IllegalStateException("Transaction already active");
        }
        activeTxId = nextTxId++;
        inTransaction = true;
        pendingOps.clear();
        pendingOverlay.clear();
        wal.logBegin(activeTxId);
    }

    public void commit() throws IOException {
        if (!inTransaction) {
            throw new IllegalStateException("No active transaction to commit");
        }
        wal.logCommit(activeTxId);

        for (PendingOp op : pendingOps) {
            switch (op.opType()) {
                case INSERT -> applyInsertOrReplace(op.key(), op.value());
                case UPDATE -> applyUpdate(op.key(), op.value());
                case DELETE -> applyDelete(op.key());
                default -> {}
            }
        }

        clearTransactionState();
    }

    public void rollback() throws IOException {
        if (!inTransaction) {
            throw new IllegalStateException("No active transaction to rollback");
        }
        wal.logRollback(activeTxId);
        clearTransactionState();
    }

    public String get(int key) throws IOException {
        if (inTransaction && pendingOverlay.containsKey(key)) {
            return pendingOverlay.get(key);
        }
        BTreeIndex.RecordId rid = treeIndex.search(key);
        if (rid == null) return null;

        Page dataPageRaw = dataBpm.fetchPage(rid.pageId());
        SlottedPage slottedPage = new SlottedPage(dataPageRaw);
        String value = slottedPage.getString(rid.slotId());
        dataBpm.unpinPage(rid.pageId(), false);
        return value;
    }

    public List<String> rangeScan(int startKey, int endKey) throws IOException {
        List<BTreeIndex.RecordId> recordIds = treeIndex.rangeScan(startKey, endKey);
        List<String> results = new ArrayList<>(recordIds.size());

        for (BTreeIndex.RecordId rid : recordIds) {
            Page dataPageRaw = dataBpm.fetchPage(rid.pageId());
            SlottedPage slottedPage = new SlottedPage(dataPageRaw);
            String value = slottedPage.getString(rid.slotId());
            dataBpm.unpinPage(rid.pageId(), false);
            if (value != null) results.add(value);
        }
        return results;
    }

    public void flush() throws IOException {
        if (inTransaction) {
            throw new IllegalStateException("Cannot flush while a transaction is active");
        }
        dataBpm.flushAllPages();
        indexBpm.flushAllPages();
        wal.clear();
    }

    public TableStats stats() throws IOException {
        int dataPages = dataDisk.getPageCount();
        int indexPages = indexDisk.getPageCount();
        int liveRows = 0;
        int tombstonedSlots = 0;

        for (int pageId = 0; pageId < dataPages; pageId++) {
            Page rawPage = dataBpm.fetchPage(pageId);
            SlottedPage page = new SlottedPage(rawPage);
            int slotCount = page.getSlotCount();

            for (int slotId = 0; slotId < slotCount; slotId++) {
                if (page.isDeleted(slotId)) {
                    tombstonedSlots++;
                } else {
                    liveRows++;
                }
            }
            dataBpm.unpinPage(pageId, false);
        }

        return new TableStats(dataPages, indexPages, liveRows, tombstonedSlots, wal.size(), dataBpm.getStats(), indexBpm.getStats());
    }

    public CompactResult compact() throws IOException {
        if (inTransaction) {
            throw new IllegalStateException("Cannot compact while a transaction is active");
        }
        flush(); // make sure disk page counts and files reflect current state before rebuilding

        TableStats before = stats();
        Path dataPath = dir.resolve("data.db");
        Path indexPath = dir.resolve("index.db");
        Path tmpDataPath = dir.resolve("data.db.compact");
        Path tmpIndexPath = dir.resolve("index.db.compact");

        Files.deleteIfExists(tmpDataPath);
        Files.deleteIfExists(tmpIndexPath);

        int liveCount = 0;
        int newDataPages;
        int newIndexPages;

        // fresh tombstone-free data.db and index.db
        try (DiskManager newDataDisk = new DiskManager(tmpDataPath);
             DiskManager newIndexDisk = new DiskManager(tmpIndexPath)
        ) {
            BufferPoolManager newDataBpm = new BufferPoolManager(newDataDisk, poolSize);
            BufferPoolManager newIndexBpm = new BufferPoolManager(newIndexDisk, poolSize);
            BTreeIndex newIndex = BTreeIndex.openOrCreate(newIndexBpm);

            int newCurrentDataPageId = 0;
            Page page0 = newDataBpm.newPage(0);
            new SlottedPage(page0, true);
            newDataBpm.unpinPage(0, true);

            for (BTreeIndex.Entry entry : treeIndex.scanAllEntries()) {
                BTreeIndex.RecordId rid = entry.recordId();
                Page oldRawPage = dataBpm.fetchPage(rid.pageId());
                SlottedPage oldPage = new SlottedPage(oldRawPage);
                String value = oldPage.getString(rid.slotId());
                dataBpm.unpinPage(rid.pageId(), false);

                if (value == null) continue; // skip tombstoned keys

                Page dstRawPage = newDataBpm.fetchPage(newCurrentDataPageId);
                SlottedPage dstPage = new SlottedPage(dstRawPage);
                int slotId = dstPage.insertString(value);

                if (slotId == -1) { // page full, allocate new page
                    newDataBpm.unpinPage(newCurrentDataPageId, false);
                    newCurrentDataPageId++;
                    Page nextRawPage = newDataBpm.newPage(newCurrentDataPageId);
                    SlottedPage nextPage = new SlottedPage(nextRawPage, true);
                    slotId = nextPage.insertString(value);
                    newDataBpm.unpinPage(newCurrentDataPageId, true);
                } else {
                    newDataBpm.unpinPage(newCurrentDataPageId, true);
                }

                newIndex.insert(entry.key(), newCurrentDataPageId, slotId);
                liveCount++;
            }

            newDataBpm.flushAllPages();
            newIndexBpm.flushAllPages();
            newDataPages = newDataDisk.getPageCount();
            newIndexPages = newIndexDisk.getPageCount();
        }

        // swap compacted files in and reopen storage
        indexDisk.close();
        dataDisk.close();

        Files.move(tmpDataPath, dataPath, StandardCopyOption.REPLACE_EXISTING);
        Files.move(tmpIndexPath, indexPath, StandardCopyOption.REPLACE_EXISTING);

        openStorage();
        wal.clear();

        return new CompactResult(
                liveCount,
                before.tombstonedSlots(),
                before.dataPages(),
                newDataPages,
                before.indexPages(),
                newIndexPages
        );
    }

    public boolean isInTransaction() { return inTransaction; }

    private void clearTransactionState() {
        inTransaction = false;
        activeTxId = -1;
        pendingOps.clear();
        pendingOverlay.clear();
    }

    private void openStorage() throws IOException {
        this.dataDisk = new DiskManager(dir.resolve("data.db"));
        this.indexDisk = new DiskManager(dir.resolve("index.db"));
        this.dataBpm = new BufferPoolManager(dataDisk, poolSize);
        this.indexBpm = new BufferPoolManager(indexDisk, poolSize);
        this.treeIndex = BTreeIndex.openOrCreate(indexBpm);

        int existingPages = dataDisk.getPageCount();
        if (existingPages == 0) {
            // new data file. initialize Page 0 as an empty SlottedPage
            this.currentDataPageId = 0;
            Page page0 = dataBpm.newPage(0);
            new SlottedPage(page0, true);
            dataBpm.unpinPage(0, true);
        } else {
            // data exists, reopen at the last page already on disk
            this.currentDataPageId = existingPages - 1;
        }
    }

    private void applyInsertOrReplace(int key, String value) throws IOException {
        BTreeIndex.RecordId existingRid = treeIndex.search(key);
        if (existingRid != null) {
            Page existingRawPage = dataBpm.fetchPage(existingRid.pageId());
            SlottedPage existingPage = new SlottedPage(existingRawPage);
            boolean wasDeleted = existingPage.isDeleted(existingRid.slotId());
            if (!wasDeleted) {
                existingPage.delete(existingRid.slotId());
            }
            dataBpm.unpinPage(existingRid.pageId(), !wasDeleted);

            BTreeIndex.RecordId newRid = appendRow(value);
            treeIndex.update(key, newRid.pageId(), newRid.slotId());
            return;
        }

        BTreeIndex.RecordId rid = appendRow(value);
        // Insert (key -> dataPageId, slotId) in the B+Tree index
        treeIndex.insert(key, rid.pageId(), rid.slotId());
    }

    private boolean applyDelete(int key) throws IOException {
        BTreeIndex.RecordId rid = treeIndex.search(key);
        if (rid == null) return false;

        Page dataPageRaw = dataBpm.fetchPage(rid.pageId());
        SlottedPage slottedPage = new SlottedPage(dataPageRaw);
        if (slottedPage.isDeleted(rid.slotId())) {
            dataBpm.unpinPage(rid.pageId(), false);
            return false;
        }

        slottedPage.delete(rid.slotId());
        dataBpm.unpinPage(rid.pageId(), true);
        return true;
    }

    private boolean applyUpdate(int key, String newValue) throws IOException {
        BTreeIndex.RecordId oldRid = treeIndex.search(key);
        if (oldRid == null) return false;

        Page oldPageRaw = dataBpm.fetchPage(oldRid.pageId());
        SlottedPage oldPage = new SlottedPage(oldPageRaw);
        if (oldPage.isDeleted(oldRid.slotId())) {
            dataBpm.unpinPage(oldRid.pageId(), false);
            return false;
        }

        // tombstone old version before appending the new
        oldPage.delete(oldRid.slotId());
        dataBpm.unpinPage(oldRid.pageId(), true);

        BTreeIndex.RecordId newRid = appendRow(newValue);
        return treeIndex.update(key, newRid.pageId(), newRid.slotId());
    }

    private void recoverFromWal() throws IOException {
        List<WriteAheadLog.LogRecord> records = wal.readAll();
        if (records.isEmpty()) return;

        Set<Integer> committedTxIds = new HashSet<>();
        int maxTxId = 0;

        for (WriteAheadLog.LogRecord record : records) {
            if (record.txId() > maxTxId) maxTxId = record.txId();
            if (record.opType() == WriteAheadLog.OpType.COMMIT) committedTxIds.add(record.txId());
        }
        this.nextTxId = maxTxId + 1;

        for (WriteAheadLog.LogRecord record : records) {
            if (!committedTxIds.contains(record.txId())) continue;
            switch (record.opType()) {
                case INSERT -> applyInsertOrReplace(record.key(), record.value());
                case UPDATE -> applyUpdate(record.key(), record.value());
                case DELETE -> applyDelete(record.key());
                default     -> {}
            }
        }

        // checkpoint recovered state to data.db and index.db, then truncate wal.log
        flush();
    }

    private BTreeIndex.RecordId appendRow(String value) throws IOException {
        // try insert data into current SlottedPage
        Page dataPageRaw = dataBpm.fetchPage(currentDataPageId);
        SlottedPage dataPage = new SlottedPage(dataPageRaw);
        int slotId = dataPage.insertString(value);

        // if dataPage is full, allocate new SlottedPage and insert there instead
        if (slotId == -1) {
            dataBpm.unpinPage(currentDataPageId, false); // never edited currentDataPage; not dirty

            currentDataPageId++;
            Page newRawPage = dataBpm.newPage(currentDataPageId);
            SlottedPage newSlottedPage = new SlottedPage(newRawPage, true);
            slotId = newSlottedPage.insertString(value);
            if (slotId == -1) { // -1 = new row is too big to fit the new 4kb page
                dataBpm.unpinPage(currentDataPageId, true);
                throw new IllegalArgumentException("Row exceeds 4KB page size");
            }
            dataBpm.unpinPage(currentDataPageId, true);
        } else {
            dataBpm.unpinPage(currentDataPageId, true);
        }

        return new BTreeIndex.RecordId(currentDataPageId, slotId);
    }

    /** test helper. closes underlying without flushing dirty pages or clearing wal.log, simulating a crash */
    void simulateCrash() throws IOException {
        wal.close();
        indexDisk.close();
        dataDisk.close();
    }

    @Override
    public void close() throws IOException {
        if (inTransaction) {
            rollback();
        }
        flush();
        wal.close();
        indexDisk.close();
        dataDisk.close();
    }
}
