package com.thegucki.guckidb.table;

import com.thegucki.guckidb.index.BTreeIndex;
import com.thegucki.guckidb.storage.*;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

public class Table implements AutoCloseable {
    private final DiskManager dataDisk;
    private final DiskManager indexDisk;
    private final BufferPoolManager dataBpm;
    private final BufferPoolManager indexBpm;
    private final BTreeIndex treeIndex;
    private final WriteAheadLog wal;

    private int currentDataPageId;

    private Table(Path dir, int poolSize) throws IOException {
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

        this.wal = new WriteAheadLog(dir.resolve("wal.log"));
        recoverFromWal();
    }

    public static Table openOrCreate(Path dir, int poolSize) throws IOException {
        return new Table(dir, poolSize);
    }

    public void insert(int key, String value) throws IOException {
        wal.logInsert(key, value);
        applyInsert(key, value);
    }

    public boolean delete(int key) throws IOException {
        wal.logDelete(key);
        return applyDelete(key);
    }

    public boolean update(int key, String newValue) throws IOException {
        wal.logUpdate(key, newValue);
        return applyUpdate(key, newValue);
    }

    public String get(int key) throws IOException {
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
        dataBpm.flushAllPages();
        indexBpm.flushAllPages();
        wal.clear();
    }

    private void applyInsert(int key, String value) throws IOException {
        // guard against dupe keys if partial flush happened before a crash
        if (treeIndex.search(key) != null) {
            applyUpdate(key, value);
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

        for (WriteAheadLog.LogRecord record : records) {
            switch (record.opType()) {
                case INSERT -> applyInsert(record.key(), record.value());
                case UPDATE -> applyUpdate(record.key(), record.value());
                case DELETE -> applyDelete(record.key());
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
        flush();
        wal.close();
        indexDisk.close();
        dataDisk.close();
    }
}
