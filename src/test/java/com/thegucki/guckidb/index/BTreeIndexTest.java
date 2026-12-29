package com.thegucki.guckidb.index;

import com.thegucki.guckidb.storage.BufferPoolManager;
import com.thegucki.guckidb.storage.DiskManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.Buffer;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class BTreeIndexTest {

    @Test
    void insertsBeyondSingleLeafTriggerSplitAndAllLookupsSucceed(@TempDir Path tempDir) throws IOException {
        Path dbFile = tempDir.resolve("btree.db");

        try (DiskManager diskManager = new DiskManager(dbFile)) {
            BufferPoolManager bpm = new BufferPoolManager(diskManager, 10);
            BTreeIndex index = new BTreeIndex(bpm, 0);

            int initialRoot = index.getRootPageId();

            // 500 keys > MAX_KEYS (340), so this MUST trigger a leaf split and a new root
            for (int key = 0; key < 500; key++) {
                int dataPageId = key / 10;
                int slotId = key % 10;
                index.insert(key, dataPageId, slotId);
            }

            assertNotEquals(initialRoot, index.getRootPageId(), "Root should change after leaf split");

            for (int key = 0; key < 500; key++) {
                BTreeIndex.RecordId rid = index.search(key);
                assertNotNull(rid, "Missing key: " + key);
                assertEquals(key / 10, rid.pageId());
                assertEquals(key % 10, rid.slotId());
            }

            assertNull(index.search(9999));
            bpm.flushAllPages();
        }
    }

    @Test
    void rangeScanWalksAcrossSplitLeavesInSortedOrder(@TempDir Path tempDir) throws IOException {
        Path dbFile = tempDir.resolve("btree_range.db");

        try (DiskManager diskManager = new DiskManager(dbFile)) {
            BufferPoolManager bpm = new BufferPoolManager(diskManager, 10);
            BTreeIndex index = new BTreeIndex(bpm, 0);

            for (int key = 0; key < 500; key++) {
                index.insert(key, key / 10, key % 10);
            }

            List<BTreeIndex.RecordId> results = index.rangeScan(200, 300);

            assertEquals(101, results.size());
            assertEquals(new BTreeIndex.RecordId(20, 0), results.getFirst());
            assertEquals(new BTreeIndex.RecordId(30, 0), results.getLast());
            bpm.flushAllPages();
        }
    }

    @Test
    void cascadingSplitsCreateMultiLevelTree(@TempDir Path tempDir) throws IOException {
        Path dbFile = tempDir.resolve("btree_multilevel.db");

        try (DiskManager diskManager = new DiskManager(dbFile)) {
            BufferPoolManager bpm = new BufferPoolManager(diskManager, 10);
            BTreeIndex index = new BTreeIndex(bpm, 0, 4 , 4);

            int initialRoot = index.getRootPageId();

            for (int key = 0; key < 50; key++) {
                index.insert(key, key / 10, key % 10);
            }

            assertNotEquals(initialRoot, index.getRootPageId());

            for (int key = 0; key < 50; key++) {
                assertEquals(new BTreeIndex.RecordId(key / 10, key % 10), index.search(key));
            }

            List<BTreeIndex.RecordId> all = index.rangeScan(0, 49);
            assertEquals(50, all.size());
            assertEquals(new BTreeIndex.RecordId(0, 0), all.getFirst());
            assertEquals(new BTreeIndex.RecordId(4, 9), all.getLast());

            bpm.flushAllPages();
        }
    }

    @Test
    void persistsAndReopensAcrossRestart(@TempDir Path tempDir) throws IOException {
        Path dbFile = tempDir.resolve("persistend.db");
        int poolSize = 10;
        int nKeys = 500;
        int savedRootId;

        // create db, insert 500 keys (triggers split and root promotion), flush and close
        try (DiskManager diskManager = new DiskManager(dbFile)) {
            BufferPoolManager bpm = new BufferPoolManager(diskManager, poolSize);
            BTreeIndex index = BTreeIndex.openOrCreate(bpm);

            for (int key = 0; key < nKeys; key++) {
                index.insert(key, key / poolSize, key % poolSize);
            }

            savedRootId = index.getRootPageId();
            bpm.flushAllPages();
        }

        // reopen from disk and verify root, all keys and range scan
        try (DiskManager diskManager = new DiskManager(dbFile)) {
            BufferPoolManager bpm = new BufferPoolManager(diskManager, poolSize);
            BTreeIndex reopenedIndex = BTreeIndex.openOrCreate(bpm);

            assertEquals(savedRootId, reopenedIndex.getRootPageId(), "Reopened rootPageId should match");

            for (int key = 0; key < nKeys; key++) {
                assertEquals(new BTreeIndex.RecordId(key / poolSize, key % poolSize), reopenedIndex.search(key));
            }

            List<BTreeIndex.RecordId> rangeScan = reopenedIndex.rangeScan(200, 300);
            assertEquals(101, rangeScan.size());
            assertEquals(new BTreeIndex.RecordId(20, 0), rangeScan.getFirst());
            assertEquals(new BTreeIndex.RecordId(30, 0), rangeScan.getLast());

            // verify new inserts after restart continue allocating fresh pageIds
            reopenedIndex.insert(500, 50, 0);
            assertEquals(new BTreeIndex.RecordId(50, 0), reopenedIndex.search(500));
            bpm.flushAllPages();
        }
    }
}
