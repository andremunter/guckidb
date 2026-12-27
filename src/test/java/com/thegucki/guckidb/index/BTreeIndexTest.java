package com.thegucki.guckidb.index;

import com.thegucki.guckidb.storage.BufferPoolManager;
import com.thegucki.guckidb.storage.DiskManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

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
}
