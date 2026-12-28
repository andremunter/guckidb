package com.thegucki.guckidb.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

public class BufferPoolManagerTest {

    @Test
    void evictsDirtyPageAndReloadsItFromDisk(@TempDir Path tempDir) throws IOException {
        Path dbFile = tempDir.resolve("bpm.db");

        try (DiskManager diskManager = new DiskManager(dbFile)) {
            // tiny pool, only 2 frames fir in memory at once
            BufferPoolManager bpm = new BufferPoolManager(diskManager, 2);

            // create and modify page 0, then unpin (dirty = true)
            SlottedPage page0 = new SlottedPage(bpm.newPage(0), true);
            int slot0 = page0.insertString("Hello from evicted page 0");
            bpm.unpinPage(0, true);

            // Create and modify page 1, then unpin (dirty = true);
            SlottedPage page1 = new SlottedPage(bpm.newPage(1), true);
            page1.insertString("Page 1");
            bpm.unpinPage(1, true);

            // create page 2 -> pool is full! Evicts LRU Page 0 (flushing it to disk)
            SlottedPage page2 = new SlottedPage(bpm.newPage(2), true);
            page2.insertString("Page 2");
            bpm.unpinPage(2, true);

            // fetch Page 0 back -> loads from disk because it was evicted
            SlottedPage reloadedPage0 = new SlottedPage(bpm.fetchPage(0));
            assertEquals("Hello from evicted page 0", reloadedPage0.getString(slot0));
            bpm.unpinPage(0, false);

            bpm.flushAllPages();
        }
    }
}
