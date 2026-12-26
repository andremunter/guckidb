package com.thegucki.guckidb.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

public class SlottedPageTest {

    @Test
    void insertAndReadMultipleStringsAcrossRestart(@TempDir Path tempDir) throws IOException {
        Path dbFile = tempDir.resolve("slotted.db");

        int slot0;
        int slot1;
        int slot2;

        // write 3 variable-length rows to Page 0 and close the DB
        try (DiskManager diskManager = new DiskManager(dbFile)) {
            Page rawPage = new Page(0);
            SlottedPage page = new SlottedPage(rawPage, true);

            slot0 = page.insertString("Row zero");
            slot1 = page.insertString("A significantly longer second row stored inside the same 4KB page");
            slot2 = page.insertString("End");

            diskManager.writePage(page.toRawPage());
        }

        // Reopen DB, load page 0, and assert all 3 rows survived
        try (DiskManager diskManager = new DiskManager(dbFile)) {
            Page rawPage = diskManager.readPage(0);
            SlottedPage loadedPage = new SlottedPage(rawPage);

            assertEquals(3, loadedPage.getSlotCount());
            assertEquals("Row zero", loadedPage.getString(slot0));
            assertEquals("A significantly longer second row stored inside the same 4KB page", loadedPage.getString(slot1));
            assertEquals("End", loadedPage.getString(slot2));
        }
    }

    @Test
    void deleteAndCompactReclaimsSpaceWhileKeepingSlotIdsStable(@TempDir Path tempDir) throws IOException {
        Path dbFile = tempDir.resolve("compact.db");

        int slot0;
        int slot1;
        int slot2;
        int freePointerBeforeCompact;
        int freePointerAfterCompact;

        try (DiskManager diskManager = new DiskManager(dbFile)) {
            Page rawPage = new Page(0);
            SlottedPage page = new SlottedPage(rawPage, true);

            slot0 = page.insertString("Keep me zero");
            slot1 = page.insertString("Delete me - I am a very long string taking up lots of wasted space!");
            slot2 = page.insertString("Keep me two");

            freePointerBeforeCompact = page.getFreeSpacePointer();

            // Delete the large middle row
            page.delete(slot1);
            assertNull(page.getString(slot1));
            assertTrue(page.isDeleted(slot1));

            // Compact the page to reclaim dead bytes of slot 1
            page.compact();
            freePointerAfterCompact = page.getFreeSpacePointer();

            assertTrue(freePointerAfterCompact > freePointerBeforeCompact,
                    "freeSpacePointer should move toward 4096 after compaction");

            diskManager.writePage(page.toRawPage());
        }

        // reopen and verify everything persisted correctly
        try (DiskManager diskManager = new DiskManager(dbFile)) {
            SlottedPage loaded = new SlottedPage(diskManager.readPage(0));

            assertEquals(3, loaded.getSlotCount());
            assertEquals("Keep me zero", loaded.getString(slot0));
            assertNull(loaded.getString(slot1));
            assertEquals("Keep me two", loaded.getString(slot2));
        }
    }
}
