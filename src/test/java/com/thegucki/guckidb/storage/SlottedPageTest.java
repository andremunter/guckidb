package com.thegucki.guckidb.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class SlottedPageTest {

    @Test
    void insertAndReadMultipleStringsAcrossRestart(@TempDir Path tempDir) throws IOException {
        Path dbFile = tempDir.resolve("slotted.db");

        int slot0;
        int slot1;
        int slot2;

        // write 3 variable-length rows to Page 0 and close the DB
        try (DiskManager diskManager = new DiskManager(dbFile)) {
            SlottedPage page = new SlottedPage(0);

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
}
