package com.thegucki.guckidb.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

public class DiskManagerTest {

    @Test
    void writeAndReadStringFromPageZero(@TempDir Path tempDir) throws IOException {
        Path dbFile = tempDir.resolve("test.db");
        String expected = "Guckis custom database!";

        // Open DB, write to page 0, and close
        try (DiskManager diskManager = new DiskManager(dbFile)) {
            Page page = new Page(0);
            page.writeString(expected);
            diskManager.writePage(page);
        }

        // Reopen DB, read page 0, and assert the string
        try (DiskManager diskManager = new DiskManager(dbFile)) {
            Page readPage = diskManager.readPage(0);
            assertEquals(expected, readPage.readString());
        }
    }
}
