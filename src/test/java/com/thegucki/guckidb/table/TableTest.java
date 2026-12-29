package com.thegucki.guckidb.table;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

public class TableTest {

    @Test
    void insertsReadsAndRangeScansAcrossRestart(@TempDir Path tempDir) throws IOException {
        int count = 500;
        String payLoad = "x".repeat(120); // force multiple 4kb data pages

        try (Table table = Table.openOrCreate(tempDir, 10)) {
            for (int key = 0; key < count; key++) {
                table.insert(key, "row-" + key + "-" + payLoad);
            }
        }

        // reopen
        try (Table reopenedTable = Table.openOrCreate(tempDir, 10)) {
            for (int key = 0; key < count; key++) {
                assertEquals("row-" + key + "-" + payLoad, reopenedTable.get(key));
            }
            assertNull(reopenedTable.get(9999));

            List<String> rangeScan = reopenedTable.rangeScan(200, 250);
            assertEquals(51, rangeScan.size());
            assertEquals("row-200-" + payLoad, rangeScan.getFirst());
            assertEquals("row-250-" + payLoad, rangeScan.getLast());

            // verify inserts continue cleanly after restart
            reopenedTable.insert(500, "after-restart");
            assertEquals("after-restart", reopenedTable.get(500));
        }
    }
}
