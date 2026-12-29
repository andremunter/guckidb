package com.thegucki.guckidb.table;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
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

    @Test
    void updateAndDeletePersistsAcrossRestart(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 10)) {
            table.insert(1, "Viktor");
            table.insert(2, "Fredrik");
            table.insert(3, "Andre");

            assertTrue(table.update(2, "Viktor got deleted, so here is Hallis with a longer value"));
            assertFalse(table.update(999, "missing"));

            assertTrue(table.delete(1));
            assertFalse(table.delete(1)); // already deleto
            assertFalse(table.delete(999)); // never existo

            assertNull(table.get(1));
            assertEquals("Viktor got deleted, so here is Hallis with a longer value", table.get(2));
            assertEquals(List.of("Viktor got deleted, so here is Hallis with a longer value", "Andre"), table.rangeScan(1, 3));
        }

        // reopen and verify
        try (Table reopenedTable = Table.openOrCreate(tempDir, 10)) {
            assertNull(reopenedTable.get(1));
            assertEquals("Viktor got deleted, so here is Hallis with a longer value", reopenedTable.get(2));
            assertEquals("Andre", reopenedTable.get(3));
            assertEquals(List.of("Viktor got deleted, so here is Hallis with a longer value", "Andre"), reopenedTable.rangeScan(1, 3));
        }
    }

    @Test
    void recoversUnflushedMutationsAfterCrash(@TempDir Path tempDir) throws IOException {
        Table table = Table.openOrCreate(tempDir, 10);
        table.insert(1, "Hallis");
        table.insert(2, "Andre");
        table.insert(3, "Viktor");
        table.insert(4, "Fredrik");
        table.update(3, "Viktor updated");
        table.delete(1);

        // simulate crash
        table.simulateCrash();

        //reopen, verify WAL recovered exact state
        try (Table recoveredTable = Table.openOrCreate(tempDir, 10)) {
            assertNull(recoveredTable.get(1));
            assertEquals("Viktor updated", recoveredTable.get(3));
            assertEquals(List.of("Andre", "Viktor updated", "Fredrik"), recoveredTable.rangeScan(1, 4));
        }
    }

    @Test
    void ignoresTruncatedTrailingWalRecordDuringRecovery(@TempDir Path tempDir) throws IOException {
        Table table = Table.openOrCreate(tempDir, 10);
        table.insert(1, "Hallis");
        table.insert(2, "Ahmet");
        table.simulateCrash();

        Path walPath = tempDir.resolve("wal.log");
        ByteBuffer partial = ByteBuffer.allocate(1 + Integer.BYTES + Integer.BYTES + 3);
        partial.put((byte) 1);
        partial.putInt(3);
        partial.putInt(20);
        partial.put(new byte[] {'a', 'b', 'c'} );
        Files.write(walPath, partial.array(), StandardOpenOption.APPEND);

        try (Table recovered = Table.openOrCreate(tempDir, 10)) {
            assertEquals("Hallis", recovered.get(1));
            assertEquals("Ahmet", recovered.get(2));
            assertNull(recovered.get(3));
            assertEquals(List.of("Hallis", "Ahmet"), recovered.rangeScan(1, 3));
        }
    }

    @Test
    void ignoresCorruptedTrailingWalRecordDuringRecovery(@TempDir Path tempDir) throws IOException {
        Table table = Table.openOrCreate(tempDir, 10);
        table.insert(1, "Andre");
        table.insert(2, "Andre again");
        table.insert(3, "Andre x3");
        table.simulateCrash();

        // flip a byte inside the trailing records payloard (just before its 4byte crc)
        Path walPath = tempDir.resolve("wal.log");
        byte[] walBytes = Files.readAllBytes(walPath);
        int corruptedIndex = walBytes.length - Integer.BYTES - 1;
        walBytes[corruptedIndex] ^= 0xFF;
        Files.write(walPath, walBytes);

        try (Table recoveredTable = Table.openOrCreate(tempDir, 10)) {
            assertEquals("Andre", recoveredTable.get(1));
            assertEquals("Andre again", recoveredTable.get(2));
            assertNull(recoveredTable.get(3));
            assertEquals(List.of("Andre", "Andre again"), recoveredTable.rangeScan(1, 3));
        }

    }
}
