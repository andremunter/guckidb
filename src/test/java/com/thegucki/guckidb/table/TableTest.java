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

    @Test
    void compactReclaimsTombstonesAndShrinksDataPages(@TempDir Path tempDir) throws IOException {
        String payload = "x".repeat(200);

        try (Table table = Table.openOrCreate(tempDir, 10)) {
            // inserting 200 rows (~200 bytes ea) to spull across multiple pages
            for (int key = 0; key < 200; key++) {
                table.insert(key, "row-" + key + "-" + payload);
            }

            // delete 180 rows, and update 5 of the remaining 20, (creating 185 tombstones)
            for (int key = 0; key < 180; key++) {
                assertTrue(table.delete(key));
            }
            for(int key = 180; key < 185; key++) {
                assertTrue(table.update(key, "updated-" + key));
            }

            table.flush();
            Table.TableStats beforeCompact = table.stats();
            assertEquals(20, beforeCompact.liveRows());
            assertEquals(185, beforeCompact.tombstonedSlots());
            assertTrue(beforeCompact.dataPages() > 1);

            Table.CompactResult compResult = table.compact();
            assertEquals(20, compResult.liveRows());
            assertEquals(185, compResult.reclaimedTombstones());
            assertTrue(compResult.newDataPages() < compResult.oldDataPages());

            Table.TableStats afterCompact = table.stats();
            assertEquals(20, afterCompact.liveRows());
            assertEquals(0, afterCompact.tombstonedSlots());
            assertEquals(0, afterCompact.walBytes());
            assertEquals(compResult.newDataPages(), afterCompact.dataPages());

            // verify live data and deleted keys immediately after compact
            assertNull(table.get(0));
            for (int key = 180; key < 185; key++) {
                assertEquals("updated-" + key, table.get(key));
            }
            for (int key = 185; key < 200; key++) {
                assertEquals("row-" + key + "-" + payload, table.get(key));
            }
            assertEquals(20, table.rangeScan(0, 199).size());
        }

        // reopen and verify compacted files persisted
        try (Table reopenedTable = Table.openOrCreate(tempDir, 10)) {
            Table.TableStats stats = reopenedTable.stats();
            assertEquals(20, stats.liveRows());
            assertEquals(0, stats.tombstonedSlots());
            assertNull(reopenedTable.get(179));
            assertEquals("updated-180", reopenedTable.get(180));
            assertEquals("row-199-" + payload, reopenedTable.get(199));
        }
    }

    @Test
    void insertRejectsDuplicatesWhileUpsertOverwritesAndReinsertsDeleted(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 10)) {
            table.insert(1, "first");
            table.flush();

            long walBefore = table.stats().walBytes();
            assertThrows(IllegalArgumentException.class, () -> table.insert(1, "duplicate"));
            assertEquals("first", table.get(1));
            assertEquals(walBefore, table.stats().walBytes());

            // UPSERT inserts when missing and overwrites when live
            assertFalse(table.upsert(2, "created-by-upsert"));
            assertTrue(table.upsert(1, "overwritten-by-upsert"));
            assertEquals("overwritten-by-upsert", table.get(1));
            assertEquals("created-by-upsert", table.get(2));

            // re-inserting deleted key should succeed without duping the index entry
            assertTrue(table.delete(1));
            assertNull(table.get(1));
            table.insert(1, "reinserted");
            assertEquals("reinserted", table.get(1));
            assertEquals(List.of("reinserted", "created-by-upsert"), table.rangeScan(1, 2));
        }

        // reopen and verify
        try (Table reopenedTable = Table.openOrCreate(tempDir, 10)) {
            assertEquals("reinserted", reopenedTable.get(1));
            assertEquals("created-by-upsert", reopenedTable.get(2));
            assertEquals(List.of("reinserted", "created-by-upsert"), reopenedTable.rangeScan(1, 2));
        }
    }

    @Test
    void transactionCommitPersistsAndRollbackDiscards(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 10)) {
            table.insert(1, "initial");

            // rolled-back transaction
            table.begin();
            table.insert(2, "temp-row");
            table.update(1, "temp-update");
            assertEquals("temp-row", table.get(2));
            assertEquals("temp-update", table.get(1));
            table.rollback();

            assertNull(table.get(2));
            assertEquals("initial", table.get(1)); // never got updated because of rollbek :)

            // committed transaction
            table.begin();
            table.insert(2, "committed-row");
            table.update(1, "committed-update");
            table.commit();

            assertEquals("committed-row", table.get(2));
            assertEquals("committed-update", table.get(1));
        }

        try (Table reopened = Table.openOrCreate(tempDir, 10)) {
            assertEquals("committed-row", reopened.get(2));
            assertEquals("committed-update", reopened.get(1));
        }
    }

    @Test void crashRecoveryIgnoresUncommittedAndRolledBackTransactions(@TempDir Path tempDir) throws IOException {
        Table table = Table.openOrCreate(tempDir, 10);
        table.insert(1, "base");

        // rolled back before a later commit
        table.begin();
        table.insert(2, "should-not-exist");
        table.update(1, "rolled-back-update");
        table.rollback();

        // committed transaction
        table.begin();
        table.insert(3, "committed");
        table.commit();

        // uncommited transaction left open when crashing
        table.begin();
        table.insert(4, "uncommitted");
        table.delete(1);
        table.simulateCrash();

        try (Table recovered = Table.openOrCreate(tempDir, 10)) {
            assertEquals("base", recovered.get(1));
            assertNull(recovered.get(2));
            assertEquals("committed", recovered.get(3));
            assertNull(recovered.get(4));
        }
    }

    @Test
    void invalidTransactionOperationsThrow(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 10)) {
            assertThrows(IllegalStateException.class, table::commit);
            assertThrows(IllegalStateException.class, table::rollback);

            table.begin();
            assertThrows(IllegalStateException.class, table::begin);
            assertThrows(IllegalStateException.class, table::flush);
            assertThrows(IllegalStateException.class, table::compact);
            table.rollback();
        }
    }
}
