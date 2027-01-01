package com.thegucki.guckidb.table;

import com.thegucki.guckidb.schema.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

public class TableTest {
    private final Schema SCHEMA = new Schema(List.of(
            new Column("stringValue", DataType.STRING)
    ));

    private final Schema MULTI_TYPE_SCHEMA = new Schema(List.of(
            new Column("id", DataType.INT),
            new Column("score", DataType.LONG),
            new Column("active", DataType.BOOL),
            new Column("name", DataType.STRING)
    ));

    private static Stream<Arguments> multiTypeRows() {
        return Stream.of(
                Arguments.of(
                        new Tuple(55, 9_876_543_210L, true, "André åäöhöhö"),
                        new Tuple(56, 123L, false, "something updato")
                ),
                Arguments.of(
                        new Tuple(1, null, false, ""),
                        new Tuple(null, 111L, null, "no id or bool")
                ),
                Arguments.of(
                        new Tuple(null, null, null, null),
                        new Tuple(0, 0L, true, null)
                ),
                Arguments.of(
                        new Tuple(Integer.MIN_VALUE, Long.MIN_VALUE, true, "min-max"),
                        new Tuple(Integer.MAX_VALUE, Long.MAX_VALUE, false, "max-min")
                )
        );
    }

    @Test
    void rawScanOnEmptyTableReturnsNullImmediately(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 10, SCHEMA);
             Table.RawScanCursor cursor = table.openRawScan()) {
            assertNull(cursor.next());
            assertNull(cursor.next());
        }
    }

    @Test
    void rawScanSpansMultiplePagesAndSkipsTombstones(@TempDir Path tempDir) throws IOException{
        String payload = "x".repeat(120); // force multiple 4kb pages
        Set<Tuple> expected = new HashSet<>();

        try (Table table = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            for (int key = 0; key < 200; key++) {
                table.insert(key, new Tuple("row-" + key + "-" + payload));
            }

            // delete half the rows and update a few to create tombstones
            for (int key = 0; key < 100; key++) {
                assertTrue(table.delete(key));
            }
            for (int key = 100; key < 105; key++) {
                Tuple updated = new Tuple("updated-" + key);
                assertTrue(table.update(key, updated));
                expected.add(updated);
            }
            for (int key = 105; key < 200; key++) {
                expected.add(new Tuple("row-" + key + "-" + payload));
            }

            table.flush();
            assertTrue(table.stats().dataPages() > 1);

            Set<Tuple> actual = new HashSet<>();
            try (Table.RawScanCursor cursor = table.openRawScan()) {
                byte[] bytes;
                while ((bytes = cursor.next()) != null) {
                    actual.add(TupleSerializer.deserialize(bytes, table.getSchema()));
                }
            }

            assertEquals(expected, actual);
        }
    }

    @Test
    void rawScanEarlyCloseUnpinsPageAndRejectsNext(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 1, SCHEMA)) {
            String payload = "x".repeat(120);
            for (int key = 0; key < 50; key++) {
                table.insert(key, new Tuple("row-" + key + "-" + payload));
            }

            Table.RawScanCursor cursor = table.openRawScan();
            assertNotNull(cursor.next());
            cursor.close();

            assertThrows(IllegalStateException.class, cursor::next);

            // one would think closing a closed cursor could crash something but in reality it closes nothing
            assertDoesNotThrow(cursor::close);

            assertEquals(new Tuple("row-49-" + payload), table.get(49));
            assertEquals(new Tuple("row-0-" + payload), table.get(0));
        }
    }

    @Test
    void rawScanRejectsActiveTransaction(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            table.begin();
            assertThrows(IllegalStateException.class, table::openRawScan);
            table.rollback();
        }
    }

    @ParameterizedTest
    @MethodSource("multiTypeRows")
    void multiColumnRowsSurviveRollbackCompactAndCrash(Tuple initial, Tuple updated, @TempDir Path tempDir) throws IOException {
        Table table = Table.openOrCreate(tempDir, 10, MULTI_TYPE_SCHEMA);

        table.insert(1, initial);
        assertEquals(initial, table.get(1));

        // rolled back overwrite should not persist
        table.begin();
        table.update(1, updated);
        assertEquals(updated, table.get(1));
        table.rollback();
        assertEquals(initial, table.get(1));

        // compact should preserve raw tuple bytes
        table.compact();
        assertEquals(initial, table.get(1));

        // update, crash without flushing, recover from WAL
        assertTrue(table.update(1, updated));
        table.simulateCrash();

        try (Table recovered = Table.openOrCreate(tempDir, 10, MULTI_TYPE_SCHEMA)) {
            assertEquals(updated, recovered.get(1));
            assertEquals(List.of(updated), recovered.rangeScan(1, 1));
        }
    }

    @Test // (colCount +7) / 8 crosses from 1 to 2 byte at 9 columns
    void handlesSchemaWithMoreThanEightColumns(@TempDir Path tempDir) throws IOException {
        Schema biggaSchema = new Schema(List.of(
                new Column("c0", DataType.INT),
                new Column("c1", DataType.BOOL),
                new Column("c2", DataType.STRING),
                new Column("c3", DataType.LONG),
                new Column("c4", DataType.INT),
                new Column("c5", DataType.BOOL),
                new Column("c6", DataType.STRING),
                new Column("c7", DataType.LONG),
                new Column("c8", DataType.INT),    // byte 1, bit 0
                new Column("c9", DataType.STRING)  // byte 1, bit 1
        ));

        Tuple row = new Tuple(10, true, "a", null, 20, null, "b", 99L, null, "second-byte");

        try (Table table = Table.openOrCreate(tempDir, 10, biggaSchema)) {
            table.insert(1, row);
            table.compact();
        }

        try (Table reopened = Table.openOrCreate(tempDir, 10, biggaSchema)) {
            Tuple loadedRow = reopened.get(1);
            assertEquals(row, loadedRow);
            assertTrue(loadedRow.isNull(3));
            assertTrue(loadedRow.isNull(5));
            assertTrue(loadedRow.isNull(8));
            assertEquals("second-byte", loadedRow.getString(9));
        }
    }

    @Test
    void insertsReadsAndRangeScansAcrossRestart(@TempDir Path tempDir) throws IOException {
        int count = 500;
        String payLoad = "x".repeat(120); // force multiple 4kb data pages

        try (Table table = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            for (int key = 0; key < count; key++) {
                table.insert(key, new Tuple("row-" + key + "-" + payLoad));
            }
        }

        // reopen
        try (Table reopenedTable = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            for (int key = 0; key < count; key++) {
                assertEquals(new Tuple("row-" + key + "-" + payLoad), reopenedTable.get(key));
            }
            assertNull(reopenedTable.get(9999));

            List<Tuple> rangeScan = reopenedTable.rangeScan(200, 250);
            assertEquals(51, rangeScan.size());
            assertEquals(new Tuple("row-200-" + payLoad), rangeScan.getFirst());
            assertEquals(new Tuple("row-250-" + payLoad), rangeScan.getLast());

            // verify inserts continue cleanly after restart
            reopenedTable.insert(500, new Tuple("after-restart"));
            assertEquals(new Tuple("after-restart"), reopenedTable.get(500));
        }
    }

    @Test
    void updateAndDeletePersistsAcrossRestart(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            table.insert(1, new Tuple("Viktor"));
            table.insert(2, new Tuple("Fredrik"));
            table.insert(3, new Tuple("Andre"));

            assertTrue(table.update(2, new Tuple("Viktor got deleted, so here is Hallis with a longer value")));
            assertFalse(table.update(999, new Tuple("missing")));

            assertTrue(table.delete(1));
            assertFalse(table.delete(1)); // already deleto
            assertFalse(table.delete(999)); // never existo

            assertNull(table.get(1));
            assertEquals(new Tuple("Viktor got deleted, so here is Hallis with a longer value"), table.get(2));
            assertEquals(
                    List.of(
                            new Tuple("Viktor got deleted, so here is Hallis with a longer value"),
                            new Tuple("Andre")),
                    table.rangeScan(1, 3)
            );
        }

        // reopen and verify
        try (Table reopenedTable = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            assertNull(reopenedTable.get(1));
            assertEquals(new Tuple("Viktor got deleted, so here is Hallis with a longer value"), reopenedTable.get(2));
            assertEquals(new Tuple("Andre"), reopenedTable.get(3));
            assertEquals(
                    List.of(
                            new Tuple("Viktor got deleted, so here is Hallis with a longer value"),
                            new Tuple("Andre")),
                    reopenedTable.rangeScan(1, 3));
        }
    }

    @Test
    void recoversUnflushedMutationsAfterCrash(@TempDir Path tempDir) throws IOException {
        Table table = Table.openOrCreate(tempDir, 10, SCHEMA);
        table.insert(1, new Tuple("Hallis"));
        table.insert(2, new Tuple("Andre"));
        table.insert(3, new Tuple("Viktor"));
        table.insert(4, new Tuple("Fredrik"));
        table.update(3, new Tuple("Viktor updated"));
        table.delete(1);

        // simulate crash
        table.simulateCrash();

        //reopen, verify WAL recovered exact state
        try (Table recoveredTable = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            assertNull(recoveredTable.get(1));
            assertEquals(new Tuple("Viktor updated"), recoveredTable.get(3));
            assertEquals(
                    List.of(
                            new Tuple("Andre"),
                            new Tuple("Viktor updated"),
                            new Tuple("Fredrik")),
                    recoveredTable.rangeScan(1, 4));
        }
    }

    @Test
    void ignoresTruncatedTrailingWalRecordDuringRecovery(@TempDir Path tempDir) throws IOException {
        Table table = Table.openOrCreate(tempDir, 10, SCHEMA);
        table.insert(1, new Tuple("Hallis"));
        table.insert(2, new Tuple("Ahmet"));
        table.simulateCrash();

        Path walPath = tempDir.resolve("wal.log");
        ByteBuffer partial = ByteBuffer.allocate(1 + Integer.BYTES + Integer.BYTES + 3);
        partial.put((byte) 1);
        partial.putInt(3);
        partial.putInt(20);
        partial.put(new byte[] {'a', 'b', 'c'} );
        Files.write(walPath, partial.array(), StandardOpenOption.APPEND);

        try (Table recovered = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            assertEquals(new Tuple("Hallis"), recovered.get(1));
            assertEquals(new Tuple("Ahmet"), recovered.get(2));
            assertNull(recovered.get(3));
            assertEquals(
                    List.of(
                            new Tuple("Hallis"),
                            new Tuple("Ahmet")),
                    recovered.rangeScan(1, 3));
        }
    }

    @Test
    void ignoresCorruptedTrailingWalRecordDuringRecovery(@TempDir Path tempDir) throws IOException {
        Table table = Table.openOrCreate(tempDir, 10, SCHEMA);
        table.insert(1, new Tuple("Andre"));
        table.insert(2, new Tuple("Andre again"));
        table.insert(3, new Tuple("Andre x3"));
        table.simulateCrash();

        // flip a byte inside the trailing records payload (just before its 4byte crc)
        Path walPath = tempDir.resolve("wal.log");
        byte[] walBytes = Files.readAllBytes(walPath);
        int corruptedIndex = walBytes.length - Integer.BYTES - 1;
        walBytes[corruptedIndex] ^= 0xFF;
        Files.write(walPath, walBytes);

        try (Table recoveredTable = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            assertEquals(new Tuple("Andre"), recoveredTable.get(1));
            assertEquals(new Tuple("Andre again"), recoveredTable.get(2));
            assertNull(recoveredTable.get(3));
            assertEquals(
                    List.of(
                            new Tuple("Andre"),
                            new Tuple("Andre again")),
                    recoveredTable.rangeScan(1, 3));
        }

    }

    @Test
    void compactReclaimsTombstonesAndShrinksDataPages(@TempDir Path tempDir) throws IOException {
        String payload = "x".repeat(200);

        try (Table table = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            // inserting 200 rows (~200 bytes ea) to spill across multiple pages
            for (int key = 0; key < 200; key++) {
                table.insert(key, new Tuple("row-" + key + "-" + payload));
            }

            // delete 180 rows, and update 5 of the remaining 20, (creating 185 tombstones)
            for (int key = 0; key < 180; key++) {
                assertTrue(table.delete(key));
            }
            for(int key = 180; key < 185; key++) {
                assertTrue(table.update(key, new Tuple("updated-" + key)));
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
                assertEquals(new Tuple("updated-" + key), table.get(key));
            }
            for (int key = 185; key < 200; key++) {
                assertEquals(new Tuple("row-" + key + "-" + payload), table.get(key));
            }
            assertEquals(20, table.rangeScan(0, 199).size());
        }

        // reopen and verify compacted files persisted
        try (Table reopenedTable = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            Table.TableStats stats = reopenedTable.stats();
            assertEquals(20, stats.liveRows());
            assertEquals(0, stats.tombstonedSlots());
            assertNull(reopenedTable.get(179));
            assertEquals(new Tuple("updated-180"), reopenedTable.get(180));
            assertEquals(new Tuple("row-199-" + payload), reopenedTable.get(199));
        }
    }

    @Test
    void insertRejectsDuplicatesWhileUpsertOverwritesAndReinsertsDeleted(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            table.insert(1, new Tuple("first"));
            table.flush();

            long walBefore = table.stats().walBytes();
            assertThrows(IllegalArgumentException.class, () -> table.insert(1, new Tuple("duplicate")));
            assertEquals(new Tuple("first"), table.get(1));
            assertEquals(walBefore, table.stats().walBytes());

            // UPSERT inserts when missing and overwrites when live
            assertFalse(table.upsert(2, new Tuple("created-by-upsert")));
            assertTrue(table.upsert(1, new Tuple("overwritten-by-upsert")));
            assertEquals(new Tuple("overwritten-by-upsert"), table.get(1));
            assertEquals(new Tuple("created-by-upsert"), table.get(2));

            // re-inserting deleted key should succeed without duping the index entry
            assertTrue(table.delete(1));
            assertNull(table.get(1));
            table.insert(1, new Tuple("reinserted"));
            assertEquals(new Tuple("reinserted"), table.get(1));
            assertEquals(
                    List.of(
                            new Tuple("reinserted"),
                            new Tuple("created-by-upsert")),
                    table.rangeScan(1, 2));
        }

        // reopen and verify
        try (Table reopenedTable = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            assertEquals(new Tuple("reinserted"), reopenedTable.get(1));
            assertEquals(new Tuple("created-by-upsert"), reopenedTable.get(2));
            assertEquals(
                    List.of(
                            new Tuple("reinserted"),
                            new Tuple("created-by-upsert")),
                    reopenedTable.rangeScan(1, 2));
        }
    }

    @Test
    void transactionCommitPersistsAndRollbackDiscards(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            table.insert(1, new Tuple("initial"));

            // rolled-back transaction
            table.begin();
            table.insert(2, new Tuple("temp-row"));
            table.update(1, new Tuple("temp-update"));
            assertEquals(new Tuple("temp-row"), table.get(2));
            assertEquals(new Tuple("temp-update"), table.get(1));
            table.rollback();

            assertNull(table.get(2));
            assertEquals(new Tuple("initial"), table.get(1)); // never got updated because of rollbek :)

            // committed transaction
            table.begin();
            table.insert(2, new Tuple("committed-row"));
            table.update(1, new Tuple("committed-update"));
            table.commit();

            assertEquals(new Tuple("committed-row"), table.get(2));
            assertEquals(new Tuple("committed-update"), table.get(1));
        }

        try (Table reopened = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            assertEquals(new Tuple("committed-row"), reopened.get(2));
            assertEquals(new Tuple("committed-update"), reopened.get(1));
        }
    }

    @Test void crashRecoveryIgnoresUncommittedAndRolledBackTransactions(@TempDir Path tempDir) throws IOException {
        Table table = Table.openOrCreate(tempDir, 10, SCHEMA);
        table.insert(1, new Tuple("base"));

        // rolled back before a later commit
        table.begin();
        table.insert(2, new Tuple("should-not-exist"));
        table.update(1, new Tuple("rolled-back-update"));
        table.rollback();

        // committed transaction
        table.begin();
        table.insert(3, new Tuple("committed"));
        table.commit();

        // uncommited transaction left open when crashing
        table.begin();
        table.insert(4, new Tuple("uncommitted"));
        table.delete(1);
        table.simulateCrash();

        try (Table recovered = Table.openOrCreate(tempDir, 10, SCHEMA)) {
            assertEquals(new Tuple("base"), recovered.get(1));
            assertNull(recovered.get(2));
            assertEquals(new Tuple("committed"), recovered.get(3));
            assertNull(recovered.get(4));
        }
    }

    @Test
    void invalidTransactionOperationsThrow(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 10, SCHEMA)) {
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
