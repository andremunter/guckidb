package com.thegucki.guckidb.execution.volcano;

import com.thegucki.guckidb.schema.Column;
import com.thegucki.guckidb.schema.DataType;
import com.thegucki.guckidb.schema.Schema;
import com.thegucki.guckidb.schema.Tuple;
import com.thegucki.guckidb.table.Table;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.*;

public class VolcanoExecutionTest {
    private static final Schema USER_SCHEMA = new Schema(List.of(
            new Column("id", DataType.INT),
            new Column("score", DataType.LONG),
            new Column("active", DataType.BOOL),
            new Column("name", DataType.STRING)
    ));

    private static List<Tuple> drain(Operator op) throws IOException {
        List<Tuple> results = new ArrayList<>();
        try (op) {
            op.open();
            Tuple row;
            // pull rows until end of file (null)
            while ((row = op.next()) != null) {
                results.add(row);
            }
        }

        return results;
    }

    @Test
    void seqScanOnEmptyTableReturnsNoRows(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 10, USER_SCHEMA)) {
            List<Tuple> rows = drain(new SeqScan(table));
            assertTrue(rows.isEmpty());
        }
    }

    @Test
    void seqScanNextBeforeOpenThrows(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 10, USER_SCHEMA);
            SeqScan scan = new SeqScan(table)) {
            assertThrows(IllegalStateException.class, scan::next);
        }
    }

    @Test
    void seqScanReturnsLiveRowsAndSkipsTombstones(@TempDir Path tempDir) throws IOException {
        Tuple r1 = new Tuple(1, 100L, true, "André");
        Tuple r2 = new Tuple(2, 200L, false, "Gucki");
        Tuple r3 = new Tuple(3, 300L, true, "GG");
        Tuple r2Updated = new Tuple(2, 250L, true, "Gucki updated");

        try (Table table = Table.openOrCreate(tempDir, 10, USER_SCHEMA)) {
            table.insert(1, r1);
            table.insert(2, r2);
            table.insert(3, r3);
            assertTrue(table.delete(1));
            assertTrue(table.update(2, r2Updated));

            Set<Tuple> actual = new HashSet<>(drain(new SeqScan(table)));
            assertEquals(Set.of(r2Updated, r3), actual);
        }
    }

    @Test
    void filterHandlesNullsAndSelectivePredicates(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 10, USER_SCHEMA)) {
            table.insert(1, new Tuple(1, 10L, true, "low"));
            table.insert(2, new Tuple(2, null, true, "null-score"));
            table.insert(3, new Tuple(3, 500L, false, "inactive-high"));
            table.insert(4, new Tuple(4, 500L, true, "active-high"));
            table.insert(5, new Tuple(5, 900L, null, "null-active"));

            Predicate<Tuple> predicate = row ->
                    !row.isNull(2) && row.getBool(2)
                    && !row.isNull(1) && row.getLong(1) >= 100L;

            Operator filter = new Filter(
                    new SeqScan(table),
                    predicate
            );

            List<Tuple> actual = drain(filter);
            assertEquals(List.of(new Tuple(4, 500L, true, "active-high")), actual);
        }
    }

    @Test
    void projectSubsetsReordersColumnsAndUpdatesOutputSchema(@TempDir Path tempDir) throws IOException {
        Tuple r1 = new Tuple(1, 100L, true, "André");
        Tuple r2 = new Tuple(2, null, false, null);

        try (Table table = Table.openOrCreate(tempDir, 10, USER_SCHEMA)) {
            table.insert(1, r1);
            table.insert(2, r2);

            Operator project = new Project(new SeqScan(table), List.of("name", "id"));
            assertEquals(2, project.outputSchema().columnCount());
            assertEquals("name", project.outputSchema().getColumn(0).name());
            assertEquals("id", project.outputSchema().getColumn(1).name());

            Set<Tuple> actual = new HashSet<>(drain(project));
            assertEquals(
                    Set.of(
                            new Tuple("André", 1),
                            new Tuple(null, 2)
                    ),
                    actual
            );
        }
    }

    @Test
    void projectFilterSeqScanPipelineWorksEndToEnd(@TempDir Path tempDir) throws IOException {
        try (Table table = Table.openOrCreate(tempDir, 10, USER_SCHEMA)) {
            for (int i = 0; i < 100; i++) {
                table.insert(i, new Tuple(i, i * 10L, i % 2 == 0, "user-" + i));
            }

            Operator plan = new Project(
                    new Filter(
                            new SeqScan(table),
                            row -> row.getBool(2) && row.getLong(1) >= 900L
                    ),
                    List.of("id", "name")
            );

            Set<Tuple> expected = Set.of(
                    new Tuple(90, "user-90"),
                    new Tuple(92, "user-92"),
                    new Tuple(94, "user-94"),
                    new Tuple(96, "user-96"),
                    new Tuple(98, "user-98")
            );

            assertEquals(expected, new HashSet<>(drain(plan)));
        }
    }

    @Test
    void earlyCloseUnpinsPageInSingleFramePool(@TempDir Path tempDir) throws IOException {
        String longName = "x".repeat(120);
        try (Table table = Table.openOrCreate(tempDir, 1, USER_SCHEMA)) { // pool size 1 catches leaked pins
            for (int i = 0; i < 50; i++) {
                table.insert(i, new Tuple(i, (long) i, true, longName + "-" + i));
            }

            Operator plan = new Project(new SeqScan(table), List.of("id"));
            plan.open();
            assertNotNull(plan.next());
            plan.close();

            // would fail to evict if SeqScan leaked the pinned page frame
            assertEquals(49, table.get(49).getInt(0));
            assertEquals(0, table.get(0).getInt(0));
        }
    }
}
