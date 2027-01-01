package com.thegucki.guckidb.cli;

import com.thegucki.guckidb.schema.Column;
import com.thegucki.guckidb.schema.DataType;
import com.thegucki.guckidb.schema.Schema;
import com.thegucki.guckidb.schema.Tuple;
import com.thegucki.guckidb.table.Table;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

public class GuckiDBCli {
    private static final int DEFAULT_POOL_SIZE = 16;
    private static final Path DEFAULT_DATA_DIR = Path.of("gucki-db-data");
    private static final Schema schema = new Schema(List.of(
            new Column("id", DataType.INT),
            new Column("active", DataType.BOOL),
            new Column("name", DataType.STRING)
    ));

    static void main(String[] args) {
        Path dataDir = args.length > 0 ? Path.of(args[0]) : DEFAULT_DATA_DIR;

        try {
            Files.createDirectories(dataDir);
        } catch (IOException e) {
            System.err.printf("Failed to create data directory '%s': %s", dataDir, e.getMessage());
            return;
        }

        try (Table table = Table.openOrCreate(dataDir, DEFAULT_POOL_SIZE, schema)) {

            IO.println("===== GuckiDB ready. Data dir: " + dataDir.toAbsolutePath());
            IO.println("Type HELP for commands, EXIT to quit");


            while (true) {
                String prompt = table.isInTransaction() ? "guckidb(tx)> " : "guckidb> ";
                String input = IO.readln(prompt);
                if (input == null) break;
                if (input.isBlank()) continue;
                if (!handleCommand(table, input)) break;
            }

        } catch (IOException e) {
            System.err.printf("Database error: %s", e.getMessage());
        }

        IO.println("HEJDÅ");
    }

    private static Tuple parseTuple(String raw) {
        String trimmed = raw.trim();
        String[] tokens = trimmed.split("\\s+", schema.columnCount());
        if (tokens.length != schema.columnCount()) {
            throw new IllegalArgumentException("Expected " + schema.columnCount() + " column value(s), got " + tokens.length);
        }

        Object[] values = new Object[schema.columnCount()];
        for (int i = 0; i < schema.columnCount(); i++) {
            String token = tokens[i];
            if (token.equalsIgnoreCase("NULL")) {
                values[i] = null;
                continue;
            }

            DataType type = schema.getColumn(i).type();
            values[i] = switch (type) {
                case INT    -> Integer.parseInt(token);
                case LONG   -> Long.parseLong(token);
                case BOOL   -> parseBool(token);
                case STRING -> token;
            };
        }

        return new Tuple(values);
    }

    private static boolean parseBool(String token) {
        if (token.equalsIgnoreCase("true")) return true;
        if (token.equalsIgnoreCase("false")) return false;
        throw new IllegalArgumentException("Expected boolean (true/false), got '" + token + "'");
    }

    private static boolean handleCommand(Table table, String line) {
        String trimmed = line.trim();
        String[] parts = trimmed.split("\\s+", 3);
        String cmd = parts[0].toUpperCase(Locale.ROOT);

        try {
            switch (cmd) {
                case "INSERT"   -> handleInsert(table, parts);
                case "GET"      -> handleGet(table, parts);
                case "UPDATE"   -> handleUpdate(table, parts);
                case "UPSERT"   -> handleUpsert(table, parts);
                case "DELETE"   -> handleDelete(table, parts);
                case "SCAN"     -> handleScan(table, parts);
                case "STATS"    -> handleStats(table);
                case "COMPACT"  -> handleCompact(table);
                case "BEGIN"    -> {
                    table.begin();
                    IO.println("OK (transaction started)");
                }
                case "COMMIT"   -> {
                    table.commit();
                    IO.println("OK (transaction committed)");
                }
                case "ROLLBACK" -> {
                    table.rollback();
                    IO.println("OK (transaction rolled back)");
                }
                case "FLUSH"    -> {
                    table.flush();
                    IO.println("OK (flushed and wal cleared)");
                }
                case "HELP"     -> printHelp();
                case "EXIT"     -> { return false; }
                default         -> IO.println(String.format("Unknown command: %s (type HELP for commands)", cmd));
            }
        } catch (NumberFormatException e) {
            IO.println("ERROR: Invalid number format: " + e.getMessage());
        } catch (IllegalArgumentException | IllegalStateException | IOException e) {
            IO.println("ERROR: " + e.getMessage());
        }

        return true;
    }

    private static void handleInsert(Table table, String[] parts) throws IOException {
        if (parts.length < 3) {
            IO.println("Usage: INSERT <key> <values...>");
            return;
        }
        int key = Integer.parseInt(parts[1]);
        String value = parts[2];
        Tuple row = parseTuple(value);
        table.insert(key, row);
        IO.println("OK! Inserted key '" + key + "' with row '" + row + "'");
    }

    private static void handleUpsert(Table table, String[] parts) throws IOException {
        if (parts.length < 3) {
            IO.println("Usage: UPSERT <key> <value>");
            return;
        }
        int key = Integer.parseInt(parts[1]);
        String value = parts[2];
        Tuple row = parseTuple(value);
        boolean updated = table.upsert(key, row);
        IO.println((updated ? "OK: Updated" : "OK: Inserted") + " key '" + key + "' with row '" + row + "'");
    }

    private static void handleGet(Table table, String[] parts) throws IOException {
        if (parts.length != 2) {
            IO.println("Usage: GET <key>");
            return;
        }
        int key = Integer.parseInt(parts[1]);
        Tuple row = table.get(key);
        IO.println(row != null ? row : "(not found)");
    }

    private static void handleUpdate(Table table, String[] parts) throws IOException {
        if (parts.length < 3) {
            IO.println("Usage: UPDATE <key> <newValue>");
            return;
        }
        int key = Integer.parseInt(parts[1]);
        String newValue = parts[2];
        Tuple row = parseTuple(newValue);
        IO.println(table.update(key, row)
                ? "OK: Key = " + key + ", UPDATE value = " + newValue
                : "(not found)");
    }

    private static void handleDelete(Table table, String[] parts) throws IOException {
        if (parts.length != 2) {
            IO.println("Usage: DELETE <key>");
            return;
        }
        int key = Integer.parseInt(parts[1]);
        IO.println(table.delete(key) ? "OK: DELETE key = " + key : "(not found)");
    }

    private static void handleScan(Table table, String[] parts) throws IOException {
        if (parts.length != 3) {
            IO.println("Usage: SCAN <startKey> <endKey>");
            return;
        }
        int startKey = Integer.parseInt(parts[1]);
        int endKey = Integer.parseInt(parts[2]);
        List<Tuple> rows = table.rangeScan(startKey, endKey);
        if (rows.isEmpty()) {
            IO.println("(empty)");
            return;
        }
        IO.println("=== FOUND: ===");
        String columnNames = schema.getColumns().stream()
                .map(Column::name)
                .collect(Collectors.joining(", ", "[", "]"));
        IO.println(columnNames);
        rows.forEach(IO::println);
    }


    private static void handleStats(Table table) throws IOException {
        Table.TableStats s = table.stats();
        IO.println("=== GuckiDB Stats ===");
        IO.println("Data pages:         " + s.dataPages());
        IO.println("Index pages:        " + s.indexPages());
        IO.println("Live rows:          " + s.liveRows());
        IO.println("Tombstoned slots:   " + s.tombstonedSlots());
        IO.println("WAL size:           " + s.walBytes() + " bytes");
        IO.println(String.format(
                "Data pool:          hits=%d, misses=%d, evictions=%d (%d/%d)",
                s.dataPool().hits(), s.dataPool().misses(), s.dataPool().evictions(),
                s.dataPool().cachedPages(), s.dataPool().poolSize()
        ));
        IO.println(String.format(
                "Index pool:         hits=%d, misses=%d, evictions=%d (%d/%d)",
                s.indexPool().hits(), s.indexPool().misses(), s.indexPool().evictions(),
                s.indexPool().cachedPages(), s.indexPool().poolSize()
        ));

    }

    private static void handleCompact(Table table) throws IOException {
        Table.CompactResult r = table.compact();
        IO.println("OK (compacted)");
        IO.println("Live rows kept:         " + r.liveRows());
        IO.println("Tombstones reclaimed:   " + r.reclaimedTombstones());
        IO.println("Data pages:             " + r.oldDataPages() + " -> " + r.newDataPages());
        IO.println("Index pages:            " + r.oldIndexPages() + " -> " + r.newIndexPages());
    }

    private static void printHelp() {
        IO.println("""
                Commands:
                INSERT <key> <id> <active> <name>   Insert a row
                GET <key>                           Fetch a row by integer key
                UPDATE <key> <id> <active> <name>   Update an existing row
                UPSERT <key> <id> <active> <name>   Insert a row, or overwrite if key exists
                DELETE <key>                        Delete a row by key
                BEGIN                               Start a transaction (buffer writes until COMMIT)
                COMMIT                              Commit active transaction changes
                ROLLBACK                            Discard all changes in the active transaction
                SCAN <startKey> <endKey>            Range scan (inclusive)
                STATS                               Show page counts, live/tombstoned rows, WAL size and pool metrics
                COMPACT                             Rebuild data/index files to reclaim tombstones and shrink pages
                FLUSH                               Flush pages to disk and clear WriteAheadLog
                HELP                                Print this message :) (in case you didnt know you already did that)
                EXIT                                Flush, close and exit""");
    }
}
