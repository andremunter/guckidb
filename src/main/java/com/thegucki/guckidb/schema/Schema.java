package com.thegucki.guckidb.schema;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public class Schema {
    private final List<Column> columns;
    private final Map<String, Integer> nameToIndex = new HashMap<>();

    public Schema(List<Column> columns) {
        if (columns == null || columns.isEmpty()) {
            throw new IllegalArgumentException("Schema must have at least one column");
        }
        this.columns = List.copyOf(columns);
        for (int i = 0; i < this.columns.size(); i++) {
            String key = this.columns.get(i).name().toLowerCase(Locale.ROOT);
            if (nameToIndex.putIfAbsent(key, i) != null) {
                throw new IllegalArgumentException("Duplicate column name: " + this.columns.get(i).name());
            }
        }
    }

    public List<Column> getColumns() { return columns; }
    public Column getColumn(int index) { return columns.get(index); }
    public int columnCount() { return columns.size(); }
    public int getColumnIndex(String name) {
        Integer idx = nameToIndex.get(name.toLowerCase(Locale.ROOT));
        if (idx == null) {
            throw new IllegalArgumentException("Unknown column: " + name);
        }
        return idx;
    }
}
