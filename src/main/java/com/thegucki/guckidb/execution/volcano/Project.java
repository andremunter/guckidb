package com.thegucki.guckidb.execution.volcano;

import com.thegucki.guckidb.schema.Column;
import com.thegucki.guckidb.schema.Schema;
import com.thegucki.guckidb.schema.Tuple;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class Project implements Operator {
    private final Operator child;
    private final int[] columnIndices;
    private final Schema outputSchema;

    public Project(Operator child, List<String> columnNames) {
        this.child = child;
        Schema inputSchema = child.outputSchema();

        // resolve column indices once up front so next() avoids string lookups per row
        this.columnIndices = new int[columnNames.size()];
        List<Column> outColumns = new ArrayList<>(columnNames.size());

        for (int i = 0; i < columnNames.size(); i++) {
            int idx = inputSchema.getColumnIndex(columnNames.get(i));
            this.columnIndices[i] = idx;
            outColumns.add(inputSchema.getColumn(idx));
        }
        this.outputSchema = new Schema(outColumns);
    }

    @Override
    public void open() throws IOException { child.open(); }

    @Override
    public Tuple next() throws IOException {
        Tuple row = child.next();
        if (row == null) return null;

        Object[] values = new Object[columnIndices.length];
        for (int i = 0; i < columnIndices.length; i++) {
            values[i] = row.getValue(columnIndices[i]);
        }

        return new Tuple(values);
    }

    @Override
    public Schema outputSchema() { return outputSchema; }

    @Override
    public void close() { child.close(); }
}
