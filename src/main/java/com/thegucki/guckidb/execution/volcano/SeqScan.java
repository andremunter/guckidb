package com.thegucki.guckidb.execution.volcano;

import com.thegucki.guckidb.schema.Schema;
import com.thegucki.guckidb.schema.Tuple;
import com.thegucki.guckidb.schema.TupleSerializer;
import com.thegucki.guckidb.table.Table;

import java.io.IOException;

public class SeqScan implements Operator {
    private final Table table;
    private final Schema schema;
    private Table.RawScanCursor cursor;

    public SeqScan(Table table) {
        this.table = table;
        this.schema = table.getSchema();
    }

    // SeqScan owns the RawScanCursor lifecycle. open() acquires it and close() unpins the active page frame
    @Override
    public void open() { this.cursor = table.openRawScan(); }

    @Override
    public Tuple next() throws IOException {
        if (cursor == null) {
            throw new IllegalStateException("SeqScan is not open");
        }

        byte[] bytes = cursor.next();
        if (bytes == null) return null;

        return TupleSerializer.deserialize(bytes, schema);
    }

    @Override
    public Schema outputSchema() { return schema; }

    @Override
    public void close() {
        if (cursor != null) {
            cursor.close();
            cursor = null;
        }
    }
}
