package com.thegucki.guckidb.execution.volcano;

import com.thegucki.guckidb.schema.Schema;
import com.thegucki.guckidb.schema.Tuple;

import java.io.IOException;
import java.util.function.Predicate;

public class Filter implements Operator {
    private final Operator child;
    private final Predicate<Tuple> predicate;

    public Filter(Operator child, Predicate<Tuple> predicate) {
        this.child = child;
        this.predicate = predicate;
    }

    @Override
    public void open() throws IOException {
        child.open();
    }

    @Override
    public Tuple next() throws IOException {
        Tuple row;
        while ((row = child.next()) != null) {
            if (predicate.test(row)) {
                return row;
            }
        }

        return null;
    }

    @Override
    public Schema outputSchema() { return child.outputSchema(); }

    @Override
    public void close() { child.close(); }
}
