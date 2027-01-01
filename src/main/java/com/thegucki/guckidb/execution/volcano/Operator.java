package com.thegucki.guckidb.execution.volcano;

import com.thegucki.guckidb.schema.Schema;
import com.thegucki.guckidb.schema.Tuple;

import java.io.IOException;

public interface Operator extends AutoCloseable {
    void open() throws IOException;

    /**
     * Callers must invoke open() before pulling and close() afterward
     * @return Next tuple, or null at end of file
     */
    Tuple next() throws IOException;
    Schema outputSchema();

    @Override
    void close();
}
