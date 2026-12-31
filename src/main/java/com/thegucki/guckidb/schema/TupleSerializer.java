package com.thegucki.guckidb.schema;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public class TupleSerializer {
    private TupleSerializer() {}

    public static byte[] serialize(Tuple tuple, Schema schema) {
        int colCount = schema.columnCount();
        if (tuple.size() != colCount) {
            throw new IllegalArgumentException("Tuple has " + tuple.size() + " values, expected " + colCount);
        }

        int bitmapSize = (colCount + 7) / 8;
        byte[] nullBitmap = new byte[bitmapSize];
        byte[][] stringBytes = new byte[colCount][];
        int dataSize = 0;

        for (int i = 0; i < colCount; i++) {
            Object val = tuple.getValue(i);
            if (val == null) {
                nullBitmap[i / 8] |= (byte) (1 << (i % 8));
                continue;
            }

            DataType type = schema.getColumn(i).type();
            switch (type) {
                case INT    -> {
                    requireType(val, Integer.class, i, type);
                    dataSize += Integer.BYTES;
                }
                case LONG   -> {
                    requireType(val, Long.class, i, type);
                    dataSize += Long.BYTES;
                }
                case BOOL   -> {
                    requireType(val, Boolean.class, i, type);
                    dataSize += 1;
                }
                case STRING -> {
                    requireType(val, String.class, i, type);
                    byte[] encoded = ((String) val).getBytes(StandardCharsets.UTF_8);
                    stringBytes[i] = encoded;
                    dataSize += Integer.BYTES + encoded.length;
                }
            }
        }

        ByteBuffer buffer = ByteBuffer.allocate(bitmapSize + dataSize);
        buffer.put(nullBitmap);

        for (int i = 0; i < colCount; i++) {
            Object val = tuple.getValue(i);
            if (val == null) continue;

            switch (schema.getColumn(i).type()) {
                case INT    -> buffer.putInt((Integer) val);
                case LONG   -> buffer.putLong((Long) val);
                case BOOL   -> buffer.put((byte) ((boolean) val ? 1 : 0));
                case STRING -> {
                    buffer.putInt(stringBytes[i].length);
                    buffer.put(stringBytes[i]);
                }
            }
        }
        return buffer.array();
    }

    public static Tuple deserialize(byte[] bytes, Schema schema) {
        int colCount = schema.columnCount();
        int bitmapSize = (colCount + 7) / 8;
        if (bytes.length < bitmapSize) {
            throw new IllegalArgumentException("Corrupted tuple: shorter than null bitmap");
        }

        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        byte[] nullBitmap = new byte[bitmapSize];
        buffer.get(nullBitmap);

        Object[] values = new Object[colCount];
        for (int i = 0; i < colCount; i++) {
            boolean isNull = ((nullBitmap[i / 8] >> (i % 8)) & 1) == 1;
            if (isNull) {
                values[i] = null;
                continue;
            }

            switch (schema.getColumn(i).type()) {
                case INT    -> values[i] = buffer.getInt();
                case LONG   -> values[i] = buffer.getLong();
                case BOOL   -> values[i] = buffer.get() != 0;
                case STRING -> {
                    int len = buffer.getInt();
                    byte[] strBytes = new byte[len];
                    buffer.get(strBytes);
                    values[i] = new String(strBytes, StandardCharsets.UTF_8);
                }
            }
        }
        return new Tuple(values);
    }

    private static void requireType(Object value, Class<?> expected, int index, DataType type) {
        if (!expected.isInstance(value)) {
            throw new IllegalArgumentException(String.format(
                    "Column %d expects %s, got %s",
                    index, type, value.getClass().getSimpleName()
            ));
        }
    }
}
