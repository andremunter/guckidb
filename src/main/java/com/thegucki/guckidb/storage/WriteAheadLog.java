package com.thegucki.guckidb.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

public class WriteAheadLog implements AutoCloseable {
    public enum OpType {
        INSERT((byte) 1),
        UPDATE((byte) 2),
        DELETE((byte) 3);

        final byte code;

        OpType(byte code) {
            this.code = code;
        }

        static OpType fromCode(byte code) {
            return switch (code) {
                case 1 -> INSERT;
                case 2 -> UPDATE;
                case 3 -> DELETE;
                default -> throw new IllegalStateException("Unknown WAL opType" + code);
            };
        }
    }

    public record LogRecord(OpType opType, int key, String value) {}

    private static final int HEADER_SIZE = 1 + Integer.BYTES + Integer.BYTES; // 1 + 4 + 4 IS 9 FOR ANYONE ASKING LOL
    private final FileChannel channel;

    public WriteAheadLog(Path walPath) throws IOException {
        this.channel = FileChannel.open(
                walPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );

        // always start appending at the end of existing log
        this.channel.position(this.channel.size());
    }

    public void logInsert(int key, String value) throws IOException {
        append(OpType.INSERT, key, value);
    }

    public void logUpdate(int key, String value) throws IOException {
        append(OpType.UPDATE, key, value);
    }

    public void logDelete(int key) throws IOException {
        append(OpType.DELETE, key, null);
    }

    /**
     * Reads all complete records from wal.log in order
     * Stops cleanly if trailing partial record is encountered (e.g., mid-write crash)
     */
    public List<LogRecord> readAll() throws IOException {
        List<LogRecord> records = new ArrayList<>();
        long fileSize = channel.size();
        long pos = 0;
        ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);

        while (pos + HEADER_SIZE <= fileSize) {
            header.clear();
            int read = readFully(header, pos);
            if (read < HEADER_SIZE) {
                break; // incomplete header from a crash mid-append
            }
            header.flip();

            OpType opType = OpType.fromCode(header.get());
            int key = header.getInt();
            int valueLen = header.getInt();

            if (valueLen < 0 || pos + HEADER_SIZE + valueLen > fileSize) {
                break; // incomplete payload from a crash mid-append
            }

            String value = null;
            if (opType != OpType.DELETE) {
                ByteBuffer payLoad = ByteBuffer.allocate(valueLen);
                if (readFully(payLoad, pos + HEADER_SIZE) < valueLen) {
                    break;
                }
                payLoad.flip();
                byte[] bytes = new byte[valueLen];
                payLoad.get(bytes);
                value = new String(bytes, StandardCharsets.UTF_8);
            }

            records.add(new LogRecord(opType, key, value));
            pos += HEADER_SIZE + valueLen;
        }

        return records;
    }

    public void clear() throws IOException {
        channel.truncate(0);
        channel.position(0);
        channel.force(true);
    }

    private void append(OpType opType, int key, String value) throws IOException {
        byte[] valueBytes = (value == null) ? new byte[0] : value.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.allocate(HEADER_SIZE + valueBytes.length);

        buffer.put(opType.code);
        buffer.putInt(key);
        buffer.putInt(valueBytes.length);
        buffer.put(valueBytes);
        buffer.flip();

        long pos = channel.size();
        while (buffer.hasRemaining()) {
            pos += channel.write(buffer, pos);
        }
        channel.force(true);
    }

    private int readFully(ByteBuffer buffer, long startPos) throws IOException {
        int totalRead = 0;
        while (buffer.hasRemaining()) {
            int n = channel.read(buffer, startPos + totalRead);
            if (n == -1) {
                break;
            }
            totalRead += n;
        }
        return totalRead;
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }

}
