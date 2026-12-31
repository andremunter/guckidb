package com.thegucki.guckidb.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

public class WriteAheadLog implements AutoCloseable {
    public enum OpType {
        INSERT((byte) 1),
        UPDATE((byte) 2),
        DELETE((byte) 3),
        BEGIN((byte) 4),
        COMMIT((byte) 5),
        ROLLBACK((byte) 6);

        final byte code;

        OpType(byte code) {
            this.code = code;
        }

        static OpType fromCode(byte code) {
            return switch (code) {
                case 1 -> INSERT;
                case 2 -> UPDATE;
                case 3 -> DELETE;
                case 4 -> BEGIN;
                case 5 -> COMMIT;
                case 6 -> ROLLBACK;
                default -> throw new IllegalStateException("Unknown WAL opType " + code);
            };
        }
    }

    public record LogRecord(OpType opType, int txId, int key, String value) {}

    private static final int HEADER_SIZE = 1 + Integer.BYTES + Integer.BYTES + Integer.BYTES; // 1 + 4 + 4 + 4 IS 13 FOR ANYONE ASKING LOL BECAUSE IT USED TO BE 9 XD,
    private static final int CRC_SIZE = Integer.BYTES; // 4 bytes, heh :]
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

    public void logInsert(int txId, int key, String value) throws IOException {
        append(OpType.INSERT, txId, key, value);
    }

    public void logUpdate(int txId, int key, String value) throws IOException {
        append(OpType.UPDATE, txId, key, value);
    }

    public void logDelete(int txId, int key) throws IOException {
        append(OpType.DELETE, txId, key, null);
    }

    public void logBegin(int txId) throws IOException {
        append(OpType.BEGIN, txId, 0, null);
    }

    public void logCommit(int txId) throws IOException {
        append(OpType.COMMIT, txId, 0, null);
    }

    public void logRollback(int txId) throws IOException {
        append(OpType.ROLLBACK, txId, 0, null);
    }

    /**
     * Reads all complete records from wal.log in order
     * Stops cleanly if trailing partial or corrupted/checksum-mismatched records is encountered
     */
    public List<LogRecord> readAll() throws IOException {
        List<LogRecord> records = new ArrayList<>();
        long fileSize = channel.size();
        long pos = 0;
        ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
        CRC32C crc = new CRC32C();

        while (pos + HEADER_SIZE <= fileSize) {
            header.clear();
            int read = readFully(header, pos);
            if (read < HEADER_SIZE) {
                break; // incomplete header from a crash mid-append
            }
            header.flip();

            OpType opType;
            try {
                opType = OpType.fromCode(header.get());
            } catch (IllegalStateException e) {
                break; // corrupted opType byte
            }
            int txId = header.getInt();
            int key = header.getInt();
            int valueLen = header.getInt();

            if (valueLen < 0 || pos + HEADER_SIZE + valueLen + CRC_SIZE > fileSize) {
                break; // incomplete payload from a crash mid-append
            }

            ByteBuffer tail = ByteBuffer.allocate(valueLen + CRC_SIZE);
            if (readFully(tail, pos + HEADER_SIZE) < valueLen + CRC_SIZE) {
                break;
            }
            tail.flip();

            byte[] valueBytes = new byte[valueLen];
            tail.get(valueBytes);
            int storedCrc = tail.getInt();

            crc.reset();
            crc.update(header.array(), 0, HEADER_SIZE);
            crc.update(valueBytes, 0, valueLen);
            if ((int) crc.getValue() != storedCrc) {
                break; // checksum mismatch (corrupted / torn write)
            }

            String value = (opType == OpType.INSERT || opType == OpType.UPDATE)
                    ? new String(valueBytes, StandardCharsets.UTF_8)
                    : null;

            records.add(new LogRecord(opType, txId, key, value));
            pos += HEADER_SIZE + valueLen + CRC_SIZE;
        }

        return records;
    }

    public void clear() throws IOException {
        channel.truncate(0);
        channel.position(0);
        channel.force(true);
    }

    private void append(OpType opType, int txId, int key, String value) throws IOException {
        byte[] valueBytes = (value == null) ? new byte[0] : value.getBytes(StandardCharsets.UTF_8);
        int payLoadAndHeaderLen = HEADER_SIZE + valueBytes.length;
        ByteBuffer buffer = ByteBuffer.allocate(payLoadAndHeaderLen + CRC_SIZE);

        buffer.put(opType.code);
        buffer.putInt(txId);
        buffer.putInt(key);
        buffer.putInt(valueBytes.length);
        buffer.put(valueBytes);

        CRC32C crc = new CRC32C();
        crc.update(buffer.array(), 0, payLoadAndHeaderLen);
        buffer.putInt((int) crc.getValue());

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

    public long size() throws IOException { return channel.size(); }

    @Override
    public void close() throws IOException {
        channel.close();
    }

}
