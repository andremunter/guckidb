package com.thegucki.guckidb.storage;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public class Page {
    public static final int PAGE_SIZE = 4096;

    private final int pageId;
    private final ByteBuffer buffer;

    public Page(int pageId) {
        this.pageId = pageId;
        this.buffer = ByteBuffer.allocate(PAGE_SIZE);
    }

    public int getPageId() {
        return pageId;
    }

    public ByteBuffer getBuffer() {
        return buffer;
    }

    public void writeString(String text) {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        if (bytes.length + Integer.BYTES > PAGE_SIZE) {
            throw new IllegalArgumentException("String exceeds 4KB page size");
        }
        buffer.clear();
        buffer.putInt(bytes.length);
        buffer.put(bytes);
    }

    public String readString() {
        buffer.rewind();
        int length = buffer.getInt();
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
