package com.thegucki.guckidb.storage;

import java.nio.ByteBuffer;

public class MetaPage {
    public static final int META_PAGE_ID = 0;
    public static final int MAGIC = 0x4755434B; // "GUCK"
    public static final int CURRENT_VERSION = 1;

    private static final int MAGIC_OFFSET = 0;
    private static final int VERSION_OFFSET = 4;
    private static final int ROOT_PAGE_ID_OFFSET = 8;
    private static final int NEXT_PAGE_ID_OFFSET = 12;

    private final Page page;
    private final ByteBuffer buffer;

    public MetaPage(Page page, boolean initialize) {
        this.page = page;
        this.buffer = page.getBuffer();
        if (initialize) {
            buffer.putInt(MAGIC_OFFSET, MAGIC);
            buffer.putInt(VERSION_OFFSET, CURRENT_VERSION);
            buffer.putInt(ROOT_PAGE_ID_OFFSET, -1);
            buffer.putInt(NEXT_PAGE_ID_OFFSET, 1);
        }
    }

    public boolean isValid() {
        return buffer.getInt(MAGIC_OFFSET) == MAGIC
                && buffer.getInt(VERSION_OFFSET) == CURRENT_VERSION;
    }

    public int getRootPageId() { return buffer.getInt(ROOT_PAGE_ID_OFFSET); }
    public void setRootPageId(int rootPageId) { buffer.putInt(ROOT_PAGE_ID_OFFSET, rootPageId); }
    public int getNextPageId() { return buffer.getInt(NEXT_PAGE_ID_OFFSET); }
    public void setNextPageId(int nextPageId) { buffer.putInt(NEXT_PAGE_ID_OFFSET, nextPageId); }
}
