package com.thegucki.guckidb.index;

import com.thegucki.guckidb.storage.Page;

import java.nio.ByteBuffer;

public class BTreeLeafPage {
    public static final int PAGE_TYPE_LEAF = 2;
    public static final int NO_NEXT_PAGE = -1;

    private static final int HEADER_SIZE = 12;
    private static final int PAGE_TYPE_OFFSET = 0;
    private static final int KEY_COUNT_OFFSET = 4;
    private static final int NEXT_LEAF_OFFSET = 8;

    private static final int ENTRY_SIZE = 12;
    public static final int MAX_KEYS = (Page.PAGE_SIZE - HEADER_SIZE) / ENTRY_SIZE; // 340

    private final Page page;
    private final ByteBuffer buffer;

    private final int maxKeys;

    public BTreeLeafPage(Page page, boolean initialize) {
        this(page, initialize, MAX_KEYS);
    }

    public BTreeLeafPage(Page page, boolean initialize, int maxKeys) {
        this.page = page;
        this.buffer = page.getBuffer();
        this.maxKeys = maxKeys;
        if (initialize) {
            buffer.putInt(PAGE_TYPE_OFFSET, PAGE_TYPE_LEAF);
            buffer.putInt(KEY_COUNT_OFFSET, 0);
            buffer.putInt(NEXT_LEAF_OFFSET, NO_NEXT_PAGE);
        }
    }

    public int getPageId() { return page.getPageId(); }

    public int getKeyCount() { return buffer.getInt(KEY_COUNT_OFFSET); }
    public void setKeyCount(int count) { buffer.putInt(KEY_COUNT_OFFSET, count); }

    public int getNextLeafPageId() { return buffer.getInt(NEXT_LEAF_OFFSET); }
    public void setNextLeafPageId(int pageId) { buffer.putInt(NEXT_LEAF_OFFSET, pageId); }

    public int entryOffset(int index) { return HEADER_SIZE + (index * ENTRY_SIZE); }

    public int getKey(int index) { return buffer.getInt(entryOffset(index)); }
    public int getDataPageId(int index) { return buffer.getInt(entryOffset(index) + 4); }
    public int getSlotId(int index) { return buffer.getInt(entryOffset(index) + 8); }

    public void setRecordId(int index, int dataPageId, int slotId) {
        int target = entryOffset(index);
        buffer.putInt(target + 4, dataPageId);
        buffer.putInt(target + 8, slotId);
    }

    /** Binary search returning the index of key, or -1 if not found */
    public int findKeyIndex(int key) {
        int lo = 0, hi = getKeyCount() - 1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            int midKey = getKey(mid);
            if (midKey == key) return mid;
            if (midKey < key) lo = mid + 1;
            else hi = mid - 1;
        }
        return -1;
    }

    /** Inserts (key, dataPageId, slotId) in sorted order. Return false if full */
    public boolean insert(int key, int dataPageId, int slotId) {
        int count = getKeyCount();
        if (count >= maxKeys) {
            return false;
        }

        // Shift larger entires on slot to the right
        int i = count - 1;
        while (i >= 0 && getKey(i) > key) {
            copyEntry(i, i + 1);
            i--;
        }

        int target = entryOffset(i + 1);
        buffer.putInt(target, key);
        buffer.putInt(target + 4, dataPageId);
        buffer.putInt(target + 8, slotId);
        buffer.putInt(KEY_COUNT_OFFSET, count + 1);
        return true;
    }

    private void copyEntry(int fromIndex, int toIndex) {
        int src = entryOffset(fromIndex);
        int dst = entryOffset(toIndex);
        buffer.putInt(dst, buffer.getInt(src));
        buffer.putInt(dst + 4, buffer.getInt(src + 4));
        buffer.putInt(dst + 8, buffer.getInt(src + 8));
    }

}
