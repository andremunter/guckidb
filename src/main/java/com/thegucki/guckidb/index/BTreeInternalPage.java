package com.thegucki.guckidb.index;

import com.thegucki.guckidb.storage.Page;

import java.nio.ByteBuffer;

public class BTreeInternalPage {
    public static final int PAGE_TYPE_INTERNAL = 1;

    private static final int HEADER_SIZE = 12;
    private static final int PAGE_TYPE_OFFSET = 0;
    private static final int KEY_COUNT_OFFSET = 4;
    private static final int FIRST_CHILD_OFFSET = 8;

    private static final int ENTRY_SIZE = 8;
    public static final int MAX_KEYS = (Page.PAGE_SIZE - HEADER_SIZE) / ENTRY_SIZE;

    private final Page page;
    private final ByteBuffer buffer;

    private final int maxKeys;

    public BTreeInternalPage(Page page, boolean initialize) {
        this(page, initialize, MAX_KEYS);
    }

    public BTreeInternalPage(Page page, boolean initialize, int maxKeys) {
        this.page = page;
        this.buffer = page.getBuffer();
        this.maxKeys = maxKeys;
        if (initialize) {
            buffer.putInt(PAGE_TYPE_OFFSET, PAGE_TYPE_INTERNAL);
            buffer.putInt(KEY_COUNT_OFFSET, 0);
            buffer.putInt(FIRST_CHILD_OFFSET, -1);
        }
    }

    public int getPageId() { return page.getPageId(); }
    public int getKeyCount() { return buffer.getInt(KEY_COUNT_OFFSET); }
    public void setKeyCount(int count) { buffer.putInt(KEY_COUNT_OFFSET, count); }
    public int getFirstChild() { return buffer.getInt(FIRST_CHILD_OFFSET); }
    public void setFirstChild(int childPageId) { buffer.putInt(FIRST_CHILD_OFFSET, childPageId); }

    private int entryOffset(int index) { return HEADER_SIZE + (index * ENTRY_SIZE); }

    public int getKey(int index) { return buffer.getInt(entryOffset(index)); }
    public int getRightChild(int index) { return buffer.getInt(entryOffset(index) + 4); };

    /** Returns the child pageId to descend into for the given search key */
    public int lookupChild(int key) {
        int count = getKeyCount();
        int lo = 0, hi = count - 1;
        int resultChild = getFirstChild();

        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            if (getKey(mid) <= key) {
                resultChild = getRightChild(mid);
                lo = mid +1;
            } else {
                hi = mid -1;
            }
        }
        return resultChild;
    }

    /** Inserts (separatorKey, rightChildPageId) in sorted order. Returns false if full */
    public boolean insert(int separatorKey, int rightChildPageId) {
        int count = getKeyCount();
        if (count >= maxKeys) {
            return false;
        }

        int i = count - 1;
        while (i >= 0 && getKey(i) > separatorKey) {
            int src = entryOffset(i);
            int dst = entryOffset(i + 1);
            buffer.putInt(dst, buffer.getInt(src));
            buffer.putInt(dst + 4, buffer.getInt(src + 4));
            i--;
        }

        int target = entryOffset(i + 1);
        buffer.putInt(target, separatorKey);
        buffer.putInt(target + 4, rightChildPageId);
        buffer.putInt(KEY_COUNT_OFFSET, count + 1);
        return true;
    }
}
