package com.thegucki.guckidb.storage;

import java.io.IOException;
import java.util.*;

public class BufferPoolManager {
    private final DiskManager diskManager;
    private final int poolSize;

    // Fixed-size array of memory framed
    private final Frame[] frames;
    // Maps pageId > frameId
    private final Map<Integer, Integer> pageTable = new HashMap<>();
    // free frame indices not yet holding any page
    private final Deque<Integer> freeFrames = new ArrayDeque<>();
    // unpinned frame indices eligible for evicion (front = least recendly used)
    private final LinkedList<Integer> replacer = new LinkedList<>();

    public BufferPoolManager(DiskManager diskManager, int poolSize) {
        this.diskManager = diskManager;
        this.poolSize = poolSize;
        this.frames = new Frame[poolSize];
        for (int i = 0; i < poolSize; i++) {
            frames[i] = new Frame();
            freeFrames.addLast(i);
        }
    }

    /**
     * Returns the SlottedPage for pageId, loading it from disk if needed
     * Increments the page's pinCount so it wont be evicted while in use
     */
    public SlottedPage fetchPage(int pageId) throws IOException {
        // cache hit: already in memory
        if (pageTable.containsKey(pageId)) {
            int frameId = pageTable.get(pageId);
            Frame frame = frames[frameId];
            frame.pinCount++;
            replacer.remove((Integer) frameId); // Remove from eviction candidates while pinned
            return frame.page;
        }

        // cache miss: need a free or evictable frame
        Integer frameId = findAvailableFrame();
        if (frameId == null) {
            throw new IllegalStateException("Buffer pool is full and all pages are pinned");
        }

        Frame frame = frames[frameId];

        // Evict old page if frame was occupied
        if (frame.page != null) {
            if (frame.isDirty) {
                diskManager.writePage(frame.page.toRawPage());
            }
            pageTable.remove(frame.page.getPageId());
        }

        // load requested page from disk into the frame
        Page rawPage = diskManager.readPage(pageId);
        SlottedPage slottedPage= new SlottedPage(rawPage);

        frame.page = slottedPage;
        frame.pinCount = 1;
        frame.isDirty = false;
        pageTable.put(pageId, frameId);

        return slottedPage;
    }

    /**
     * Created a brand-new empty SlottedPage in the buffer pool
     */
    public SlottedPage newPage(int pageId) throws IOException {
        Integer frameId = findAvailableFrame();
        if (frameId == null) {
            throw new IllegalStateException("Buffer pool is full and all pages are pinned!");
        }

        Frame frame = frames[frameId];
        if (frame.page != null) {
            if (frame.isDirty) {
                diskManager.writePage(frame.page.toRawPage());
            }
            pageTable.remove(frame.page.getPageId());
        }

        SlottedPage newPage = new SlottedPage(pageId);
        frame.page = newPage;
        frame.pinCount = 1;
        frame.isDirty = true; // brand-new page should be flushed to disk
        pageTable.put(pageId, frameId);

        return newPage;
    }

    /**
     * Releases a page after the caller finishes reading/writing it
     */
    public void unpinPage(int pageId, boolean isDirty) {
        Integer frameId = pageTable.get(pageId);
        if (frameId == null) {
            throw new IllegalArgumentException("Page not in buffer pool: " + pageId);
        }

        Frame frame = frames[frameId];
        if (frame.pinCount <= 0) {
            throw new IllegalStateException("Page already unpinned: " + pageId);
        }


        if (isDirty) {
            frame.isDirty = true;
        }
        frame.pinCount--;

        if (frame.pinCount == 0) {
            // eligible for eviction (added to the back as most recently used)
            replacer.addLast(frameId);
        }
    }

    /**
     * Writes a specific dirty page to disk immediately
     */
    public void flushPage(int pageId) throws IOException {
        Integer frameId = pageTable.get(pageId);
        if(frameId == null) {
            return;
        }
        Frame frame = frames[frameId];
        if (frame.isDirty && frame.page != null) {
            diskManager.writePage(frame.page.toRawPage());
            frame.isDirty = false;
        }
    }

    /**
     * Flushes all dirty pages in the buffer pool to disk
     */
    public void flushAllPages() throws IOException {
        for (int pageId : pageTable.keySet()) {
            flushPage(pageId);
        }
    }

    private Integer findAvailableFrame() {
        if (!freeFrames.isEmpty()) {
            return freeFrames.removeFirst();
        }
        if (!replacer.isEmpty()) {
            return replacer.removeFirst(); // Evictsleast recently used unpinned frame
        }
        return null;
    }

    private static class Frame {
        SlottedPage page;
        int pinCount = 0;
        boolean isDirty = false;
    }
}
