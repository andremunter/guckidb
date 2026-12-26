package com.thegucki.guckidb.storage;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public class SlottedPage {
    public static final int PAGE_SIZE = 4096;

    // Header layout [slotCount (4 bytes)][freeSpacePointer (4bytes)]
    private static final int HEADER_SIZE = 8;
    private static final int SLOT_COUNT_OFFSET = 0;
    private static final int FREE_SPACE_POINTER_OFFSET = 4;

    // slot layout [rowOffset (4 bytes)][rowLength (4 bytes)]
    private static final int SLOT_SIZE = 8;

    private final int pageId;
    private final ByteBuffer buffer;

    // Creates a brand-new empty slotted page
    public SlottedPage(int pageId) {
        this.pageId = pageId;
        this.buffer = ByteBuffer.allocate(PAGE_SIZE);
        setSlotCount(0);
        setFreeSpacePointer(PAGE_SIZE);
    }

    // Wraps an existing Page read from DiskManager
    public SlottedPage(Page rawPage) {
        this.pageId = rawPage.getPageId();
        this.buffer = rawPage.getBuffer();
    }

    public int getPageId() {
        return pageId;
    }

    public ByteBuffer getBuffer() {
        return buffer;
    }

    public Page toRawPage() {
        Page page = new Page(pageId);
        buffer.rewind();
        page.getBuffer().clear();
        page.getBuffer().put(buffer);
        page.getBuffer().rewind();
        return page;
    }

    public int getSlotCount() {
        return buffer.getInt(SLOT_COUNT_OFFSET);
    }

    private void setSlotCount(int count) {
        buffer.putInt(SLOT_COUNT_OFFSET, count);
    }

    public int getFreeSpacePointer() {
        return buffer.getInt(FREE_SPACE_POINTER_OFFSET);
    }

    private void setFreeSpacePointer(int pointer) {
        buffer.putInt(FREE_SPACE_POINTER_OFFSET, pointer);
    }

    private int getSlotArrayEnd() {
        return HEADER_SIZE + (getSlotCount() * SLOT_SIZE);
    }

    /**
     * Inserts raw bytes into the page
     * Returns the new slotId, or -1 if the page does not have enough free space
     */
    public int insert(byte[] data) {
        int slotCount = getSlotCount();
        int freeSpacePointer = getFreeSpacePointer();
        int slotArrayEnd = getSlotArrayEnd();

        // Need room for the new row data + one new slot entry
        int availableSpace = freeSpacePointer - slotArrayEnd;
        if (availableSpace < data.length + SLOT_SIZE) {
            return -1; // page is full
        }

        // Write the row data growing backward from freeSpacePointer
        int newRowOffset = freeSpacePointer - data.length;
        buffer.position(newRowOffset);
        buffer.put(data);

        // Append the (offset, length) entry to the slot array
        int slotEntryOffset = HEADER_SIZE + (slotCount * SLOT_SIZE);
        buffer.putInt(slotEntryOffset, newRowOffset);
        buffer.putInt(slotEntryOffset + 4, data.length);

        // Update the header
        setFreeSpacePointer(newRowOffset);
        setSlotCount(slotCount + 1);

        return slotCount; // new slotId
    }

    // reads the raw bytes stored at slotId
    public byte[] get(int slotId) {
        if (slotId < 0 || slotId >= getSlotCount()) {
            throw new IndexOutOfBoundsException("Invalid slotId: " + slotId);
        }

        int slotEntryOffset = HEADER_SIZE + (slotId * SLOT_SIZE);
        int rowOffset = buffer.getInt(slotEntryOffset);
        int rowLength = buffer.getInt(slotEntryOffset + 4);

        byte[] data = new byte[rowLength];
        buffer.position(rowOffset);
        buffer.get(data);
        return data;
    }


    // helpers for UTF-8 strings
    public int insertString(String text) {
        return insert(text.getBytes(StandardCharsets.UTF_8));
    }

    public String getString(int slotId) {
        return new String(get(slotId), StandardCharsets.UTF_8);
    }
}
