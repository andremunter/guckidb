package com.thegucki.guckidb.storage;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public class SlottedPage {
    private static final int DELETED_LENGTH = -1;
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
    public SlottedPage(Page rawPage, boolean initialize) {
        this.pageId = rawPage.getPageId();
        this.buffer = rawPage.getBuffer();
        if (initialize) {
            setSlotCount(0);
            setFreeSpacePointer(PAGE_SIZE);
        }
    }

    // Wraps an existing Page read from DiskManager
    public SlottedPage(Page rawPage) {
        this(rawPage, false);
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

    /**
     * Marks a slot as deleted (tombstoned)
     * External (pageId, slotId) references to all other rows remain valid
     */
    public void delete(int slotId) {
        validateSlotId(slotId);
        int slotEntryOffset = HEADER_SIZE + (slotId * SLOT_SIZE);
        buffer.putInt(slotEntryOffset + 4, DELETED_LENGTH);
    }

    /**
     * Returns true if the slot exists and has not been deleted
     */
    public boolean isDeleted(int slotId) {
        validateSlotId(slotId);
        int slotEntryOffset = HEADER_SIZE + (slotId * SLOT_SIZE);
        return buffer.getInt(slotEntryOffset + 4) == DELETED_LENGTH;
    }

    /**
     * Reads the raw bytes stored at slotId, or returns null if deleted
     */
    public byte[] get(int slotId) {
        validateSlotId(slotId);

        int slotEntryOffset = HEADER_SIZE + (slotId * SLOT_SIZE);
        int rowOffset = buffer.getInt(slotEntryOffset);
        int rowLength = buffer.getInt(slotEntryOffset + 4);

        if (rowLength == DELETED_LENGTH) {
            return null; // Row was deleted
        }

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
        byte[] data = get(slotId);
        return data == null ? null : new String(data, StandardCharsets.UTF_8);
    }

    /**
     * Compacts the page by rewriting all mlive rows tightly against PAGE_SIZE
     * Keeps every slotId stable while reclaiming fragmented space from deleted rows
     */
    public void compact() {
        int slotCount = getSlotCount();
        ByteBuffer tempBuffer = ByteBuffer.allocate(PAGE_SIZE);
        int newFreeSpacePointer = PAGE_SIZE;

        // Walk through every slot; copy only live rows into tempBuffer from the end backward
        for (int slotId = 0; slotId < slotCount; slotId++) {
            int slotEntryOffset = HEADER_SIZE + (slotId * SLOT_SIZE);
            int rowOffset = buffer.getInt(slotEntryOffset);
            int rowLength = buffer.getInt(slotEntryOffset + 4);

            if (rowLength == DELETED_LENGTH) {
                // Keep the tombstone in the slot array so latere slotIds dont shift
                tempBuffer.putInt(slotEntryOffset, 0);
                tempBuffer.putInt(slotEntryOffset + 4, DELETED_LENGTH);
                continue;
            }

            // Copy live row bytes to their new packed location
            newFreeSpacePointer -= rowLength;
            byte[] rowData = new byte[rowLength];
            buffer.position(rowOffset);
            buffer.get(rowData);

            tempBuffer.position(newFreeSpacePointer);
            tempBuffer.put(rowData);

            // update the slot entry with the new offset
            tempBuffer.putInt(slotEntryOffset, newFreeSpacePointer);
            tempBuffer.putInt(slotEntryOffset + 4, rowLength);
        }

        // Write the updated header into tempBuffer
        tempBuffer.putInt(SLOT_COUNT_OFFSET, slotCount);
        tempBuffer.putInt(FREE_SPACE_POINTER_OFFSET, newFreeSpacePointer);

        // Replace the contents of our main buffer with the compacted page
        tempBuffer.clear();
        buffer.clear();
        buffer.put(tempBuffer);
        buffer.rewind();
    }

    private void validateSlotId(int slotId) {
        if (slotId < 0 || slotId >= getSlotCount()) {
            throw new IndexOutOfBoundsException("Invalid slotId: " + slotId);
        }
    }
}
