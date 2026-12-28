package com.thegucki.guckidb.index;

import com.thegucki.guckidb.storage.BufferPoolManager;
import com.thegucki.guckidb.storage.Page;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

public class BTreeIndex {
    public record RecordId(int pageId, int slotId) {}

    private final BufferPoolManager bpm;
    private int rootPageId;
    private int nextPageId;

    /**
     * Creates a brand-new B+ Tree with a single empty leaf as its root
     */
    public BTreeIndex(BufferPoolManager bpm, int startPageId) throws IOException {
        this.bpm = bpm;
        this.rootPageId = startPageId;
        this.nextPageId = startPageId + 1;

        Page rootPage = bpm.newPage(rootPageId);
        new BTreeLeafPage(rootPage, true); // initializes PAGE_TYPE_LEAF header
        bpm.unpinPage(rootPageId, true);
    }

    public int getRootPageId() { return this.rootPageId; }

    /**
     * Searches for key and returns its RecordId (dataPageId, slotId), or null if missing
     */
    public RecordId search(int key) throws IOException {
        int currentPageId = rootPageId;

        while (true) {
            Page page = bpm.fetchPage(currentPageId);
            int pageType = page.getBuffer().getInt(0);

            if (pageType == BTreeLeafPage.PAGE_TYPE_LEAF) {
                BTreeLeafPage leaf = new BTreeLeafPage(page, false);
                int idx = leaf.findKeyIndex(key);
                RecordId result = (idx == -1)
                        ? null
                        : new RecordId(leaf.getDataPageId(idx), leaf.getSlotId(idx));
                bpm.unpinPage(currentPageId, false);
                return result;
            }

            // Internal node: follow the child pointer
            BTreeInternalPage internal = new BTreeInternalPage(page, false);
            int childPageId = internal.lookupChild(key);
            bpm.unpinPage(currentPageId, false);
            currentPageId = childPageId;
        }
    }

    /**
     * Returns all RecordIds whose keys fall in [startKey, endKey] (inclusive), in sorted order
     */
    public List<RecordId> rangeScan(int startKey, int endKey) throws IOException {
        List<RecordId> results = new ArrayList<>();
        if (startKey > endKey) {
            return results;
        }

        // descend to the starting leaf
        int currentPageId = rootPageId;
        while (true) {
            Page page = bpm.fetchPage(currentPageId);
            int pageType = page.getBuffer().getInt(0);

            if (pageType == BTreeLeafPage.PAGE_TYPE_LEAF) {
                bpm.unpinPage(currentPageId, false);
                break;
            }

            BTreeInternalPage internal = new BTreeInternalPage(page, false);
            int childPage = internal.lookupChild(startKey);
            bpm.unpinPage(currentPageId, false);
            currentPageId = childPage;
        }

        // Walk across leaves following nextLeafPageId untul key > endKey
        while (currentPageId != BTreeLeafPage.NO_NEXT_PAGE) {
            Page page = bpm.fetchPage(currentPageId);
            BTreeLeafPage leaf = new BTreeLeafPage(page, false);
            int count = leaf.getKeyCount();

            for (int i = 0; i < count; i++) {
                int key = leaf.getKey(i);
                if (key < startKey) {
                    continue;
                }
                if (key > endKey) {
                    bpm.unpinPage(currentPageId, false);
                    return results;
                }
                results.add(new RecordId(leaf.getDataPageId(i), leaf.getSlotId(i)));
            }

            int nextLeafId = leaf.getNextLeafPageId();
            bpm.unpinPage(currentPageId, false);
            currentPageId = nextLeafId;
        }

        return results;
    }

    /**
     * Inserts (key -> dataPageId, slotId) into the B+ Tree
     */
    public void insert(int key, int dataPageId, int slotId) throws IOException {
        // track path of the internal parent page Ids so we can promote a split key upward
        Deque<Integer> parentPath = new ArrayDeque<>();
        int currentPageId = rootPageId;

        // descend to the target leaf
        while (true) {
            Page page = bpm.fetchPage(currentPageId);
            int pageType = page.getBuffer().getInt(0);

            if (pageType == BTreeLeafPage.PAGE_TYPE_LEAF) {
                BTreeLeafPage leaf = new BTreeLeafPage(page, false);

                // Fast path: fits in the leaf wihtout splitting
                if (leaf.insert(key, dataPageId, slotId)) {
                    bpm.unpinPage(currentPageId, true);
                    return;
                }

                // slow path: leaf is full -> split it
                splitLeafAndInsert(leaf, key, dataPageId, slotId, parentPath);
                return;
            }

            parentPath.push(currentPageId);
            BTreeInternalPage internal = new BTreeInternalPage(page, false);
            int childPageId = internal.lookupChild(key);
            bpm.unpinPage(currentPageId, false);
            currentPageId = childPageId;
        }
    }

    private void splitLeafAndInsert(BTreeLeafPage leftLeaf, int newKey, int newDataPageId, int newSlotId, Deque<Integer> parentPath) throws IOException {
        int totalKeys = leftLeaf.getKeyCount() + 1;
        int[] keys = new int[totalKeys];
        int[] pageIds = new int[totalKeys];
        int[] slotIds = new int[totalKeys];

        // merge existing leaf entries + the new entry into temporary sorted arrays
        int i = 0, j = 0;
        boolean inserted = false;
        while (i < leftLeaf.getKeyCount()) {
            if (!inserted && newKey < leftLeaf.getKey(i)) {
                keys[j] = newKey;
                pageIds[j] = newDataPageId;
                slotIds[j] = newSlotId;
                inserted = true;
            } else {
                keys[j] = leftLeaf.getKey(i);
                pageIds[j] = leftLeaf.getDataPageId(i);
                slotIds[j] = leftLeaf.getSlotId(i);
                i++;
            }
            j++;
        }

        if (!inserted) {
            keys[j] = newKey;
            pageIds[j] = newDataPageId;
            slotIds[j] = newSlotId;
        }

        // allocate the new right sibling leaf
        int rightPageId = nextPageId++;
        Page rightRaw = bpm.newPage(rightPageId);
        BTreeLeafPage rightLeaf = new BTreeLeafPage(rightRaw, true);

        // split entries in half
        int splitIndex = totalKeys / 2;
        leftLeaf.setKeyCount(0);
        for (int k = 0; k < splitIndex; k++) {
            leftLeaf.insert(keys[k], pageIds[k], slotIds[k]);
        }
        for (int k = splitIndex; k < totalKeys; k++) {
            rightLeaf.insert(keys[k], pageIds[k], slotIds[k]);
        }

        // Maintain the leaf linked list ofr range scans
        rightLeaf.setNextLeafPageId(leftLeaf.getNextLeafPageId());
        leftLeaf.setNextLeafPageId(rightPageId);

        int promotedKey = rightLeaf.getKey(0);
        int leftPageId = leftLeaf.getPageId();

        bpm.unpinPage(leftPageId, true);
        bpm.unpinPage(rightPageId, true);

        // promote the separator key upward
        if (parentPath.isEmpty()) {
            // Left leaf was the root -> create a brand-new root internal page
            int newRootId = nextPageId++;
            Page newRootRaw = bpm.newPage(newRootId);
            BTreeInternalPage newRoot = new BTreeInternalPage(newRootRaw, true);
            newRoot.setFirstChild(leftPageId);
            newRoot.insert(promotedKey, rightPageId);
            bpm.unpinPage(newRootId, true);

            this.rootPageId = newRootId;
        } else {
            // Insert into the existing parent internal node
            int parentId = parentPath.pop();
            Page parentRaw = bpm.fetchPage(parentId);
            BTreeInternalPage parent = new BTreeInternalPage(parentRaw, false);
            if (!parent.insert(promotedKey, rightPageId)) {
                bpm.unpinPage(parentId, false);
                throw new UnsupportedOperationException("Internal node split not implemented yet");
            }
            bpm.unpinPage(parentId, true);
        }
    }
}
