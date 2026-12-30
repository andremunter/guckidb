package com.thegucki.guckidb.index;

import com.thegucki.guckidb.storage.BufferPoolManager;
import com.thegucki.guckidb.storage.MetaPage;
import com.thegucki.guckidb.storage.Page;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

public class BTreeIndex {
    public record RecordId(int pageId, int slotId) {}
    public record Entry(int key, RecordId recordId) {};

    private final BufferPoolManager bpm;
    private int rootPageId;
    private int nextPageId;

    private final int leafMaxKeys;
    private final int internalMaxKeys;

    private final boolean useMetaPage;

    /**
     * Creates a brand-new B+ Tree with a single empty leaf as its root
     */
    public BTreeIndex(BufferPoolManager bpm, int startPageId) throws IOException {
        this(bpm, startPageId, BTreeLeafPage.MAX_KEYS, BTreeInternalPage.MAX_KEYS);
    }

    public BTreeIndex(BufferPoolManager bpm, int startPageId, int leafMaxKeys, int internalMaxKeys) throws IOException {
        this.bpm = bpm;
        this.rootPageId = startPageId;
        this.nextPageId = startPageId + 1;
        this.leafMaxKeys = leafMaxKeys;
        this.internalMaxKeys = internalMaxKeys;
        this.useMetaPage = false;

        Page rootPage = bpm.newPage(rootPageId);
        new BTreeLeafPage(rootPage, true, leafMaxKeys); // initializes PAGE_TYPE_LEAF header
        bpm.unpinPage(rootPageId, true);
    }

    /** Reopens an existing B+ Tree from its persisted rootPageId and nextPageId */
    private BTreeIndex(BufferPoolManager bpm, int rootPageId, int nextPageId, int leafMaxKeys, int internalMaxKeys) {
        this.bpm = bpm;
        this.rootPageId = rootPageId;
        this.nextPageId = nextPageId;
        this.leafMaxKeys = leafMaxKeys;
        this.internalMaxKeys = internalMaxKeys;
        this.useMetaPage = true;
    }

    /** Opens an existing B+ Tree using MetaPage (page0), or initializes a brand-new one, starting at page 1 */
    public static BTreeIndex openOrCreate(BufferPoolManager bpm) throws IOException {
        return openOrCreate(bpm, BTreeLeafPage.MAX_KEYS, BTreeInternalPage.MAX_KEYS);
    }

    public static BTreeIndex openOrCreate(BufferPoolManager bpm, int leafMaxKeys, int internalMaxKeys) throws IOException {
        Page rawMeta = bpm.fetchPage(MetaPage.META_PAGE_ID);
        MetaPage metaPage = new MetaPage(rawMeta, false);

        if (metaPage.isValid()) {
            int rootId = metaPage.getRootPageId();
            int nextId = metaPage.getNextPageId();
            bpm.unpinPage(MetaPage.META_PAGE_ID, false);
            return new BTreeIndex(bpm, rootId, nextId, leafMaxKeys, internalMaxKeys);
        }

        // brand-new db file. initialize MetaPage on page 0 and root leaf on page 1
        metaPage = new MetaPage(rawMeta, true);
        int initialRootId = 1;
        int initialNextId = 2;
        metaPage.setRootPageId(initialRootId);
        metaPage.setNextPageId(initialNextId);
        bpm.unpinPage(MetaPage.META_PAGE_ID, true);

        Page rootPage = bpm.newPage(initialRootId);
        new BTreeLeafPage(rootPage, true, leafMaxKeys);
        bpm.unpinPage(initialRootId, true);

        return new BTreeIndex(bpm, initialRootId, initialNextId, leafMaxKeys, internalMaxKeys);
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

            BTreeInternalPage internal = new BTreeInternalPage(page, false, internalMaxKeys);
            int childPage = internal.lookupChild(startKey);
            bpm.unpinPage(currentPageId, false);
            currentPageId = childPage;
        }

        // Walk across leaves following nextLeafPageId untul key > endKey
        while (currentPageId != BTreeLeafPage.NO_NEXT_PAGE) {
            Page page = bpm.fetchPage(currentPageId);
            BTreeLeafPage leaf = new BTreeLeafPage(page, false, leafMaxKeys);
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
                BTreeLeafPage leaf = new BTreeLeafPage(page, false, leafMaxKeys);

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
            BTreeInternalPage internal = new BTreeInternalPage(page, false, internalMaxKeys);
            int childPageId = internal.lookupChild(key);
            bpm.unpinPage(currentPageId, false);
            currentPageId = childPageId;
        }
    }

    public boolean update(int key, int newDataPageId, int newSlotId) throws IOException {
        int currentPageId = rootPageId;

        while (true) {
            Page page = bpm.fetchPage(currentPageId);
            int pageType = page.getBuffer().getInt(0);

            if (pageType == BTreeLeafPage.PAGE_TYPE_LEAF) {
                BTreeLeafPage leaf = new BTreeLeafPage(page, false, leafMaxKeys);
                int idx = leaf.findKeyIndex(key);
                if (idx == -1) { // not found in leaf, unpin and return
                    bpm.unpinPage(currentPageId, false);
                    return false;
                }
                leaf.setRecordId(idx, newDataPageId, newSlotId);
                bpm.unpinPage(currentPageId, true);
                return true;
            }

            BTreeInternalPage internal = new BTreeInternalPage(page, false, internalMaxKeys);
            int childPageId = internal.lookupChild(key);
            bpm.unpinPage(currentPageId, false);
            currentPageId = childPageId;
        }
    }

    /** Returns all (key, recordId) entries in sorted order across entire tree */
    public List<Entry> scanAllEntries() throws IOException {
        List<Entry> results = new ArrayList<>();
        int currentPageId = rootPageId;

        // descend left leaf
        while (true) {
            Page page = bpm.fetchPage(currentPageId);
            int pageType = page.getBuffer().getInt(0);

            if (pageType == BTreeLeafPage.PAGE_TYPE_LEAF) {
                bpm.unpinPage(currentPageId, false);
                break;
            }

            BTreeInternalPage internal = new BTreeInternalPage(page, false, internalMaxKeys);
            int firstChild = internal.getFirstChild();
            bpm.unpinPage(currentPageId, false);
            currentPageId = firstChild;
        }

        while (currentPageId != BTreeLeafPage.NO_NEXT_PAGE) {
            Page page = bpm.fetchPage(currentPageId);
            BTreeLeafPage leaf = new BTreeLeafPage(page, false, leafMaxKeys);
            int count = leaf.getKeyCount();

            for (int i = 0; i < count; i++) {
                results.add(new Entry(
                        leaf.getKey(i),
                        new RecordId(leaf.getDataPageId(i), leaf.getSlotId(i)))
                );
            }
            int nextLeafId = leaf.getNextLeafPageId();
            bpm.unpinPage(currentPageId, false);
            currentPageId = nextLeafId;
        }
        return results;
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
        BTreeLeafPage rightLeaf = new BTreeLeafPage(rightRaw, true, leafMaxKeys);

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

        insertIntoParent(leftPageId, promotedKey, rightPageId, parentPath);
        persistMetaPage();
    }

    private void insertIntoParent(int leftChildId, int promotedKey, int rightChildId, Deque<Integer> parentPath) throws IOException {
        // Base case: split the current root -> create a brand-new root above it
        if (parentPath.isEmpty()) {
            int newRootId = nextPageId++;
            Page newRootRaw = bpm.newPage(newRootId);
            BTreeInternalPage newRoot = new BTreeInternalPage(newRootRaw, true, internalMaxKeys);
            newRoot.setFirstChild(leftChildId);
            newRoot.insert(promotedKey, rightChildId);
            bpm.unpinPage(newRootId, true);

            this.rootPageId = newRootId;
            return;
        }

        // fast path: promoted key fits in the existing parent internal node
        int parentId = parentPath.pop();
        Page parentRaw = bpm.fetchPage(parentId);
        BTreeInternalPage parent = new BTreeInternalPage(parentRaw, false, internalMaxKeys);

        if (parent.insert(promotedKey, rightChildId)) {
            bpm.unpinPage(parentId, true);
            return;
        }

        // Slow path: parent internal node is also full -> split it and recurse upward
        splitInternalAndInsert(parent, promotedKey, rightChildId, parentPath);
    }

    private void splitInternalAndInsert(BTreeInternalPage leftInternal, int newKey, int newRightChildId, Deque<Integer> parentPath) throws IOException {
        int oldCount = leftInternal.getKeyCount();
        int totalKeys = oldCount + 1;

        int[] keys = new int[totalKeys];
        int[] rightChildren = new int[totalKeys];

        // merge existing entries + the new (separatorKey, rightChildId) in sorted order
        int i = 0, j = 0;
        boolean inserted = false;
        while (i < oldCount) {
            if (!inserted && newKey < leftInternal.getKey(i)) {
                keys[j] = newKey;
                rightChildren[j] = newRightChildId;
                inserted = true;
            } else {
                keys[j] = leftInternal.getKey(i);
                rightChildren[j] = leftInternal.getRightChild(i);
                i++;
            }
            j++;
        }
        if (!inserted) {
            keys[j] = newKey;
            rightChildren[j] = newRightChildId;
        }

        // Pick middle key to push up (NOT kept in left or right)
        int mid = totalKeys / 2;
        int promotedKey = keys[mid];

        // Allocate the new right internal node
        int rightPageId = nextPageId++;
        Page rightRaw = bpm.newPage(rightPageId);
        BTreeInternalPage rightInternal = new BTreeInternalPage(rightRaw, true, internalMaxKeys);

        // Refill left node (firstChild stays unchanged)
        leftInternal.setKeyCount(0);
        for (int k = 0; k < mid; k++) {
            leftInternal.insert(keys[k], rightChildren[k]);
        }

        // Fill righ node (promotedKeys right child becomes rightInternals firstChild)
        rightInternal.setFirstChild(rightChildren[mid]);
        for (int k = mid + 1; k < totalKeys; k++) {
            rightInternal.insert(keys[k], rightChildren[k]);
        }

        int leftPageId = leftInternal.getPageId();
        bpm.unpinPage(leftPageId, true);
        bpm.unpinPage(rightPageId, true);

        // Push the promoted key up another level (cascading splits work to any height)
        insertIntoParent(leftPageId, promotedKey, rightPageId, parentPath);
    }

    private void persistMetaPage() throws IOException {
        if (!useMetaPage) return;

        Page rawMetaPage = bpm.fetchPage(MetaPage.META_PAGE_ID);
        MetaPage metaPage = new MetaPage(rawMetaPage, false);
        metaPage.setRootPageId(rootPageId);
        metaPage.setNextPageId(nextPageId);
        bpm.unpinPage(MetaPage.META_PAGE_ID, true);
    }
}
