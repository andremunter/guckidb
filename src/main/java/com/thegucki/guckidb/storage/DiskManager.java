package com.thegucki.guckidb.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public class DiskManager implements AutoCloseable {
    private final FileChannel channel;

    public DiskManager(Path dbFilePath) throws IOException {
        this.channel = FileChannel.open(
                dbFilePath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );
    }

    public void writePage(Page page) throws IOException {
        long offset = (long) page.getPageId() * Page.PAGE_SIZE;
        ByteBuffer buffer = page.getBuffer();
        buffer.clear(); // resets position to 0 and limit to 4096 so all 4KB are written

        while (buffer.hasRemaining()) {
            channel.write(buffer, offset + buffer.position());
        }
        channel.force(true); // Flushes changes to disk
    }

    public Page readPage(int pageId) throws IOException {
        long offset = (long) pageId * Page.PAGE_SIZE;
        Page page = new Page(pageId);
        ByteBuffer buffer = page.getBuffer();
        buffer.clear();

        int bytesRead = 0;
        while (bytesRead < Page.PAGE_SIZE) {
            int read = channel.read(buffer, offset + bytesRead);
            if (read == -1) {
                break; // reached end of file
            }
            bytesRead += read;
        }
        buffer.rewind();
        return page;
    }

    public int getPageCount() throws IOException { return (int) (channel.size() / Page.PAGE_SIZE); }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
