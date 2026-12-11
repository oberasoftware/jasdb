package com.oberasoftware.jasdb.core.storage;

import com.oberasoftware.jasdb.api.storage.DataBlockFactory;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class BlockDataInputStreamTest {
    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void releasesInternallyLoadedBlocksWhenAdvancingAndClosing() throws Exception {
        DataBlockFactory factory = mock(DataBlockFactory.class);
        File file = temporaryFolder.newFile();
        try(RandomAccessFile randomAccess = new RandomAccessFile(file, "rw");
            FileChannel channel = randomAccess.getChannel()) {
            randomAccess.setLength(256);
            DataBlockImpl first = new DataBlockImpl(0, factory,
                    channel.map(FileChannel.MapMode.READ_WRITE, 0, 128));
            DataBlockImpl second = new DataBlockImpl(128, factory,
                    channel.map(FileChannel.MapMode.READ_WRITE, 128, 128));
            first.getHeader().setNext(128);
            when(factory.getBlockSize()).thenReturn(128);
            when(factory.loadBlock(128)).thenReturn(second);

            BlockDataInputStream stream = new BlockDataInputStream(first, 127, 2, factory);
            assertEquals(2, stream.read(new byte[2]));
            stream.close();

            verify(factory).releaseBlock(128);
            verify(factory, never()).releaseBlock(0);
        }
    }
}
