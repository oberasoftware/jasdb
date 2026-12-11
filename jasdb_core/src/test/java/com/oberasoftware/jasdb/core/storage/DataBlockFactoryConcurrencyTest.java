package com.oberasoftware.jasdb.core.storage;

import com.oberasoftware.jasdb.api.storage.DataBlock;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;

public class DataBlockFactoryConcurrencyTest {
    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void concurrentCacheMissReturnsOneCanonicalBlockAndBalancedReferences() throws Exception {
        File file = temporaryFolder.newFile();
        try(RandomAccessFile randomAccess = new RandomAccessFile(file, "rw");
            FileChannel channel = randomAccess.getChannel()) {
            DataBlockFactoryImpl factory = new DataBlockFactoryImpl(file, channel, 8192);
            factory.open();
            int threads = 16;
            ExecutorService executor = Executors.newFixedThreadPool(threads);
            CountDownLatch start = new CountDownLatch(1);
            Set<DataBlock> identities = ConcurrentHashMap.newKeySet();
            List<Future<?>> futures = new ArrayList<>();
            for(int i = 0; i < threads; i++) {
                futures.add(executor.submit(() -> {
                    start.await();
                    DataBlock block = factory.loadBlock(0);
                    identities.add(block);
                    factory.releaseBlock(0);
                    return null;
                }));
            }
            start.countDown();
            for(Future<?> future : futures) {
                future.get(5, TimeUnit.SECONDS);
            }
            executor.shutdownNow();

            assertEquals(1, identities.size());
            assertEquals(1, factory.getCachedBlocks());
            factory.close();
        }
    }
}
