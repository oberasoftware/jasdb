package com.oberasoftware.jasdb.core.storage;

import com.oberasoftware.jasdb.api.storage.DataBlock;
import com.oberasoftware.jasdb.api.caching.CacheEntry;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * @author Renze de Vries
 */
public class BlockEntry<T extends DataBlock> implements CacheEntry<T> {
    private final AtomicInteger openBlockCount = new AtomicInteger();
    private T dataBlock;

    public BlockEntry(T dataBlock) {
        this.dataBlock = dataBlock;
    }

    public long getPosition() {
        return dataBlock.getPosition();
    }

    public void incrementBlockCount() {
        this.openBlockCount.incrementAndGet();
    }

    public void decrementBlockCount() {
        this.openBlockCount.updateAndGet(current -> Math.max(0, current - 1));
    }

    @Override
    public boolean isInUse() {
        return openBlockCount.get() != 0;
    }

    @Override
    public long memorySize() {
        return dataBlock.size();
    }

    @Override
    public T getValue() {
        return dataBlock;
    }

    @Override
    public void release() throws JasDBStorageException {
        dataBlock.close();
    }

    @Override
    public String toString() {
        return "BlockEntry{" +
                "openBlockCount=" + openBlockCount.get() +
                ", dataBlock=" + dataBlock +
                '}';
    }
}
