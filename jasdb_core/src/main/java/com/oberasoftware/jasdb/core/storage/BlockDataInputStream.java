package com.oberasoftware.jasdb.core.storage;

import com.oberasoftware.jasdb.api.storage.DataBlockHeader;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.storage.DataBlockFactory;
import com.oberasoftware.jasdb.api.storage.ClonableDataStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * @author Renze de Vries
 */
public class BlockDataInputStream extends ClonableDataStream {
    private static final Logger LOG = LoggerFactory.getLogger(BlockDataInputStream.class);

    private final int blockSize;
    private int blockMark;
    private long dataMark = 0;
    private final long dataLength;
    private DataBlockImpl currentBlock;
    private final DataBlockFactory dataBlockFactory;
    private boolean ownsCurrentBlock;
    private boolean closed;

    private final DataBlockImpl startBlock;
    private final int initialOffset;

    public BlockDataInputStream(DataBlockImpl startBlock, final int offset, final long dataLength, DataBlockFactory dataBlockFactory) {
        this(startBlock, offset, dataLength, dataBlockFactory, false);
    }

    BlockDataInputStream(DataBlockImpl startBlock, final int offset, final long dataLength,
                         DataBlockFactory dataBlockFactory, boolean ownsStartBlock) {
        this.dataBlockFactory = dataBlockFactory;
        this.dataLength = dataLength;
        this.blockMark = offset;
        this.currentBlock = startBlock;
        this.blockSize = dataBlockFactory.getBlockSize();
        this.startBlock = startBlock;
        this.initialOffset = offset;
        this.ownsCurrentBlock = ownsStartBlock;
    }

    @Override
    public BlockDataInputStream clone() throws CloneNotSupportedException {
        try {
            DataBlockImpl clonedStart = (DataBlockImpl) dataBlockFactory.loadBlock(startBlock.getPosition());
            return new BlockDataInputStream(clonedStart, initialOffset, dataLength, dataBlockFactory, true);
        } catch(JasDBStorageException e) {
            CloneNotSupportedException failure = new CloneNotSupportedException("Unable to retain start block for cloned stream");
            failure.initCause(e);
            throw failure;
        }
    }

    @Override
    public int read() throws IOException {
        byte[] buffer = new byte[1];
        if(read(buffer, 0, 1) == 1) {
            return ((Byte)buffer[0]).intValue() & 0xff;
        }
        return -1;
    }

    @Override
    public int read(byte[] b) throws IOException {
        return read(b, 0, b.length);
    }

    @Override
    public int read(byte[] b, int bufferOffset, int readLength) throws IOException {
        if(closed) {
            throw new IOException("Stream is closed");
        }
        if(b == null) {
            throw new NullPointerException("Target buffer cannot be null");
        }
        if(bufferOffset < 0 || readLength < 0 || readLength > b.length - bufferOffset) {
            throw new IndexOutOfBoundsException("Invalid buffer offset or read length");
        }
        if(readLength == 0) {
            return 0;
        }
        try {
            LOG.debug("Reading into byte array of length: {}", readLength);
            if(dataMark < dataLength) {
                long remainingData = dataLength - dataMark;
                int len = remainingData > readLength ? readLength : (int)remainingData;
                int readAmount = 0;

                while(dataMark < dataLength && readAmount < readLength) {
                    DataBlockImpl lockedBlock = currentBlock;
                    boolean advanceBlock = false;
                    long nextBlockPosition = -1;
                    try {
                        LOG.debug("Reading from block: {} marker: {}", lockedBlock, blockMark);
                        LOG.debug("Data mark: {} data length: {}", dataMark, dataLength);
                        lockedBlock.getLockManager().readLock();
                        int blockRemaining = blockSize - blockMark;
                        ByteBuffer buffer = lockedBlock.getBuffer().duplicate();

                        buffer.position(blockMark);

                        if(len > blockRemaining) {
                            LOG.debug("Block end read: {} bytes into buffer offset: {}", blockRemaining, bufferOffset);

                            buffer.get(b, bufferOffset, blockRemaining);
                            blockMark = DataBlockHeader.HEADER_SIZE;
                            nextBlockPosition = lockedBlock.getHeader().getNext();
                            advanceBlock = true;
                            bufferOffset += blockRemaining;
                            dataMark += blockRemaining;
                            readAmount += blockRemaining;
                            len = len - blockRemaining;
                        } else {
                            LOG.debug("Normal read: {} bytes into buffer offset: {}", len, bufferOffset);

                            buffer.get(b, bufferOffset, len);
                            bufferOffset = 0;
                            blockMark += len;
                            dataMark += len;
                            readAmount += len;
                        }
                    } finally {
                        lockedBlock.getLockManager().readUnlock();
                    }
                    if(advanceBlock) {
                        DataBlockImpl nextBlock = (DataBlockImpl) dataBlockFactory.loadBlock(nextBlockPosition);
                        if(ownsCurrentBlock) {
                            dataBlockFactory.releaseBlock(lockedBlock.getPosition());
                        }
                        currentBlock = nextBlock;
                        ownsCurrentBlock = true;
                    }
                }

                return readAmount;
            } else {
                return -1;
            }
        } catch(JasDBStorageException e) {
            throw new IOException("", e);
        }
    }

    @Override
    public void close() throws IOException {
        if(!closed) {
            closed = true;
            if(ownsCurrentBlock) {
                try {
                    dataBlockFactory.releaseBlock(currentBlock.getPosition());
                } catch(JasDBStorageException e) {
                    throw new IOException("Unable to release data block", e);
                } finally {
                    ownsCurrentBlock = false;
                }
            }
        }
    }


    @Override
    public synchronized void reset() throws IOException {

    }
}
