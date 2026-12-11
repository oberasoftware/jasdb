/*
 * The JASDB software and code is Copyright protected 2012 and owned by Renze de Vries
 * 
 * All the code and design principals in the codebase are also Copyright 2012 
 * protected and owned Renze de Vries. Any unauthorized usage of the code or the 
 * design and principals as in this code is prohibited.
 */
package com.oberasoftware.jasdb.core.index.btreeplus;

import com.oberasoftware.jasdb.api.index.*;
import com.oberasoftware.jasdb.core.concurrency.ResourceLockManager;
import com.oberasoftware.jasdb.core.index.*;
import com.oberasoftware.jasdb.core.statistics.StatRecord;
import com.oberasoftware.jasdb.core.statistics.StatisticsMonitor;
import com.oberasoftware.jasdb.api.engine.Configuration;
import com.oberasoftware.jasdb.api.session.IndexableItem;
import com.oberasoftware.jasdb.api.caching.MemoryAware;
import com.oberasoftware.jasdb.api.exceptions.ConfigurationException;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.storage.DataBlock;
import com.oberasoftware.jasdb.api.storage.DataBlockFactory;
import com.oberasoftware.jasdb.core.storage.DataBlockFactoryImpl;
import com.oberasoftware.jasdb.core.index.btreeplus.locking.LockIntentType;
import com.oberasoftware.jasdb.core.index.btreeplus.locking.LockManager;
import com.oberasoftware.jasdb.core.index.btreeplus.persistence.BlockTypes;
import com.oberasoftware.jasdb.core.index.btreeplus.persistence.BtreePlusBlockPersister;
import com.oberasoftware.jasdb.core.index.btreeplus.search.EqualsSearchOperation;
import com.oberasoftware.jasdb.core.index.btreeplus.search.NotEqualsSearchOperation;
import com.oberasoftware.jasdb.core.index.btreeplus.search.RangeSearchOperation;
import com.oberasoftware.jasdb.core.index.btreeplus.search.SearchOperation;
import com.oberasoftware.jasdb.api.index.keys.Key;
import com.oberasoftware.jasdb.api.index.keys.KeyInfo;
import com.oberasoftware.jasdb.api.index.query.IndexSearchResultIteratorCollection;
import com.oberasoftware.jasdb.api.index.query.SearchLimit;
import com.oberasoftware.jasdb.core.index.query.EqualsCondition;
import com.oberasoftware.jasdb.core.index.query.NotEqualsCondition;
import com.oberasoftware.jasdb.core.index.query.RangeCondition;
import com.oberasoftware.jasdb.api.index.query.SearchCondition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.Iterator;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/**
 * @author Renze de Vries
 */
public class BTreeIndex implements Index {
    private static final Logger LOG = LoggerFactory.getLogger(BTreeIndex.class);

    private static final String PAGE_SIZE_CONF = "pageSize";

    private static final int DATA_BLOCK_SIZE = 8192;
    private static final int DEFAULT_PAGE_SIZE = 512;
    private static final String REBUILD_SUFFIX = ".rebuild";
    private static final String BACKUP_SUFFIX = ".backup";

    private FileLock fileLock;

    private KeyInfo keyInfo;
    private final File indexLocation;
    private int pageSize = DEFAULT_PAGE_SIZE;

    private FileChannel channel;
    private RandomAccessFile randomAccess;
    private boolean closed = false;

    private BlockPersister persister;
    private DataBlockFactory dataBlockFactory;

    private RootBlock rootBlock;
    private LockManager lockManager;

    private SearchOperation equalsSearchOperation;
    private SearchOperation rangeSearchOperation;
    private SearchOperation notEqualsSearchOperation;

    private IndexState state;
    private IndexScanReport scanReport;

    private Lock fullLock = new ReentrantLock();
    private AtomicLong recordCount = new AtomicLong(0);
    private ResourceLockManager resourceLockManager = new ResourceLockManager();

    public BTreeIndex(File indexLocation, KeyInfo keyInfo) {
        LOG.debug("Opening index at location: {}", indexLocation);
        this.indexLocation = indexLocation;
        this.keyInfo = keyInfo;
        this.state = IndexState.NOT_INITIALIZED;
    }

    @Override
    public void configure(Configuration configuration) throws ConfigurationException {
        pageSize = configuration.getAttribute(PAGE_SIZE_CONF, DEFAULT_PAGE_SIZE);
    }

    @Override
    public boolean hasUniqueConstraint() {
        return true;
    }

    RootBlock getRootBlock() throws JasDBStorageException {
        openIndex();
        return rootBlock;
    }

    protected BlockPersister getPersister() throws JasDBStorageException {
        openIndex();
        return persister;
    }

    protected LockManager getLockManager() throws JasDBStorageException {
        openIndex();
        return lockManager;
    }

    @Override
    public KeyInfo getKeyInfo() {
        return keyInfo;
    }

    @Override
    public String getName() {
        return keyInfo.getKeyName();
    }

    @Override
    public long count() {
        return recordCount.get();
    }

    @Override
    public int getPageSize() {
        return pageSize;
    }

    @Override
    public int getIndexType() {
        return BtreeIndexHeader.BTREE_INDEX_TYPE_ID;
    }

    @Override
    public int match(Set<String> fields) {
        return keyInfo.match(fields);
    }

    private void initializeIndex() throws JasDBStorageException {
        boolean restoredBackup = false;
        while(this.rootBlock == null) {
            try {
                recoverGenerationFiles();
                initializeCurrentGeneration();
                discardValidatedBackup();
                return;
            } catch(IOException | JasDBStorageException e) {
                state = IndexState.INVALID;
                cleanupFailedInitialization(e);
                if(!restoredBackup) {
                    try {
                        if(restoreBackupGeneration()) {
                            resetRuntimeState();
                            restoredBackup = true;
                            continue;
                        }
                    } catch(IOException recoveryFailure) {
                        e.addSuppressed(recoveryFailure);
                    }
                }
                throw new JasDBStorageException("Unable to open index", e);
            }
        }
    }

    private void initializeCurrentGeneration() throws IOException, JasDBStorageException {
        this.randomAccess = new RandomAccessFile(indexLocation, "rw");
        this.channel = randomAccess.getChannel();
        this.fileLock = this.channel.lock();

        this.dataBlockFactory = new DataBlockFactoryImpl(indexLocation, channel, DATA_BLOCK_SIZE);
        this.dataBlockFactory.open();

        DataBlock headerBlock = dataBlockFactory.getHeaderBlock();
        IndexHeader indexHeader;
        boolean createNew;
        if(headerBlock.getHeader().marker() == 0) {
            indexHeader = BtreeIndexHeader.createHeader(headerBlock, pageSize, 0, keyInfo);
            createNew = true;
        } else {
            createNew = false;
            indexHeader = BtreeIndexHeader.loadAndValidateHeader(headerBlock, keyInfo);
            recordCount.set(indexHeader.count());
        }

        this.persister = new BtreePlusBlockPersister(dataBlockFactory, indexHeader.getPageSize(), keyInfo,
                indexLocation.getAbsoluteFile().toPath().normalize().toString());
        this.lockManager = persister.getLockManager();

        if(createNew) {
            this.rootBlock = (RootBlock) persister.createBlock(BlockTypes.ROOTBLOCK, -1);
            this.rootBlock.setModified(true);
        } else {
            this.rootBlock = (RootBlock) persister.loadBlock(indexHeader.getHeaderSize());
        }
        rangeSearchOperation = new RangeSearchOperation(lockManager, persister, rootBlock, keyInfo);
        equalsSearchOperation = new EqualsSearchOperation(lockManager, rootBlock, keyInfo);
        notEqualsSearchOperation = new NotEqualsSearchOperation(lockManager, keyInfo, rootBlock, persister);

        state = IndexState.OK;
    }

    private void discardValidatedBackup() {
        File backupLocation = new File(indexLocation.toString() + BACKUP_SUFFIX);
        if(backupLocation.exists()) {
            try {
                Files.deleteIfExists(backupLocation.toPath());
            } catch(IOException e) {
                LOG.warn("Unable to remove validated prior index generation: {}", backupLocation, e);
            }
        }
    }

    private boolean restoreBackupGeneration() throws IOException {
        File backupLocation = new File(indexLocation.toString() + BACKUP_SUFFIX);
        if(!backupLocation.exists()) {
            return false;
        }
        Files.deleteIfExists(indexLocation.toPath());
        moveAtomically(backupLocation, indexLocation);
        return true;
    }

    private void cleanupFailedInitialization(Exception originalFailure) {
        try {
            if(fileLock != null && fileLock.isValid()) {
                fileLock.release();
            }
            if(channel != null) {
                channel.close();
            }
            if(randomAccess != null) {
                randomAccess.close();
            }
        } catch(IOException cleanupFailure) {
            originalFailure.addSuppressed(cleanupFailure);
        } finally {
            fileLock = null;
            channel = null;
            randomAccess = null;
            dataBlockFactory = null;
        }
    }

    @Override
    public IndexSearchResultIteratorCollection searchIndex(SearchCondition searchCondition, SearchLimit searchLimit) throws JasDBStorageException {
        openIndex();

        SearchOperation searchOperation;
        SearchCondition condition = searchCondition;
        if(searchCondition instanceof RangeCondition) {
            searchOperation = rangeSearchOperation;
        } else if(searchCondition instanceof NotEqualsCondition) {
            searchOperation = notEqualsSearchOperation;
        } else if(searchCondition instanceof EqualsCondition){
            condition = handleEqualsToRange((EqualsCondition) searchCondition);
            if(condition == searchCondition) {
                searchOperation = equalsSearchOperation;
            } else {
                searchOperation = rangeSearchOperation;
            }
        } else {
            throw new JasDBStorageException("Search Condition is not supported by Btree");
        }

        StatRecord searchRecord = StatisticsMonitor.createRecord("btree:search");
        resourceLockManager.sharedLock();
        try {
            return searchOperation.search(condition, searchLimit);
        } finally {
            resourceLockManager.sharedUnlock();
            searchRecord.stop();
        }
    }

    private SearchCondition handleEqualsToRange(EqualsCondition equalsCondition) {
        int nrOfKeys = keyInfo.getKeyFields().size();
        if(nrOfKeys > 1) {
            //composite keys always use range search
            return new RangeCondition(equalsCondition.getKey(), true, equalsCondition.getKey(), true);
        } else {
            return equalsCondition;
        }
    }

    @Override
    public IndexIterator getIndexIterator() throws JasDBStorageException {
        openIndex();
        return new FullIndexIterator(rootBlock, lockManager, persister);
    }

    @Override
    public void insertIntoIndex(Key key) throws JasDBStorageException {
        openIndex();

        StatRecord btreeInsertRecord = StatisticsMonitor.createRecord("btree:insert");
        resourceLockManager.sharedLock();
        lockManager.startLockChain();
        lockManager.acquireLock(LockIntentType.LEAVELOCK_OPTIMISTIC, rootBlock);
        try {
            LeaveBlock leaveBlock = rootBlock.findLeaveBlock(LockIntentType.LEAVELOCK_OPTIMISTIC, key);
            if(leaveBlock.size() == persister.getMaxKeys()) {
                lockManager.releaseLockChain();
                lockManager.startLockChain();
                lockManager.acquireLock(LockIntentType.WRITE_EXCLUSIVE, rootBlock);

                leaveBlock = rootBlock.findLeaveBlock(LockIntentType.WRITE_EXCLUSIVE, key);
                doLeaveBlockInsert(leaveBlock, key);
            } else {
                //no overflow, we can just write into the leave
                doLeaveBlockInsert(leaveBlock, key);
            }
        } finally {
            lockManager.releaseLockChain();
            resourceLockManager.sharedUnlock();
            btreeInsertRecord.stop();
        }
    }

    private void doLeaveBlockInsert(LeaveBlock leaveBlock, Key key) throws JasDBStorageException {
        StatRecord leaveBlockInsert = StatisticsMonitor.createRecord("btree:insert:doBlockInsert");
        try {
            if(!leaveBlock.contains(key)) {
                recordCount.incrementAndGet();
                leaveBlock.insertKey(key);
            } else {
                throw new JasDBStorageException("Key: " + key + " already exists in index");
            }
        } finally {
            leaveBlockInsert.stop();
        }
    }

    @Override
    public void removeFromIndex(Key key) throws JasDBStorageException {
        openIndex();

        resourceLockManager.sharedLock();
        lockManager.startLockChain();
        lockManager.acquireLock(LockIntentType.LEAVELOCK_OPTIMISTIC, rootBlock);
        try {
            LeaveBlock leaveBlock = rootBlock.findLeaveBlock(LockIntentType.LEAVELOCK_OPTIMISTIC, key);
            if(leaveBlock.size() == persister.getMinKeys()) {
                lockManager.releaseLockChain();
                lockManager.startLockChain();
                lockManager.acquireLock(LockIntentType.WRITE_EXCLUSIVE, rootBlock);
                leaveBlock = rootBlock.findLeaveBlock(LockIntentType.WRITE_EXCLUSIVE, key);

                doLeaveBlockRemove(leaveBlock, key);
            } else {
                doLeaveBlockRemove(leaveBlock, key);
            }
        } finally {
            lockManager.releaseLockChain();
            resourceLockManager.sharedUnlock();
        }
    }

    private void doLeaveBlockRemove(LeaveBlock leaveBlock, Key key) throws JasDBStorageException {
        if(leaveBlock.contains(key)) {
            recordCount.decrementAndGet();
            leaveBlock.removeKey(key);
        } else {
            throw new JasDBStorageException("Key: " + key + " cannot be removed, does not exist in index");
        }
    }

    @Override
    public void updateKey(Key oldKey, Key newKey) throws JasDBStorageException {
        openIndex();

        StatRecord updateIndex = StatisticsMonitor.createRecord("btree:update");
        resourceLockManager.sharedLock();
        lockManager.startLockChain();
        lockManager.acquireLock(LockIntentType.UPDATE, rootBlock);
        try {
            LeaveBlock leaveBlock = rootBlock.findLeaveBlock(LockIntentType.UPDATE, oldKey);
            doLeaveBlockUpdate(leaveBlock, oldKey, newKey);
        } finally {
            lockManager.releaseLockChain();
            resourceLockManager.sharedUnlock();
            updateIndex.stop();
        }
    }

    private void doLeaveBlockUpdate(LeaveBlock leaveBlock, Key oldKey, Key newKey) throws JasDBStorageException {
        if(leaveBlock.contains(oldKey)) {
            leaveBlock.updateKey(newKey);
        } else {
            throw new JasDBStorageException("Unable to update key: " + oldKey + " cannot be found in the index");
        }
    }

    @Override
    public void openIndex() throws JasDBStorageException {
        if(closed) {
            throw new JasDBStorageException("Index is closed");
        } else if(rootBlock == null) {
            fullLock.lock();
            try {
                initializeIndex();
            } finally {
                fullLock.unlock();
            }
        }
    }

    @Override
    public void close() throws JasDBStorageException {
        openIndex();

        fullLock.lock();
        resourceLockManager.exclusiveLock();
        try {
            if(channel != null) {
                closeIndexResources();
            }
        } finally {
            resourceLockManager.exclusiveUnlock(true);
            fullLock.unlock();
        }
    }

    @Override
    public void removeIndex() throws JasDBStorageException {
        fullLock.lock();
        resourceLockManager.exclusiveLock();
        try {
            if(channel != null) {
                closeIndexResources();
            }
            if(!indexLocation.delete()) {
                indexLocation.deleteOnExit();
            }
        } finally {
            resourceLockManager.exclusiveUnlock(true);
            fullLock.unlock();
        }
    }

    private void closeIndexResources() throws JasDBStorageException {
        try {
            if(channel != null) {
                BtreeIndexHeader.createHeader(dataBlockFactory.getHeaderBlock(), pageSize, recordCount.get(), keyInfo);

                persister.close();
                dataBlockFactory.close();

                this.fileLock.release();
                this.channel.close();
                this.randomAccess.close();
                state = IndexState.CLOSED;
                closed = true;
            }
        } catch(IOException e) {
            throw new JasDBStorageException("Unable to cleanly close index", e);
        }
    }

    @Override
    public void flushIndex() throws JasDBStorageException {
        openIndex();
        try {
            BtreeIndexHeader.createHeader(dataBlockFactory.getHeaderBlock(), pageSize, recordCount.get(), keyInfo);
            persister.flush();
            dataBlockFactory.flush();
        } catch(IOException e) {
            throw new JasDBStorageException("Unable to flush index header", e);
        }
    }

    @Override
    public IndexScanReport scan(ScanIntent intent, Iterator<IndexableItem> indexableItems) throws JasDBStorageException {
        try {
            openIndex();
            fullLock.lock();
            try {
                if(intent == ScanIntent.RESCAN || intent == ScanIntent.DETECT_INCOMPLETE || scanReport == null) {
                    scanReport = IndexScanner.doIndexScan(this, keyInfo, indexableItems, intent != ScanIntent.DETECT_INCOMPLETE);
                }
                return scanReport;
            } finally {
                fullLock.unlock();
            }
        } catch(JasDBStorageException e) {
            scanReport = new IndexScanReportImpl(IndexState.INVALID, System.currentTimeMillis(), 0);
            return scanReport;
        }
    }

    @Override
    public void rebuildIndex(Iterator<IndexableItem> indexableItems) throws JasDBStorageException {
        fullLock.lock();
        resourceLockManager.exclusiveLock();
        try {
            state = IndexState.REBUILDING;
            rebuildGeneration(indexableItems);
            state = IndexState.OK;
        } finally {
            resourceLockManager.exclusiveUnlock();
            fullLock.unlock();
        }
    }

    private void rebuildGeneration(Iterator<IndexableItem> indexableItems) throws JasDBStorageException {
        File rebuildLocation = new File(indexLocation.toString() + REBUILD_SUFFIX);
        File backupLocation = new File(indexLocation.toString() + BACKUP_SUFFIX);
        BTreeIndex rebuiltIndex = new BTreeIndex(rebuildLocation, keyInfo);
        rebuiltIndex.pageSize = pageSize;
        try {
            Files.deleteIfExists(rebuildLocation.toPath());
            IndexRebuildUtil.bulkInsertIndex(rebuiltIndex, keyInfo, indexableItems);
            rebuiltIndex.flushIndex();
            rebuiltIndex.close();

            closeIndexResources();
            Files.deleteIfExists(backupLocation.toPath());
            boolean previousGenerationExists = indexLocation.exists();
            if(previousGenerationExists) {
                moveAtomically(indexLocation, backupLocation);
            }
            try {
                moveAtomically(rebuildLocation, indexLocation);
            } catch(IOException publishFailure) {
                Files.deleteIfExists(indexLocation.toPath());
                if(previousGenerationExists) {
                    moveAtomically(backupLocation, indexLocation);
                }
                throw publishFailure;
            }
            resetRuntimeState();
            initializeIndex();
            Files.deleteIfExists(backupLocation.toPath());
        } catch(IOException e) {
            restorePreviousGeneration(backupLocation);
            throw new JasDBStorageException("Unable to publish rebuilt index generation", e);
        } catch(JasDBStorageException e) {
            try {
                if(!rebuiltIndex.closed) {
                    rebuiltIndex.close();
                }
            } catch(JasDBStorageException ignored) {
                // Preserve the original rebuild failure.
            }
            try {
                Files.deleteIfExists(rebuildLocation.toPath());
            } catch(IOException cleanupFailure) {
                e.addSuppressed(cleanupFailure);
            }
            if(backupLocation.exists()) {
                try {
                    if(channel != null) {
                        closeIndexResources();
                    }
                    Files.deleteIfExists(indexLocation.toPath());
                    moveAtomically(backupLocation, indexLocation);
                    resetRuntimeState();
                    initializeIndex();
                } catch(IOException | JasDBStorageException recoveryFailure) {
                    state = IndexState.INVALID;
                    e.addSuppressed(recoveryFailure);
                }
            } else {
                state = IndexState.OK;
            }
            throw e;
        }
    }

    private void recoverGenerationFiles() throws IOException {
        File rebuildLocation = new File(indexLocation.toString() + REBUILD_SUFFIX);
        File backupLocation = new File(indexLocation.toString() + BACKUP_SUFFIX);
        if(backupLocation.exists() && !indexLocation.exists()) {
            moveAtomically(backupLocation, indexLocation);
        }
        Files.deleteIfExists(rebuildLocation.toPath());
    }

    private void restorePreviousGeneration(File backupLocation) throws JasDBStorageException {
        try {
            if(backupLocation.exists() && !indexLocation.exists()) {
                moveAtomically(backupLocation, indexLocation);
            }
            if(rootBlock == null || closed) {
                resetRuntimeState();
                initializeIndex();
            }
            state = IndexState.OK;
        } catch(IOException recoveryFailure) {
            state = IndexState.INVALID;
            throw new JasDBStorageException("Unable to restore previous index generation", recoveryFailure);
        }
    }

    private void resetRuntimeState() {
        rootBlock = null;
        persister = null;
        dataBlockFactory = null;
        channel = null;
        randomAccess = null;
        fileLock = null;
        closed = false;
        recordCount.set(0);
    }

    private void moveAtomically(File source, File target) throws IOException {
        try {
            Files.move(source.toPath(), target.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch(AtomicMoveNotSupportedException e) {
            Files.move(source.toPath(), target.toPath(), StandardCopyOption.REPLACE_EXISTING);
        }
    }

    @Override
    public MemoryAware getMemoryManager() throws JasDBStorageException {
        openIndex();
        return persister;
    }

    @Override
    public IndexState getState() {
        return state;
    }

    @Override
    public String toString() {
        return "BTreeIndex{" +
                "indexLocation=" + indexLocation +
                ", keyInfo=" + keyInfo +
                ", closed=" + closed +
                ", state=" + state +
                '}';
    }
}
