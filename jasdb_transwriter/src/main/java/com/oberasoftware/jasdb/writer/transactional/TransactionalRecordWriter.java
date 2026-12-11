/*
 * The JASDB software and code is Copyright protected 2011 and owned by Renze de Vries
 * 
 * All the code and design principals in the codebase are also Copyright 2011 
 * protected and owned Renze de Vries. Any unauthorized usage of the code or the 
 * design and principals as in this code is prohibited.
 */
package com.oberasoftware.jasdb.writer.transactional;

import com.oberasoftware.jasdb.api.exceptions.DatastoreException;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.exceptions.RuntimeJasDBException;
import com.oberasoftware.jasdb.api.storage.RecordIterator;
import com.oberasoftware.jasdb.api.storage.RecordResult;
import com.oberasoftware.jasdb.api.session.IndexableItem;
import com.oberasoftware.jasdb.api.storage.RecordWriter;
import com.oberasoftware.jasdb.api.storage.ClonableDataStream;
import com.oberasoftware.jasdb.core.index.query.SimpleIndexField;
import com.oberasoftware.jasdb.core.utils.FileUtils;
import com.oberasoftware.jasdb.api.index.Index;
import com.oberasoftware.jasdb.api.index.IndexIterator;
import com.oberasoftware.jasdb.api.index.IndexState;
import com.oberasoftware.jasdb.core.index.btreeplus.BTreeIndex;
import com.oberasoftware.jasdb.api.index.keys.Key;
import com.oberasoftware.jasdb.core.index.keys.LongKey;
import com.oberasoftware.jasdb.core.index.keys.UUIDKey;
import com.oberasoftware.jasdb.api.index.keys.KeyInfo;
import com.oberasoftware.jasdb.core.index.keys.keyinfo.KeyInfoImpl;
import com.oberasoftware.jasdb.core.index.keys.types.LongKeyType;
import com.oberasoftware.jasdb.core.index.keys.types.UUIDKeyType;
import com.oberasoftware.jasdb.api.index.query.IndexSearchResultIterator;
import com.oberasoftware.jasdb.core.index.query.EqualsCondition;
import com.oberasoftware.jasdb.core.utils.RecordStreamUtil;
import com.oberasoftware.jasdb.api.exceptions.RecordNotFoundException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

public class TransactionalRecordWriter implements RecordWriter<UUIDKey> {
    private static final Logger LOG = LoggerFactory.getLogger(TransactionalRecordWriter.class);
    private static final int CHECKPOINT_INTERVAL = 1024;


    private File indexLocation;
    private KeyInfo keyInfo;
    private Index index;

    private Writer writer;
    private final MutationLog mutationLog;
    private final boolean synchronousWrites;
    private final Lock mutationLock = new ReentrantLock();
    private final AtomicLong revisionSequence = new AtomicLong();
    private int successfulMutationsSinceCheckpoint;
    private volatile boolean failed;

    public TransactionalRecordWriter(File recordLocation) {
        this(recordLocation, Boolean.getBoolean("jasdb.syncWrites"));
    }

    /**
     * Buffered writes become durable on flush/close. Synchronous writes force the WAL for each mutation.
     * Existing WAL entries are always recovered, regardless of the selected write mode.
     */
    public TransactionalRecordWriter(File recordLocation, boolean synchronousWrites) {
        this.synchronousWrites = synchronousWrites;
        this.indexLocation = new File(FileUtils.removeExtension(recordLocation.toString()) + ".idx");
        this.writer = new FSWriter(recordLocation);
        this.mutationLog = new MutationLog(new File(recordLocation.toString() + ".wal"));
    }

	@Override
	public void openWriter() throws JasDBStorageException {
        this.keyInfo = new KeyInfoImpl(new SimpleIndexField("__ID", new UUIDKeyType()), new SimpleIndexField("RECORD_POINTER", new LongKeyType()));
        this.index = new BTreeIndex(indexLocation, keyInfo);

        try {
            this.writer.openWriter();
            this.index.openIndex();
            this.mutationLog.open();
            recoverMutations();
        } catch(JasDBStorageException e) {
            closeAfterOpenFailure();
            throw e;
        }
	}

	@Override
	public void closeWriter() throws JasDBStorageException {
        mutationLock.lock();
        try {
            JasDBStorageException closeFailure = null;
            if(writer.isOpen()) {
                try {
                    checkpointAppliedState();
                } catch(JasDBStorageException e) {
                    closeFailure = e;
                }
            }
            try {
                if(index != null && (index.getState() == IndexState.OK || index.getState() == IndexState.REBUILDING)) {
                    index.close();
                }
            } catch(JasDBStorageException e) {
                closeFailure = addCloseFailure(closeFailure, e);
            }
            try {
                if(writer.isOpen()) {
                    writer.closeWriter();
                }
            } catch(JasDBStorageException e) {
                closeFailure = addCloseFailure(closeFailure, e);
            }
            try {
                mutationLog.close();
            } catch(JasDBStorageException e) {
                closeFailure = addCloseFailure(closeFailure, e);
            }
            if(closeFailure != null) {
                throw closeFailure;
            }
        } finally {
            mutationLock.unlock();
        }
	}

    private JasDBStorageException addCloseFailure(JasDBStorageException current, JasDBStorageException additional) {
        if(current == null) {
            return additional;
        }
        current.addSuppressed(additional);
        return current;
    }

    @Override
    public void flush() throws JasDBStorageException {
        mutationLock.lock();
        try {
            ensureHealthy();
            checkpointAppliedState();
        } finally {
            mutationLock.unlock();
        }
    }

	@Override
	public boolean isOpen() {
		return this.writer.isOpen();
	}
	
	@Override
	public long getDiskSize() throws JasDBStorageException {
        return this.writer.getDiskSize();
    }

	@Override
	public long getSize() {
        return this.writer.getSize();
	}

	@Override
	public RecordIterator readAllRecords() throws DatastoreException {
		return readAllRecords(-1);
	}

	@Override
	public RecordIterator readAllRecords(int limit) throws DatastoreException {
        return writer.readAllRecords(limit);
	}

    @Override
    public RecordResult readRecord(UUIDKey documentId) throws JasDBStorageException {
        mutationLock.lock();
        try {
            Optional<Long> pointer = getRecordPointer(documentId);
            return writer.readRecord(() -> pointer);
        } catch(RecordNotFoundException e) {
            return new RecordResultImpl(-1, null, 0, RECORD_FLAG.EMPTY);
        } finally {
            mutationLock.unlock();
        }
    }

    @Override
    public void writeRecord(UUIDKey documentId, ClonableDataStream dataStream) throws JasDBStorageException {
        mutate(documentId, RecordStreamUtil.toString(dataStream), MutationRequirement.MUST_NOT_EXIST);
    }

    @Override
    public void removeRecord(UUIDKey documentId) throws JasDBStorageException {
        mutate(documentId, null, MutationRequirement.MUST_EXIST);
    }

    private Optional<Long> getRecordPointer(UUIDKey documentId) throws DatastoreException {
        try {
            IndexSearchResultIterator resultIterator = index.searchIndex(new EqualsCondition(documentId), Index.NO_SEARCH_LIMIT);
            if (!resultIterator.isEmpty()) {
                Key key = resultIterator.next();

                LongKey longKey = (LongKey) key.getKey(keyInfo.getKeyNameMapper(), "RECORD_POINTER");

                return Optional.of(longKey.getKey());
            } else {
                throw new RecordNotFoundException("Unable to read record: " + documentId + ", could not be found");
            }
        } catch(RecordNotFoundException e) {
            return Optional.empty();
        } catch(JasDBStorageException e) {
            throw new DatastoreException("Unable to look up primary record pointer", e);
        }
    }

    @Override
    public void updateRecord(UUIDKey documentId, ClonableDataStream dataStream) throws JasDBStorageException {
        mutate(documentId, RecordStreamUtil.toString(dataStream), MutationRequirement.MUST_EXIST);
    }

    private void mutate(UUIDKey documentId, String after, MutationRequirement requirement) throws JasDBStorageException {
        mutationLock.lock();
        try {
            ensureHealthy();
            String before = readContents(documentId);
            if(requirement == MutationRequirement.MUST_EXIST && before == null) {
                throw new RecordNotFoundException("Record does not exist");
            }
            if(requirement == MutationRequirement.MUST_NOT_EXIST && before != null) {
                throw new RuntimeJasDBException("Unable to write record because it already exists");
            }

            long previousRevision = revisionSequence.get();
            long newRevision = revisionSequence.incrementAndGet();
            MutationLog.Mutation mutation = new MutationLog.Mutation(UUID.randomUUID(), documentId.getValue(), before, after,
                    0, previousRevision, newRevision);
            try {
                if(synchronousWrites) {
                    mutationLog.prepare(mutation);
                }
                applyState(documentId, after);
                if(synchronousWrites) {
                    mutationLog.commit(mutation);
                }
            } catch(JasDBStorageException | RuntimeException mutationFailure) {
                failed = true;
                rollback(documentId, before, mutationFailure);
                if(mutationFailure instanceof JasDBStorageException storageException) {
                    throw storageException;
                }
                throw new DatastoreException("Unable to apply record mutation", mutationFailure);
            }

            successfulMutationsSinceCheckpoint++;
            try {
                if(synchronousWrites && successfulMutationsSinceCheckpoint >= CHECKPOINT_INTERVAL) {
                    checkpointAppliedState();
                }
            } catch(JasDBStorageException checkpointFailure) {
                failed = true;
                LOG.error("Mutation committed but WAL checkpoint failed; writer is disabled until reopen", checkpointFailure);
            }
        } finally {
            mutationLock.unlock();
        }
    }

    private void rollback(UUIDKey documentId, String before, Throwable mutationFailure) throws JasDBStorageException {
        try {
            applyState(documentId, before);
            checkpointAppliedState();
        } catch(JasDBStorageException | RuntimeException rollbackFailure) {
            failed = true;
            mutationFailure.addSuppressed(rollbackFailure);
            throw new DatastoreException("Mutation failed and rollback could not restore a consistent state", mutationFailure);
        }
    }

    private void recoverMutations() throws JasDBStorageException {
        try {
            mutationLog.recover((mutation, committed) -> {
                try {
                    applyState(new UUIDKey(mutation.documentId()), committed ? mutation.after() : mutation.before());
                    removeUnreferencedAppliedRecords(mutation.after());
                    revisionSequence.accumulateAndGet(mutation.newRevision(), Math::max);
                } catch(JasDBStorageException e) {
                    throw new RuntimeJasDBException("Unable to recover durable mutation", e);
                }
            });
            checkpointAppliedState();
        } catch(RuntimeJasDBException e) {
            failed = true;
            throw new DatastoreException("Unable to recover mutation log", e.getCause());
        }
    }

    private void applyState(UUIDKey documentId, String targetContents) throws JasDBStorageException {
        Optional<Long> pointer = getRecordPointer(documentId);
        RecordResultImpl current = pointer.isPresent() ? writer.readRecord(() -> pointer) : null;

        if(targetContents == null) {
            if(pointer.isPresent()) {
                if(current != null && current.isRecordFound()) {
                    writer.removeRecord(() -> pointer, ignored -> removePrimaryKey(documentId));
                } else {
                    index.removeFromIndex(documentId);
                }
            }
            return;
        }

        if(current != null && current.isRecordFound()) {
            if(current.getRecordFlag() != RECORD_FLAG.ACTIVE || !targetContents.equals(RecordStreamUtil.toString(current))) {
                writer.updateRecord(targetContents, () -> pointer, (oldPointer, newPointer) -> {
                    if(oldPointer != newPointer) {
                        updatePrimaryKey(documentId, newPointer);
                    }
                });
            }
        } else {
            if(pointer.isPresent()) {
                index.removeFromIndex(documentId);
            }
            writer.writeRecord(targetContents, newPointer -> insertPrimaryKey(documentId, newPointer));
        }
    }

    private void removeUnreferencedAppliedRecords(String appliedContents) throws JasDBStorageException {
        if(appliedContents == null) {
            return;
        }

        Set<Long> referencedPointers = new HashSet<>();
        IndexIterator primaryKeys = index.getIndexIterator();
        try {
            while(primaryKeys.hasNext()) {
                Key key = primaryKeys.next();
                LongKey pointer = (LongKey) key.getKey(keyInfo.getKeyNameMapper(), "RECORD_POINTER");
                referencedPointers.add(pointer.getKey());
            }
        } finally {
            primaryKeys.close();
        }

        RecordIterator records = writer.readAllRecords();
        while(records.hasNext()) {
            RecordResultImpl record = (RecordResultImpl) records.next();
            if(!referencedPointers.contains(record.getRecordPointer())
                    && appliedContents.equals(RecordStreamUtil.toString(record))) {
                long orphanPointer = record.getRecordPointer();
                writer.removeRecord(() -> Optional.of(orphanPointer), null);
            }
        }
    }

    private String readContents(UUIDKey documentId) throws JasDBStorageException {
        Optional<Long> pointer = getRecordPointer(documentId);
        if(pointer.isEmpty()) {
            return null;
        }
        RecordResult result = writer.readRecord(() -> pointer);
        return result.isRecordFound() ? RecordStreamUtil.toString(result) : null;
    }

    private void insertPrimaryKey(UUIDKey documentId, long pointer) {
        try {
            index.insertIntoIndex(documentId.cloneKey(false).addKey(keyInfo.getKeyNameMapper(), "RECORD_POINTER", new LongKey(pointer)));
        } catch(JasDBStorageException e) {
            throw new RuntimeJasDBException("Unable to insert primary index key", e);
        }
    }

    private void updatePrimaryKey(UUIDKey documentId, long pointer) {
        Key newKey = documentId.cloneKey(false).addKey(keyInfo.getKeyNameMapper(), "RECORD_POINTER", new LongKey(pointer));
        try {
            index.updateKey(documentId, newKey);
        } catch(JasDBStorageException e) {
            throw new RuntimeJasDBException("Unable to update primary index key", e);
        }
    }

    private void removePrimaryKey(UUIDKey documentId) {
        try {
            index.removeFromIndex(documentId);
        } catch(JasDBStorageException e) {
            throw new RuntimeJasDBException("Unable to remove primary index key", e);
        }
    }

    private void flushInternal() throws JasDBStorageException {
        writer.flush();
        index.flushIndex();
    }

    private void checkpointAppliedState() throws JasDBStorageException {
        flushInternal();
        mutationLog.checkpoint();
        successfulMutationsSinceCheckpoint = 0;
    }

    private void ensureHealthy() throws DatastoreException {
        if(failed) {
            throw new DatastoreException("Record writer is unavailable after a durability failure; reopen is required");
        }
    }

    private void closeAfterOpenFailure() {
        try {
            mutationLog.close();
        } catch(JasDBStorageException ignored) {
            // Preserve the original open failure.
        }
        try {
            if(index.getState() == IndexState.OK || index.getState() == IndexState.REBUILDING) {
                index.close();
            }
        } catch(JasDBStorageException ignored) {
            // Preserve the original open failure.
        }
        try {
            if(writer.isOpen()) {
                writer.closeWriter();
            }
        } catch(JasDBStorageException ignored) {
            // Preserve the original open failure.
        }
    }

    private enum MutationRequirement {
        MUST_EXIST,
        MUST_NOT_EXIST
    }

    public Index getIndex() {
        return index;
    }

    public void verify(Function<RecordResult, UUIDKey> f) {
        try {
            RecordIterator records = writer.readAllRecords();
            index.rebuildIndex(new Iterator<>() {
                @Override
                public boolean hasNext() {
                    return records.hasNext();
                }

                @Override
                public IndexableItem next() {
                    RecordResult result = records.next();
                    UUIDKey documentId = f.apply(result);
                    long recordPointer = ((RecordResultImpl) result).getRecordPointer();
                    return new PrimaryIndexItem(documentId, recordPointer);
                }
            });
        } catch (JasDBStorageException e) {
            throw new RuntimeJasDBException("Unable to verify and rebuild primary index", e);
        }
    }

    private record PrimaryIndexItem(UUIDKey documentId, long recordPointer) implements IndexableItem {
        @Override
        public boolean hasValue(String propertyName) {
            return "__ID".equals(propertyName) || "RECORD_POINTER".equals(propertyName);
        }

        @Override
        public Object getValue(String propertyName) {
            if("__ID".equals(propertyName)) {
                return documentId.getValue();
            }
            if("RECORD_POINTER".equals(propertyName)) {
                return recordPointer;
            }
            return null;
        }

        @Override
        public List<Object> getValues(String propertyName) {
            Object value = getValue(propertyName);
            return value == null ? List.of() : List.of(value);
        }

        @Override
        public boolean isMultiValue(String propertyName) {
            return false;
        }
    }
}
