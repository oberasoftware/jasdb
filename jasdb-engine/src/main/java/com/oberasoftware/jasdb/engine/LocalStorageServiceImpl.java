package com.oberasoftware.jasdb.engine;

import com.oberasoftware.jasdb.api.exceptions.ConfigurationException;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.exceptions.RuntimeJasDBException;
import com.oberasoftware.jasdb.api.model.IndexDefinition;
import com.oberasoftware.jasdb.api.session.Entity;
import com.oberasoftware.jasdb.api.session.query.QueryResult;
import com.oberasoftware.jasdb.core.SimpleEntity;
import com.oberasoftware.jasdb.core.concurrency.ResourceLockManager;
import com.oberasoftware.jasdb.core.context.RequestContext;
import com.oberasoftware.jasdb.api.engine.IndexManager;
import com.oberasoftware.jasdb.api.engine.IndexManagerFactory;
import com.oberasoftware.jasdb.api.index.Index;
import com.oberasoftware.jasdb.core.index.keys.UUIDKey;
import com.oberasoftware.jasdb.api.index.keys.KeyInfo;
import com.oberasoftware.jasdb.api.index.query.SearchLimit;
import com.oberasoftware.jasdb.api.index.CompositeIndexField;
import com.oberasoftware.jasdb.api.index.IndexField;
import com.oberasoftware.jasdb.api.engine.MetadataStore;
import com.oberasoftware.jasdb.api.session.query.SortParameter;
import com.oberasoftware.jasdb.api.storage.RecordWriter;
import com.oberasoftware.jasdb.api.storage.RecordResult;
import com.oberasoftware.jasdb.core.utils.RecordStreamUtil;
import com.oberasoftware.jasdb.core.utils.StringUtils;
import com.oberasoftware.jasdb.api.engine.Configuration;
import com.oberasoftware.jasdb.engine.indexing.IndexScanAndRecovery;
import com.oberasoftware.jasdb.engine.operations.DataOperation;
import com.oberasoftware.jasdb.engine.query.operators.BlockOperation;
import com.oberasoftware.jasdb.engine.search.EntityRetrievalOperation;
import com.oberasoftware.jasdb.engine.search.QuerySearchOperation;
import com.oberasoftware.jasdb.writer.transactional.TransactionalRecordWriter;
import com.oberasoftware.jasdb.writer.transactional.MutationLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Component;

import java.io.File;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.UUID;

@Component("LocalStorageService")
@Scope("prototype")
public class LocalStorageServiceImpl implements StorageService {
    private static final Logger LOG = LoggerFactory.getLogger(LocalStorageServiceImpl.class);
    private static final String FORCE_REBUILD_COMMAND = "forceRebuild";

    private ExecutorService indexRebuilder = Executors.newFixedThreadPool(INDEX_REBUILD_THREADS);

    private static final int INDEX_REBUILD_THREADS = 2;

    @Autowired
    private RecordWriterFactoryLoader recordWriterFactoryLoader;

    private String instanceId;
    private String bagName;

    @Autowired
    private IdGenerator generator;

    private ResourceLockManager resourceLockManager = new ResourceLockManager();

    @Autowired
    @Qualifier("insertOperation")
    private DataOperation bagInsertOperation;

    @Autowired
    @Qualifier("removeOperation")
    private DataOperation bagRemoveOperation;

    @Autowired
    @Qualifier("updateOperation")
    private DataOperation bagUpdateOperation;

    @Autowired
    @Qualifier("persistOperation")
    private DataOperation bagPersistOperation;

    @Autowired
    private IndexManagerFactory indexManagerFactory;

    @Autowired
    private MetadataStore metadataStore;

    private DurableMutationCoordinator mutationCoordinator;

    public LocalStorageServiceImpl(String instanceId, String bagName) {
        this.bagName = bagName;
        this.instanceId = instanceId;
    }

    @Override
    public String getBagName() {
        return this.bagName;
    }

    @Override
    public String getInstanceId() {
        return instanceId;
    }

    @Override
	public void closeService() throws JasDBStorageException {
        resourceLockManager.exclusiveLock();
        try {
            closeAndReleaseResources();
        } finally {
            resourceLockManager.exclusiveUnlock(true);
        }
	}

    @Override
    public void flush() throws JasDBStorageException {
        resourceLockManager.exclusiveLock();
        try {
            ensureHealthy();
            LOG.debug("Flushing bag data: {}", bagName);
            if(mutationCoordinator != null) {
                mutationCoordinator.flush();
            } else {
                flushMutationState();
            }
        } finally {
            resourceLockManager.exclusiveUnlock(false);
        }
    }

    private void closeAndReleaseResources() throws JasDBStorageException {
        JasDBStorageException failure = null;

        try {
            indexRebuilder.shutdown();
            if(!indexRebuilder.awaitTermination(30, TimeUnit.SECONDS)) {
                failure = appendCloseFailure(failure,
                        new JasDBStorageException("Timed out waiting for index rebuild tasks to stop"));
                try {
                    indexRebuilder.shutdownNow();
                } catch(RuntimeException e) {
                    failure = appendCloseFailure(failure,
                            new JasDBStorageException("Unable to cancel index rebuild tasks", e));
                }
            }
        } catch(InterruptedException e) {
            failure = appendCloseFailure(failure,
                    new JasDBStorageException("Interrupted while closing storage service", e));
            try {
                indexRebuilder.shutdownNow();
            } catch(RuntimeException shutdownFailure) {
                failure = appendCloseFailure(failure,
                        new JasDBStorageException("Unable to cancel index rebuild tasks", shutdownFailure));
            }
            Thread.currentThread().interrupt();
        } catch(RuntimeException e) {
            failure = appendCloseFailure(failure,
                    new JasDBStorageException("Unable to stop index rebuild tasks", e));
        }

        boolean flushFailed = false;
        try {
            recordWriterFactoryLoader.loadRecordWriter(instanceId, bagName).flush();
        } catch(JasDBStorageException | RuntimeException e) {
            flushFailed = true;
            failure = appendCloseFailure(failure, asStorageException("Unable to flush record writer", e));
        }
        try {
            indexManagerFactory.getIndexManager(instanceId).flush(bagName);
        } catch(JasDBStorageException | RuntimeException e) {
            flushFailed = true;
            failure = appendCloseFailure(failure, asStorageException("Unable to flush indexes", e));
        }

        if(flushFailed && mutationCoordinator != null) {
            mutationCoordinator.markUnhealthy();
        }

        if(mutationCoordinator != null) {
            try {
                mutationCoordinator.close();
            } catch(JasDBStorageException | RuntimeException e) {
                failure = appendCloseFailure(failure,
                        asStorageException("Unable to close mutation coordinator", e));
            } finally {
                mutationCoordinator = null;
            }
        }
        try {
            recordWriterFactoryLoader.close(instanceId, bagName);
        } catch(JasDBStorageException | RuntimeException e) {
            failure = appendCloseFailure(failure, asStorageException("Unable to close record writer", e));
        }

        if(failure != null) {
            throw failure;
        }
    }

    private JasDBStorageException asStorageException(String message, Exception failure) {
        if(failure instanceof JasDBStorageException storageException) {
            return storageException;
        }
        return new JasDBStorageException(message, failure);
    }

    private JasDBStorageException appendCloseFailure(JasDBStorageException current,
                                                      JasDBStorageException next) {
        if(current == null) {
            return next;
        }
        current.addSuppressed(next);
        return current;
    }

	@Override
	public void  openService(Configuration configuration) throws JasDBStorageException {
        LOG.info("Opening storage service for bag: {}", bagName);

        if(!recordWriterFactoryLoader.loadRecordWriter(instanceId, bagName).isOpen()) {
            throw new ConfigurationException("Unable to open record writer for instance/bag: " + instanceId + '/' + bagName);
        }

        File journalFile = recordWriterFactoryLoader.getMutationCoordinatorPath(instanceId, bagName);
        mutationCoordinator = new DurableMutationCoordinator(journalFile,
                new MutationLog(journalFile),
                Boolean.getBoolean("jasdb.syncWrites"), this::flushMutationState);
        mutationCoordinator.open(this::applyRecoveredDocumentState);
        if(mutationCoordinator.wasRecoveryApplied()) {
            LOG.info("Recovered interrupted mutation for bag: {}; rebuilding derived indexes", bagName);
            handleIndexScanAndRebuild();
        }
        mutationCoordinator.finishRecovery();

        if(!metadataStore.isLastShutdownClean() || Boolean.parseBoolean(System.getProperty(FORCE_REBUILD_COMMAND))) {
            LOG.info("Previous shutdown of: {} was unclean or forced rebuild triggered, scanning and rebuilding indexes", this);
            handleIndexScanAndRebuild();
        }
        LOG.info("Finished opening storage service for bag: {}", bagName);
	}

    @Override
    public void remove() throws JasDBStorageException {
        resourceLockManager.exclusiveLock();
        try {
            indexRebuilder.shutdown();
            if(mutationCoordinator != null) {
                mutationCoordinator.close();
                mutationCoordinator = null;
            }
            recordWriterFactoryLoader.remove(instanceId, bagName);

            IndexManager indexManager = indexManagerFactory.getIndexManager(instanceId);
            Collection<Index> indexes = indexManager.getIndexes(bagName).values();
            for(Index index : indexes) {
                indexManager.removeIndex(bagName, index.getName());
            }
        } finally {
            resourceLockManager.exclusiveUnlock(true);
        }
    }

    private void handleIndexScanAndRebuild() throws JasDBStorageException {
        Collection<Index> indexes = getIndexManager().getIndexes(bagName).values();
        List<Future<?>> indexRebuilds = new ArrayList<>(indexes.size());
        LOG.info("Doing index scan for: {} items", getSize());
        RecordWriter recordWriter = recordWriterFactoryLoader.loadRecordWriter(instanceId, bagName);
        if(recordWriter instanceof TransactionalRecordWriter) {
            TransactionalRecordWriter transactionalRecordWriter = (TransactionalRecordWriter) recordWriter;
            LOG.info("Forcing primary key rebuild first, we need to ensure integrity");
            transactionalRecordWriter.verify(recordResult -> {
                try {
                    return new UUIDKey(BagOperationUtil.toEntity(recordResult.getStream()).getInternalId());
                } catch (JasDBStorageException e) {
                    throw new RuntimeJasDBException("Unable to read jasdb entitiy", e);
                }
            });
        }

        for(final Index index : indexes) {
            LOG.info("Scheduling index rebuild of index: {} for bag: {}", index, bagName);
            indexRebuilds.add(indexRebuilder.submit(new IndexScanAndRecovery(index, getRecordWriter().readAllRecords(), true)));
        }
        for(Future<?> indexRebuild : indexRebuilds) {
            try {
                indexRebuild.get();
            } catch(InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new JasDBStorageException("Unable to initialize bag, index rebuild interrupted", e);
            } catch(ExecutionException e) {
                throw new JasDBStorageException("Unable to initialize bag, index rebuild failed", e);
            }
        }
    }

	@Override
    public void insertEntity(RequestContext context, Entity entity) throws JasDBStorageException {
        resourceLockManager.exclusiveLock();
        try {
            ensureHealthy();
            runIdGeneration(entity);
            executeMutation(context, entity, entityContents(entity), bagInsertOperation, MutationRequirement.MUST_NOT_EXIST);
        } finally {
            resourceLockManager.exclusiveUnlock(false);
        }
	}
	
	@Override
	public void removeEntity(RequestContext context, Entity entity) throws JasDBStorageException {
        resourceLockManager.exclusiveLock();
        try {
            ensureHealthy();
            if(StringUtils.stringNotEmpty(entity.getInternalId())) {
                executeMutation(context, entity, null, bagRemoveOperation, MutationRequirement.MUST_EXIST);
            } else {
                throw new JasDBStorageException("Unable to remove record, entity has no id specified");
            }
        } finally {
            resourceLockManager.exclusiveUnlock(false);
        }
	}

    @Override
    public void removeEntity(RequestContext context, String internalId) throws JasDBStorageException {
        removeEntity(context, new SimpleEntity(internalId));
    }

	@Override
	public void updateEntity(RequestContext context, Entity entity) throws JasDBStorageException {
        resourceLockManager.exclusiveLock();
        try {
            ensureHealthy();
            if(StringUtils.stringNotEmpty(entity.getInternalId())) {
                executeMutation(context, entity, entityContents(entity), bagUpdateOperation, MutationRequirement.MUST_EXIST);
            } else {
                throw new JasDBStorageException("Unable to update record, entity has no id specified");
            }
        } finally {
            resourceLockManager.exclusiveUnlock(false);
        }
	}

    @Override
    public void persistEntity(RequestContext context, Entity entity) throws JasDBStorageException {
        resourceLockManager.exclusiveLock();
        try {
            ensureHealthy();
            runIdGeneration(entity);
            executeMutation(context, entity, entityContents(entity), bagPersistOperation, MutationRequirement.ANY);
        } finally {
            resourceLockManager.exclusiveUnlock(false);
        }
    }

    private void runIdGeneration(Entity entity) throws JasDBStorageException {
        if(entity.getInternalId() == null || entity.getInternalId().isEmpty()) {
            entity.setInternalId(generator.generateNewId());
        }
    }

    private void executeMutation(RequestContext context, Entity entity, String after,
                                 DataOperation operation, MutationRequirement requirement) throws JasDBStorageException {
        UUID operationId = context != null && context.getOperationId() != null ? context.getOperationId() : UUID.randomUUID();
        if(mutationCoordinator.isCompleted(operationId, entity.getInternalId(), after)) {
            mutationCoordinator.execute(operationId, entity.getInternalId(), null, after, (documentId, contents) -> { });
            return;
        }
        String before = readDocumentContents(entity.getInternalId());
        if(requirement == MutationRequirement.MUST_EXIST && before == null) {
            throw new JasDBStorageException("Document does not exist: " + entity.getInternalId());
        }
        if(requirement == MutationRequirement.MUST_NOT_EXIST && before != null) {
            throw new JasDBStorageException("Document already exists: " + entity.getInternalId());
        }
        mutationCoordinator.execute(operationId, entity.getInternalId(), before, after, (documentId, contents) -> {
            operation.doDataOperation(instanceId, bagName, entity);
        });
    }

    private String entityContents(Entity entity) throws JasDBStorageException {
        return RecordStreamUtil.toString(BagOperationUtil.toStream(entity));
    }

    private String readDocumentContents(String documentId) throws JasDBStorageException {
        RecordResult result = getRecordWriter().readRecord(new UUIDKey(documentId));
        return result != null && result.isRecordFound() ? RecordStreamUtil.toString(result) : null;
    }

    private void applyRecoveredDocumentState(String documentId, String contents) throws JasDBStorageException {
        RecordWriter<UUIDKey> recordWriter = getRecordWriter();
        UUIDKey key = new UUIDKey(documentId);
        RecordResult current = recordWriter.readRecord(key);
        if(contents == null) {
            if(current != null && current.isRecordFound()) {
                recordWriter.removeRecord(key);
            }
        } else if(current != null && current.isRecordFound()) {
            if(!contents.equals(RecordStreamUtil.toString(current))) {
                recordWriter.updateRecord(key, RecordStreamUtil.toStream(contents));
            }
        } else {
            recordWriter.writeRecord(key, RecordStreamUtil.toStream(contents));
        }
        recordWriter.flush();
    }

    private void flushMutationState() throws JasDBStorageException {
        getRecordWriter().flush();
        getIndexManager().flush(bagName);
    }

    private void ensureHealthy() throws JasDBStorageException {
        if(mutationCoordinator != null && !mutationCoordinator.isHealthy()) {
            throw new JasDBStorageException("Bag storage is unhealthy after an uncertain mutation; reopen is required");
        }
    }

    private enum MutationRequirement {
        ANY,
        MUST_EXIST,
        MUST_NOT_EXIST
    }

    @Override
	public long getSize() throws JasDBStorageException {
		ensureHealthy();
		return recordWriterFactoryLoader.loadRecordWriter(instanceId, bagName).getSize();
	}

	@Override
	public long getDiskSize() throws JasDBStorageException {
		ensureHealthy();
		return recordWriterFactoryLoader.loadRecordWriter(instanceId, bagName).getDiskSize();
	}

    @Override
    public long getRevision(String internalId) throws JasDBStorageException {
        ensureHealthy();
        return mutationCoordinator != null ? mutationCoordinator.revision(internalId) : 0;
    }

    @Override
    public boolean isHealthy() {
        return mutationCoordinator == null || mutationCoordinator.isHealthy();
    }

	@Override
	public Entity getEntityById(RequestContext requestContext, String id) throws JasDBStorageException {
        resourceLockManager.sharedLock();
        try {
		    ensureHealthy();
		    return new EntityRetrievalOperation(getRecordWriter()).getEntityById(id);
        } finally {
            resourceLockManager.sharedUnlock();
        }
	}

	@Override
	public QueryResult getEntities(RequestContext context) throws JasDBStorageException {
        resourceLockManager.sharedLock();
        try {
		    ensureHealthy();
		    return new EntityRetrievalOperation(getRecordWriter()).getEntities();
        } finally {
            resourceLockManager.sharedUnlock();
        }
	}

	@Override
	public QueryResult getEntities(RequestContext context, int max) throws JasDBStorageException {
        resourceLockManager.sharedLock();
        try {
		    ensureHealthy();
		    return new EntityRetrievalOperation(getRecordWriter()).getEntities(max);
        } finally {
            resourceLockManager.sharedUnlock();
        }
	}

	@Override
	public QueryResult search(RequestContext context, BlockOperation blockOperation, SearchLimit limit, List<SortParameter> params) throws JasDBStorageException {
        resourceLockManager.sharedLock();
        try {
		    ensureHealthy();
		    return new QuerySearchOperation(bagName, getIndexManager(), getRecordWriter()).search(blockOperation, limit, params);
        } finally {
            resourceLockManager.sharedUnlock();
        }
	}

    @Override
    public void ensureIndex(IndexField indexField, boolean isUnique, IndexField... valueFields) throws JasDBStorageException {
        resourceLockManager.exclusiveLock();
        try {
            ensureHealthy();
            Index index = getIndexManager().createIndex(bagName, indexField, isUnique, valueFields);
            initializeIndex(index);
        } finally {
            resourceLockManager.exclusiveUnlock(false);
        }
    }

    @Override
    public void ensureIndex(CompositeIndexField indexField, boolean isUnique, IndexField... valueFields) throws JasDBStorageException {
        resourceLockManager.exclusiveLock();
        try {
            ensureHealthy();
            Index index = getIndexManager().createIndex(bagName, indexField, isUnique, valueFields);
            initializeIndex(index);
        } finally {
            resourceLockManager.exclusiveUnlock(false);
        }
    }

    private void initializeIndex(Index index) throws JasDBStorageException {
        KeyInfo keyInfo = index.getKeyInfo();
        IndexDefinition definition = new IndexDefinition(keyInfo.getKeyName(), keyInfo.keyAsHeader(), keyInfo.valueAsHeader(), index.getIndexType());
        if(metadataStore.containsIndex(instanceId, bagName, definition)) {
            try {
                indexRebuilder.submit(new IndexScanAndRecovery(index, getRecordWriter().readAllRecords(), true)).get();
            } catch(InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new JasDBStorageException("Unable to initialize index, rebuild interrupted", e);
            } catch(ExecutionException e) {
                throw new JasDBStorageException("Unable to initialize index, index rebuild failed", e);
            }
        } else {
            throw new JasDBStorageException("Cannot initialize index, does not exist in store");
        }
    }

    @Override
    public List<String> getIndexNames() throws JasDBStorageException {
        ensureHealthy();
        Collection<Index> indexes = getIndexManager().getIndexes(bagName).values();
        List<String> indexNames = new ArrayList<>(indexes.size());
        for(Index index : indexes) {
            indexNames.add(index.getName());
        }
        return indexNames;
    }

    @Override
    public void removeIndex(String indexName) throws JasDBStorageException {
        resourceLockManager.exclusiveLock();
        try {
            ensureHealthy();
            IndexManager indexManager = getIndexManager();
            indexManager.removeIndex(bagName, indexName);
        } finally {
            resourceLockManager.exclusiveUnlock(false);
        }
    }

    private IndexManager getIndexManager() throws JasDBStorageException {
        return indexManagerFactory.getIndexManager(instanceId);
    }

    private RecordWriter<UUIDKey> getRecordWriter() throws JasDBStorageException {
        return recordWriterFactoryLoader.loadRecordWriter(instanceId, bagName);
    }

    @Override
    public String toString() {
        return "LocalStorageServiceImpl{" +
                "bagName='" + bagName + '\'' +
                ", instanceId='" + instanceId + '\'' +
                '}';
    }
}
