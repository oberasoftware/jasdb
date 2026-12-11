package com.oberasoftware.jasdb.engine.operations;

import com.oberasoftware.jasdb.api.engine.IndexManagerFactory;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.index.Index;
import com.oberasoftware.jasdb.api.index.keys.Key;
import com.oberasoftware.jasdb.api.session.Entity;
import com.oberasoftware.jasdb.api.storage.ClonableDataStream;
import com.oberasoftware.jasdb.api.storage.RecordWriter;
import com.oberasoftware.jasdb.core.index.keys.KeyUtil;
import com.oberasoftware.jasdb.core.index.keys.UUIDKey;
import com.oberasoftware.jasdb.core.statistics.StatRecord;
import com.oberasoftware.jasdb.core.statistics.StatisticsMonitor;
import com.oberasoftware.jasdb.engine.BagOperationUtil;
import com.oberasoftware.jasdb.engine.RecordWriterFactoryLoader;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

@Component
@Qualifier("insertOperation")
public class BagInsertOperation implements DataOperation {

    @Autowired
    private IndexManagerFactory indexManagerFactory;

    @Autowired
    private RecordWriterFactoryLoader recordWriterFactory;

	@Override
	public void doDataOperation(String instanceId, String bag, Entity entity) throws JasDBStorageException {
        ClonableDataStream entityStream = BagOperationUtil.toStream(entity);
        if(entityStream != null) {
            StatRecord bagWrite = StatisticsMonitor.createRecord("bag:writeRecord");
            RecordWriter<UUIDKey> recordWriter = recordWriterFactory.loadRecordWriter(instanceId, bag);
            UUIDKey documentId = new UUIDKey(entity.getInternalId());
            recordWriter.writeRecord(documentId, entityStream);
            bagWrite.stop();

            List<IndexKey> insertedKeys = new ArrayList<>();
            StatRecord bagIndexUpdate = StatisticsMonitor.createRecord("bag:indexUpdate");
            try {
                insertIntoIndexes(instanceId, bag, entity, insertedKeys);
            } catch(JasDBStorageException e) {
                rollbackInsert(recordWriter, documentId, insertedKeys, e);
                throw e;
            } finally {
                bagIndexUpdate.stop();
            }
        } else {
            throw new JasDBStorageException("Invalid entity, can't insert empty entity");
        }
	}

	private void insertIntoIndexes(String instanceId, String bagName, Entity entity, List<IndexKey> insertedKeys) throws JasDBStorageException {
		StatRecord getIndexes = StatisticsMonitor.createRecord("bag:getIndexes");
		Map<String, Index> indexes = indexManagerFactory.getIndexManager(instanceId).getIndexes(bagName);
		getIndexes.stop();
		
		StatRecord indexIterator = StatisticsMonitor.createRecord("bag:indexForEach");
		for(Map.Entry<String, Index> indexEntry : indexes.entrySet()) {
			Index index = indexEntry.getValue();
			if(KeyUtil.isAnyDataPresent(entity, index)) {
                Set<Key> insertKeys = BagOperationUtil.createEntityKeys(entity, index);
				if(!insertKeys.isEmpty()) {
                    for(Key key : insertKeys) {
                        index.insertIntoIndex(key);
                        insertedKeys.add(new IndexKey(index, key));
                    }
				}
			}
		}
		indexIterator.stop();
	}

    private void rollbackInsert(RecordWriter<UUIDKey> recordWriter, UUIDKey documentId, List<IndexKey> insertedKeys,
                                JasDBStorageException originalFailure) {
        for(int i = insertedKeys.size() - 1; i >= 0; i--) {
            IndexKey inserted = insertedKeys.get(i);
            try {
                inserted.index().removeFromIndex(inserted.key());
            } catch(JasDBStorageException rollbackFailure) {
                originalFailure.addSuppressed(rollbackFailure);
            }
        }
        try {
            recordWriter.removeRecord(documentId);
        } catch(JasDBStorageException rollbackFailure) {
            originalFailure.addSuppressed(rollbackFailure);
        }
    }

    private record IndexKey(Index index, Key key) {
    }

    public void setIndexManagerFactory(IndexManagerFactory indexManagerFactory) {
        this.indexManagerFactory = indexManagerFactory;
    }

    public void setRecordWriterFactory(RecordWriterFactoryLoader recordWriterFactory) {
        this.recordWriterFactory = recordWriterFactory;
    }
}
