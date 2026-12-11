package com.oberasoftware.jasdb.engine;

import com.oberasoftware.jasdb.api.engine.IndexManager;
import com.oberasoftware.jasdb.api.engine.IndexManagerFactory;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.storage.RecordResult;
import com.oberasoftware.jasdb.api.storage.RecordWriter;
import com.oberasoftware.jasdb.core.SimpleEntity;
import com.oberasoftware.jasdb.core.context.RequestContext;
import com.oberasoftware.jasdb.engine.operations.DataOperation;
import com.oberasoftware.jasdb.writer.transactional.MutationLog;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.InOrder;

import java.io.File;
import java.lang.reflect.Field;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class LocalStorageMutationCoordinationTest {
    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void insertDefersPageFlushUntilCheckpointAndRetryIsIdempotent() throws Exception {
        LocalStorageServiceImpl service = new LocalStorageServiceImpl("instance", "bag");
        RecordWriterFactoryLoader loader = mock(RecordWriterFactoryLoader.class);
        RecordWriter recordWriter = mock(RecordWriter.class);
        RecordResult missing = mock(RecordResult.class);
        RecordResult found = mock(RecordResult.class);
        when(missing.isRecordFound()).thenReturn(false);
        when(found.isRecordFound()).thenReturn(true);
        when(recordWriter.readRecord(any())).thenReturn(missing, found);
        when(loader.loadRecordWriter("instance", "bag")).thenReturn(recordWriter);
        IndexManagerFactory indexManagerFactory = mock(IndexManagerFactory.class);
        IndexManager indexManager = mock(IndexManager.class);
        when(indexManagerFactory.getIndexManager("instance")).thenReturn(indexManager);
        DataOperation insert = mock(DataOperation.class);

        File journal = new File(temporaryFolder.getRoot(), "bag.engine.wal");
        DurableMutationCoordinator coordinator = new DurableMutationCoordinator(journal,
                new MutationLog(journal), true, () -> {
                    recordWriter.flush();
                    indexManager.flush("bag");
                });
        coordinator.open((id, contents) -> { });
        set(service, "recordWriterFactoryLoader", loader);
        set(service, "indexManagerFactory", indexManagerFactory);
        set(service, "bagInsertOperation", insert);
        set(service, "mutationCoordinator", coordinator);

        SimpleEntity entity = new SimpleEntity(UUID.randomUUID().toString());
        entity.addProperty("name", "value");
        RequestContext context = new RequestContext(false, true);
        context.setOperationId(UUID.randomUUID());
        service.insertEntity(context, entity);
        service.insertEntity(context, entity);

        verify(recordWriter, never()).flush();
        verify(indexManager, never()).flush("bag");
        assertEquals(1, service.getRevision(entity.getInternalId()));
        coordinator.close();
        InOrder order = inOrder(insert, recordWriter, indexManager);
        order.verify(insert).doDataOperation("instance", "bag", entity);
        order.verify(recordWriter).flush();
        order.verify(indexManager).flush("bag");
        verify(insert, times(1)).doDataOperation("instance", "bag", entity);
        assertEquals(1, service.getRevision(entity.getInternalId()));
    }

    @Test
    public void closeContinuesReleasingWriterAfterFlushFailure() throws Exception {
        LocalStorageServiceImpl service = new LocalStorageServiceImpl("instance", "bag");
        RecordWriterFactoryLoader loader = mock(RecordWriterFactoryLoader.class);
        RecordWriter recordWriter = mock(RecordWriter.class);
        when(loader.loadRecordWriter("instance", "bag")).thenReturn(recordWriter);
        doThrow(new JasDBStorageException("injected flush failure")).when(recordWriter).flush();
        IndexManagerFactory indexManagerFactory = mock(IndexManagerFactory.class);
        when(indexManagerFactory.getIndexManager("instance")).thenReturn(mock(IndexManager.class));
        set(service, "recordWriterFactoryLoader", loader);
        set(service, "indexManagerFactory", indexManagerFactory);

        assertThrows(JasDBStorageException.class, service::closeService);

        verify(loader).close("instance", "bag");
    }

    private void set(Object target, String name, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }
}
