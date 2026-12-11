package com.oberasoftware.jasdb.engine;

import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.RandomAccessFile;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicBoolean;

import com.oberasoftware.jasdb.writer.transactional.MutationLog;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class DurableMutationCoordinatorTest {
    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void committedMutationPersistsRevisionAndOperationIdempotency() throws Exception {
        File journal = new File(temporaryFolder.getRoot(), "bag.engine.wal");
        UUID operationId = UUID.randomUUID();
        AtomicInteger applies = new AtomicInteger();

        DurableMutationCoordinator coordinator = new DurableMutationCoordinator(journal);
        coordinator.open((id, value) -> applies.incrementAndGet());
        assertEquals(1, coordinator.execute(operationId, "document", null, "value",
                (id, value) -> applies.incrementAndGet()));
        coordinator.close();

        DurableMutationCoordinator reopened = new DurableMutationCoordinator(journal);
        reopened.open((id, value) -> applies.incrementAndGet());
        assertEquals(1, reopened.revision("document"));
        assertEquals(1, reopened.execute(operationId, "document", null, "value",
                (id, value) -> applies.incrementAndGet()));
        assertEquals(1, applies.get());
        assertThrows(IllegalArgumentException.class, () -> reopened.execute(operationId, "document", null,
                "different", (id, value) -> applies.incrementAndGet()));
        reopened.close();
    }

    @Test
    public void uncertainApplyFailsClosedAndPreparedMutationRollsBackOnReopen() throws Exception {
        File journal = new File(temporaryFolder.getRoot(), "bag.engine.wal");
        DurableMutationCoordinator coordinator = new DurableMutationCoordinator(journal);
        coordinator.open((id, value) -> { });

        AtomicReference<String> appliedState = new AtomicReference<>("old");

        assertThrows(JasDBStorageException.class, () -> coordinator.execute(UUID.randomUUID(), "document", "old", "new",
                (id, value) -> {
                    appliedState.set(value);
                    throw new JasDBStorageException("injected disk full after partial apply");
                }));
        assertEquals("new", appliedState.get());
        assertFalse(coordinator.isHealthy());
        assertThrows(JasDBStorageException.class, () -> coordinator.revision("document"));
        coordinator.close();

        DurableMutationCoordinator reopened = new DurableMutationCoordinator(journal);
        reopened.open((id, value) -> appliedState.set(value));
        assertTrue(reopened.wasRecoveryApplied());
        assertEquals("old", appliedState.get());
        reopened.finishRecovery();
        assertTrue(reopened.isHealthy());
        assertEquals(0, reopened.revision("document"));
        reopened.close();
    }

    @Test
    public void corruptDurableRevisionStateFailsClosed() throws Exception {
        File journal = new File(temporaryFolder.getRoot(), "bag.engine.wal");
        DurableMutationCoordinator coordinator = new DurableMutationCoordinator(journal);
        coordinator.open((id, value) -> { });
        coordinator.execute(UUID.randomUUID(), "document", null, "value", (id, value) -> { });
        coordinator.close();

        try(RandomAccessFile state = new RandomAccessFile(journal + ".state", "rw")) {
            state.seek(12);
            state.writeInt(state.readInt() ^ 0x01010101);
        }

        DurableMutationCoordinator corrupted = new DurableMutationCoordinator(journal);
        assertThrows(JasDBStorageException.class, () -> corrupted.open((id, value) -> { }));
    }

    @Test
    public void walForceFailureTransitionsCoordinatorToUnhealthyWithoutApplying() throws Exception {
        File journal = new File(temporaryFolder.getRoot(), "force.engine.wal");
        AtomicBoolean failForce = new AtomicBoolean();
        MutationLog log = new MutationLog(journal, point -> {
            if(failForce.get() && point == MutationLog.FaultPoint.BEFORE_FORCE) {
                throw new java.io.IOException("injected fsync failure");
            }
        });
        DurableMutationCoordinator coordinator = new DurableMutationCoordinator(journal, log);
        coordinator.open((id, value) -> { });
        AtomicInteger applies = new AtomicInteger();
        failForce.set(true);
        assertThrows(JasDBStorageException.class, () -> coordinator.execute(UUID.randomUUID(), "document", null,
                "value", (id, value) -> applies.incrementAndGet()));
        assertEquals(0, applies.get());
        assertFalse(coordinator.isHealthy());
        failForce.set(false);
        coordinator.close();
    }

    @Test
    public void committedMutationAfterCrashIsRedoneAndRetainsRevisionWithoutStateCheckpoint() throws Exception {
        File journal = new File(temporaryFolder.getRoot(), "committed-crash.engine.wal");
        MutationLog log = new MutationLog(journal);
        DurableMutationCoordinator coordinator = new DurableMutationCoordinator(journal, log);
        coordinator.open((id, value) -> { });
        coordinator.execute(UUID.randomUUID(), "document", null, "committed", (id, value) -> { });

        // Simulate process loss: close only the forced WAL, without coordinator checkpoint/close.
        log.close();
        AtomicReference<String> recovered = new AtomicReference<>();
        DurableMutationCoordinator reopened = new DurableMutationCoordinator(journal);
        reopened.open((id, value) -> recovered.set(value));
        assertEquals("committed", recovered.get());
        assertEquals(1, reopened.revision("document"));
        reopened.finishRecovery();
        reopened.close();
    }

    @Test
    public void automaticCheckpointRetainsRevisionsAndIdempotency() throws Exception {
        File journal = new File(temporaryFolder.getRoot(), "checkpoint.engine.wal");
        DurableMutationCoordinator coordinator = new DurableMutationCoordinator(journal);
        coordinator.open((id, value) -> { });
        UUID firstOperation = null;
        for(int i = 0; i < 1024; i++) {
            UUID operationId = UUID.randomUUID();
            if(i == 0) {
                firstOperation = operationId;
            }
            assertEquals(1, coordinator.execute(operationId, "document-" + i, null, "value-" + i,
                    (id, value) -> { }));
        }
        assertEquals(8, journal.length());
        coordinator.close();

        AtomicInteger applies = new AtomicInteger();
        DurableMutationCoordinator reopened = new DurableMutationCoordinator(journal);
        reopened.open((id, value) -> applies.incrementAndGet());
        assertEquals(1, reopened.revision("document-0"));
        assertEquals(1, reopened.revision("document-1023"));
        assertEquals(1, reopened.execute(firstOperation, "document-0", null, "value-0",
                (id, value) -> applies.incrementAndGet()));
        assertEquals(0, applies.get());
        reopened.close();
    }
    @Test
    public void failedPageFlushRetainsJournalForRecovery() throws Exception {
        File journal = new File(temporaryFolder.getRoot(), "flush-failure.wal");
        MutationLog log = new MutationLog(journal);
        DurableMutationCoordinator coordinator = new DurableMutationCoordinator(journal, log, true, () -> {
            throw new JasDBStorageException("injected page flush failure");
        });
        coordinator.open((id, contents) -> { });
        coordinator.execute(UUID.randomUUID(), "document", null, "value", (id, contents) -> { });
        long journalSize = journal.length();
        assertThrows(JasDBStorageException.class, coordinator::flush);
        assertFalse(coordinator.isHealthy());
        assertEquals(journalSize, journal.length());
        coordinator.close();

        AtomicReference<String> recovered = new AtomicReference<>();
        DurableMutationCoordinator reopened = new DurableMutationCoordinator(journal);
        reopened.open((id, contents) -> recovered.set(contents));
        assertEquals("value", recovered.get());
        reopened.finishRecovery();
        reopened.close();
    }

    @Test
    public void bufferedCheckpointPersistsRevisionAndRetryStateAfterPages() throws Exception {
        File journal = new File(temporaryFolder.getRoot(), "buffered.wal");
        AtomicInteger flushes = new AtomicInteger();
        DurableMutationCoordinator coordinator = new DurableMutationCoordinator(journal, new MutationLog(journal),
                false, () -> flushes.incrementAndGet());
        coordinator.open((id, contents) -> { });
        UUID operationId = UUID.randomUUID();
        coordinator.execute(operationId, "document", null, "value", (id, contents) -> { });
        assertEquals(0, flushes.get());
        assertEquals(8, journal.length());
        coordinator.flush();
        assertEquals(1, flushes.get());
        coordinator.close();

        DurableMutationCoordinator reopened = new DurableMutationCoordinator(journal);
        reopened.open((id, contents) -> { });
        assertEquals(1, reopened.revision("document"));
        assertTrue(reopened.isCompleted(operationId, "document", "value"));
        reopened.close();
    }

    @Test
    public void bufferedModeRecoversExistingSynchronousJournal() throws Exception {
        File journal = new File(temporaryFolder.getRoot(), "switch-mode.wal");
        UUID operationId = UUID.randomUUID();
        try(MutationLog log = new MutationLog(journal)) {
            log.open();
            MutationLog.Mutation mutation = new MutationLog.Mutation(operationId, "document", null, "value", 0, 0, 1);
            log.prepare(mutation);
            log.commit(mutation);
        }
        AtomicReference<String> recovered = new AtomicReference<>();
        DurableMutationCoordinator coordinator = new DurableMutationCoordinator(journal, new MutationLog(journal),
                false, () -> { });
        coordinator.open((id, contents) -> recovered.set(contents));
        assertEquals("value", recovered.get());
        coordinator.finishRecovery();
        assertEquals(1, coordinator.revision("document"));
        assertTrue(coordinator.isCompleted(operationId, "document", "value"));
        coordinator.close();
    }

}
