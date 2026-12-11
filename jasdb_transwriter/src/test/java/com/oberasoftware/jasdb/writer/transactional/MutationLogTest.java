package com.oberasoftware.jasdb.writer.transactional;

import com.oberasoftware.jasdb.api.exceptions.DatastoreException;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class MutationLogTest {
    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void preparedFrameIsRolledBackAndCommittedFrameIsRedone() throws Exception {
        File logFile = temporaryFolder.newFile("records.wal");
        MutationLog.Mutation prepared = mutation("before-one", "after-one");
        MutationLog.Mutation committed = mutation("before-two", "after-two");

        try(MutationLog log = open(logFile)) {
            log.prepare(prepared);
            log.prepare(committed);
            log.commit(committed);
        }

        List<String> recovery = new ArrayList<>();
        try(MutationLog log = open(logFile)) {
            log.recover((mutation, isCommitted) -> recovery.add(mutation.documentId() + ":" + isCommitted));
        }

        assertEquals(List.of(prepared.documentId() + ":false", committed.documentId() + ":true"), recovery);
    }

    @Test
    public void incompleteTailIsDiscardedWithoutInventingACommit() throws Exception {
        File logFile = temporaryFolder.newFile("records.wal");
        try(MutationLog log = open(logFile)) {
            log.prepare(mutation("old", "new"));
        }
        try(RandomAccessFile file = new RandomAccessFile(logFile, "rw")) {
            file.setLength(file.length() - 7);
        }

        List<MutationLog.Mutation> recovery = new ArrayList<>();
        try(MutationLog log = open(logFile)) {
            log.recover((mutation, committed) -> recovery.add(mutation));
        }

        assertTrue(recovery.isEmpty());
        assertEquals(MutationLog.FILE_HEADER_SIZE, logFile.length());
    }

    @Test
    public void checksumCorruptionBeforeTheTailFailsClosed() throws Exception {
        File logFile = temporaryFolder.newFile("records.wal");
        MutationLog.Mutation mutation = mutation("old", "new");
        try(MutationLog log = open(logFile)) {
            log.prepare(mutation);
            log.commit(mutation);
        }
        try(RandomAccessFile file = new RandomAccessFile(logFile, "rw")) {
            long payloadByte = MutationLog.FILE_HEADER_SIZE + Integer.BYTES * 2L + 5;
            file.seek(payloadByte);
            int original = file.read();
            file.seek(payloadByte);
            file.write(original ^ 0x40);
        }

        try(MutationLog log = open(logFile)) {
            assertThrows(DatastoreException.class, () -> log.recover((ignored, committed) -> {
            }));
        }
    }

    @Test
    public void checksumCorruptionInCompleteFinalFrameFailsClosed() throws Exception {
        File logFile = temporaryFolder.newFile("records.wal");
        try(MutationLog log = open(logFile)) {
            log.prepare(mutation("old", "new"));
        }
        try(RandomAccessFile file = new RandomAccessFile(logFile, "rw")) {
            long payloadByte = MutationLog.FILE_HEADER_SIZE + Integer.BYTES * 2L + 5;
            file.seek(payloadByte);
            int original = file.read();
            file.seek(payloadByte);
            file.write(original ^ 0x40);
        }

        try(MutationLog log = open(logFile)) {
            assertThrows(DatastoreException.class, () -> log.recover((ignored, committed) -> {
            }));
        }
    }

    @Test
    public void checkpointRetainsOnlyVersionedHeader() throws Exception {
        File logFile = temporaryFolder.newFile("records.wal");
        try(MutationLog log = open(logFile)) {
            MutationLog.Mutation mutation = mutation(null, "new");
            log.prepare(mutation);
            log.commit(mutation);
            assertTrue(logFile.length() > MutationLog.FILE_HEADER_SIZE);
            log.checkpoint();
        }
        assertEquals(MutationLog.FILE_HEADER_SIZE, logFile.length());
        try(RandomAccessFile file = new RandomAccessFile(logFile, "r")) {
            assertEquals(MutationLog.MAGIC, file.readInt());
            assertEquals(MutationLog.VERSION, file.readInt());
            assertFalse(file.getFilePointer() < file.length());
        }
    }

    @Test
    public void forceFailureLeavesRecoverablePreparedFrame() throws Exception {
        File logFile = temporaryFolder.newFile("force-failure.wal");
        AtomicBoolean failForce = new AtomicBoolean();
        MutationLog log = new MutationLog(logFile, point -> {
            if(failForce.get() && point == MutationLog.FaultPoint.BEFORE_FORCE) {
                throw new java.io.IOException("injected force failure");
            }
        });
        log.open();
        failForce.set(true);
        assertThrows(DatastoreException.class, () -> log.prepare(mutation("old", "new")));
        failForce.set(false);
        log.close();

        List<Boolean> committed = new ArrayList<>();
        try(MutationLog reopened = open(logFile)) {
            reopened.recover((mutation, isCommitted) -> committed.add(isCommitted));
        }
        assertEquals(List.of(false), committed);
    }

    @Test
    public void writeFailureBeforeFrameDoesNotCreateMutation() throws Exception {
        File logFile = temporaryFolder.newFile("write-failure.wal");
        AtomicBoolean failWrite = new AtomicBoolean();
        MutationLog log = new MutationLog(logFile, point -> {
            if(failWrite.get() && point == MutationLog.FaultPoint.BEFORE_WRITE) {
                throw new java.io.IOException("injected disk full");
            }
        });
        log.open();
        failWrite.set(true);
        assertThrows(DatastoreException.class, () -> log.prepare(mutation("old", "new")));
        failWrite.set(false);
        log.close();

        try(MutationLog reopened = open(logFile)) {
            List<MutationLog.Mutation> recovered = new ArrayList<>();
            reopened.recover((mutation, committed) -> recovered.add(mutation));
            assertTrue(recovered.isEmpty());
        }
    }

    private MutationLog open(File file) throws DatastoreException {
        MutationLog log = new MutationLog(file);
        log.open();
        return log;
    }

    private MutationLog.Mutation mutation(String before, String after) {
        return new MutationLog.Mutation(UUID.randomUUID(), UUID.randomUUID().toString(), before, after, 3, 10, 11);
    }
}
