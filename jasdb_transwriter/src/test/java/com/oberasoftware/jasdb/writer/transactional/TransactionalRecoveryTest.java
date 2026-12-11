package com.oberasoftware.jasdb.writer.transactional;

import com.oberasoftware.jasdb.api.storage.RecordResult;
import com.oberasoftware.jasdb.api.storage.RecordIterator;
import com.oberasoftware.jasdb.core.index.keys.UUIDKey;
import com.oberasoftware.jasdb.core.utils.RecordStreamUtil;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.util.Optional;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class TransactionalRecoveryTest {
    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void preparedMutationRestoresOldRevision() throws Exception {
        File records = new File(temporaryFolder.getRoot(), "records.pjs");
        UUIDKey id = new UUIDKey(UUID.randomUUID());
        write(records, id, "old");
        writeRecoveryFrames(records, id, "old", "new", false);

        TransactionalRecordWriter writer = open(records);
        try {
            assertEquals("old", contents(writer.readRecord(id)));
        } finally {
            writer.closeWriter();
        }
    }

    @Test
    public void committedMutationIsRedoneWhenPagesWereNotApplied() throws Exception {
        File records = new File(temporaryFolder.getRoot(), "records.pjs");
        UUIDKey id = new UUIDKey(UUID.randomUUID());
        write(records, id, "old");
        writeRecoveryFrames(records, id, "old", "new", true);

        TransactionalRecordWriter writer = open(records);
        try {
            assertEquals("new", contents(writer.readRecord(id)));
        } finally {
            writer.closeWriter();
        }

        writer = open(records);
        try {
            assertEquals("new", contents(writer.readRecord(id)));
            assertEquals(1, writer.getSize());
        } finally {
            writer.closeWriter();
        }
    }

    @Test
    public void preparedMutationRollsBackAlreadyAppliedPages() throws Exception {
        File records = new File(temporaryFolder.getRoot(), "records.pjs");
        UUIDKey id = new UUIDKey(UUID.randomUUID());
        write(records, id, "new");
        writeRecoveryFrames(records, id, "old", "new", false);

        TransactionalRecordWriter writer = open(records);
        try {
            assertEquals("old", contents(writer.readRecord(id)));
            assertEquals(1, writer.getSize());
        } finally {
            writer.closeWriter();
        }
    }

    @Test
    public void preparedInsertRemovesRecordWrittenBeforePrimaryIndexPublication() throws Exception {
        File records = new File(temporaryFolder.getRoot(), "records.pjs");
        UUIDKey id = new UUIDKey(UUID.randomUUID());
        FSWriter rawWriter = openRaw(records);
        try {
            rawWriter.writeRecord("new", null);
        } finally {
            rawWriter.closeWriter();
        }
        writeRecoveryFrames(records, id, null, "new", false);

        TransactionalRecordWriter writer = open(records);
        try {
            assertFalse(writer.readRecord(id).isRecordFound());
            assertEquals(0, writer.getSize());
            assertFalse(writer.readAllRecords().hasNext());
        } finally {
            writer.closeWriter();
        }
    }

    @Test
    public void preparedUpdateRestoresOldRevisionToPrimaryLookupAndRecordScan() throws Exception {
        File records = new File(temporaryFolder.getRoot(), "records.pjs");
        UUIDKey id = new UUIDKey(UUID.randomUUID());
        write(records, id, "old");

        long oldPointer;
        FSWriter rawWriter = openRaw(records);
        try {
            RecordIterator existing = rawWriter.readAllRecords();
            assertTrue(existing.hasNext());
            oldPointer = ((RecordResultImpl) existing.next()).getRecordPointer();
            rawWriter.updateRecord("new", () -> Optional.of(oldPointer), null);
        } finally {
            rawWriter.closeWriter();
        }
        writeRecoveryFrames(records, id, "old", "new", false);

        TransactionalRecordWriter writer = open(records);
        try {
            assertEquals("old", contents(writer.readRecord(id)));
            RecordIterator recovered = writer.readAllRecords();
            assertTrue(recovered.hasNext());
            assertEquals("old", contents(recovered.next()));
            assertFalse(recovered.hasNext());
            assertEquals(1, writer.getSize());
        } finally {
            writer.closeWriter();
        }
    }

    @Test
    public void bufferedWritesDeferDurabilityUntilFlushAndSurviveReopen() throws Exception {
        verifyWriteMode(false);
    }

    @Test
    public void synchronousWritesJournalEachMutation() throws Exception {
        verifyWriteMode(true);
    }

    private void verifyWriteMode(boolean synchronousWrites) throws Exception {
        File records = new File(temporaryFolder.getRoot(), "mode.pjs");
        UUIDKey id = new UUIDKey(UUID.randomUUID());
        TransactionalRecordWriter writer = new TransactionalRecordWriter(records, synchronousWrites);
        writer.openWriter();
        try {
            writer.writeRecord(id, RecordStreamUtil.toStream("new"));
            File journal = new File(records + ".wal");
            if(synchronousWrites) {
                assertTrue(journal.length() > MutationLog.FILE_HEADER_SIZE);
            } else {
                assertEquals(MutationLog.FILE_HEADER_SIZE, journal.length());
            }
            writer.flush();
            assertEquals(MutationLog.FILE_HEADER_SIZE, journal.length());
        } finally {
            writer.closeWriter();
        }
        writer = open(records);
        try {
            assertEquals("new", contents(writer.readRecord(id)));
        } finally {
            writer.closeWriter();
        }
    }

    private void write(File records, UUIDKey id, String value) throws Exception {
        TransactionalRecordWriter writer = open(records);
        try {
            writer.writeRecord(id, RecordStreamUtil.toStream(value));
        } finally {
            writer.closeWriter();
        }
    }

    private void writeRecoveryFrames(File records, UUIDKey id, String before, String after, boolean committed) throws Exception {
        MutationLog.Mutation mutation = new MutationLog.Mutation(UUID.randomUUID(), id.getValue(), before, after, 0, 1, 2);
        try(MutationLog log = new MutationLog(new File(records.toString() + ".wal"))) {
            log.open();
            log.prepare(mutation);
            if(committed) {
                log.commit(mutation);
            }
        }
    }

    private TransactionalRecordWriter open(File records) throws Exception {
        TransactionalRecordWriter writer = new TransactionalRecordWriter(records);
        writer.openWriter();
        return writer;
    }

    private FSWriter openRaw(File records) throws Exception {
        FSWriter writer = new FSWriter(records);
        writer.openWriter();
        return writer;
    }

    private String contents(RecordResult result) throws Exception {
        return RecordStreamUtil.toString(result);
    }
}
