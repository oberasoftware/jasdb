package com.oberasoftware.jasdb.writer.transactional;

import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.storage.RecordWriter;
import com.oberasoftware.jasdb.api.exceptions.DatastoreException;
import org.junit.Test;

import java.io.File;
import java.io.RandomAccessFile;
import java.util.Optional;

import static org.junit.Assert.assertThrows;

public class FSRecordWriterTest extends BaseRecordWriterTest {
    @Override
    protected RecordWriter createRecordWriter(File recordFile) throws JasDBStorageException {
        return new TransactionalRecordWriter(recordFile);
    }

    @Test
    public void oversizedUncompressedRecordIsRejectedBeforeWriting() throws Exception {
        File recordFile = new File(tmpDir, "oversized.pjs");
        FSWriter writer = new FSWriter(recordFile);
        writer.openWriter();
        try {
            String oversized = "x".repeat(64 * 1024 * 1024 + 1);
            assertThrows(DatastoreException.class, () -> writer.writeRecord(oversized, null));
            org.junit.Assert.assertEquals(0, writer.getSize());
        } finally {
            writer.closeWriter();
            recordFile.delete();
        }
    }

    @Test
    public void unknownPersistedRecordFlagIsRejected() throws Exception {
        File recordFile = new File(tmpDir, "unknown-flag.pjs");
        FSWriter writer = new FSWriter(recordFile);
        writer.openWriter();
        long pointer = writer.writeRecord("value", null);
        writer.closeWriter();
        try(RandomAccessFile file = new RandomAccessFile(recordFile, "rw")) {
            file.seek(pointer + Long.BYTES * 2L);
            file.writeInt(999);
        }
        writer = new FSWriter(recordFile);
        writer.openWriter();
        try {
            FSWriter openedWriter = writer;
            assertThrows(DatastoreException.class, () -> openedWriter.readRecord(() -> Optional.of(pointer)));
        } finally {
            writer.closeWriter();
            recordFile.delete();
        }
    }
}
