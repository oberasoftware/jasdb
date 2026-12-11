package com.oberasoftware.jasdb.writer.transactional;

import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.exceptions.RuntimeJasDBException;
import com.oberasoftware.jasdb.api.storage.RecordIterator;
import com.oberasoftware.jasdb.api.storage.RecordResult;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Optional;

/**
 * @author Renze de Vries
 */
public class RecordIteratorImpl implements RecordIterator {
    private Writer recordWriter;

    private long nextRecordPointer;
    private long startRecordPointer;

    private int limit;
    private long foundRecords = 0;

    private RecordResultImpl nextLoadedRecord;

    protected RecordIteratorImpl(Writer recordWriter, long startRecordPointer, int limit) {
        this.recordWriter = recordWriter;
        this.nextRecordPointer = startRecordPointer;
        this.limit = limit;
        this.startRecordPointer = startRecordPointer;
    }

    @Override
    public void close() {
        foundRecords = 0;
        nextRecordPointer = startRecordPointer;
        nextLoadedRecord = null;
    }

    @Override
    public Iterator<RecordResult> iterator() {
        return this;
    }

    @Override
    public boolean hasNext() {
        if(nextLoadedRecord == null && (limit == -1 || foundRecords < limit)) {
            loadNextRecord();
        }

        return nextLoadedRecord != null;
    }

    private void loadNextRecord() {
        try {
            if(nextRecordPointer >= recordWriter.getDiskSize()) {
                nextLoadedRecord = null;
                return;
            }
            RecordResultImpl foundRecord;
            do {
                if(nextRecordPointer >= recordWriter.getDiskSize()) {
                    nextLoadedRecord = null;
                    return;
                }
                foundRecord = recordWriter.readRecord(() -> Optional.of(nextRecordPointer));
                nextRecordPointer = nextRecordPointer + foundRecord.getRecordSize();
            } while(foundRecord.getRecordFlag() != RECORD_FLAG.ACTIVE && foundRecord.getRecordFlag() != RECORD_FLAG.EMPTY);

            if(foundRecord.getRecordFlag() == RECORD_FLAG.ACTIVE) {
                foundRecords++;
                nextLoadedRecord = foundRecord;
            } else {
                nextLoadedRecord = null;
            }
        } catch(JasDBStorageException e) {
            throw new RuntimeJasDBException("Unable to iterate record store", e);
        }

    }

    @Override
    public RecordResultImpl next() {
        if(!hasNext()) {
            throw new NoSuchElementException("No more records are available");
        }

        RecordResultImpl loadedRecord = nextLoadedRecord;
        nextLoadedRecord = null;
        return loadedRecord;
    }

    @Override
    public void reset() {
        this.nextRecordPointer = startRecordPointer;
        this.foundRecords = 0;
    }

    @Override
    public void remove() {
		/* not implemented */
    }

}
