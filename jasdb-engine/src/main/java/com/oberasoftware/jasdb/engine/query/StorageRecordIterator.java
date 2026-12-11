/*
 * The JASDB software and code is Copyright protected 2011 and owned by Renze de Vries
 * 
 * All the code and design principals in the codebase are also Copyright 2011 
 * protected and owned Renze de Vries. Any unauthorized usage of the code or the 
 * design and principals as in this code is prohibited.
 */
package com.oberasoftware.jasdb.engine.query;

import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.exceptions.RuntimeJasDBException;
import com.oberasoftware.jasdb.api.session.Entity;
import com.oberasoftware.jasdb.api.session.query.QueryResult;
import com.oberasoftware.jasdb.api.storage.RecordIterator;
import com.oberasoftware.jasdb.api.storage.RecordResult;
import com.oberasoftware.jasdb.engine.BagOperationUtil;

import java.util.Iterator;
import java.util.NoSuchElementException;

public class StorageRecordIterator implements QueryResult {
	private RecordIterator recordIterator;
    private long size;
    private boolean closed;
	
	public StorageRecordIterator(long size, RecordIterator recordIterator) {
        this.size = size;
		this.recordIterator = recordIterator;
	}
	
	@Override
	public boolean hasNext() {
		return !closed && this.recordIterator.hasNext();
	}

	@Override
	public Entity next() {
		if(!hasNext()) {
			throw new NoSuchElementException("No more records are available");
		}
		RecordResult result = recordIterator.next();
        try {

            if(result.isRecordFound()) {
                return BagOperationUtil.toEntity(result.getStream());
            } else {
                throw new RuntimeJasDBException("Record iterator returned an unavailable record");
            }
        } catch(JasDBStorageException e) {
            throw new RuntimeJasDBException("Unable to deserialize record while iterating", e);
        }
	}

	@Override
	public void remove() {
		//nothing
	}

	public long size() {
		return size;
	}
	
	@Override
	public Iterator<Entity> iterator() {
		return this;
	}

    @Override
    public void close() {
        closed = true;
        recordIterator.close();
    }

    @Override
    public boolean isClosed() {
        return closed;
    }
}
