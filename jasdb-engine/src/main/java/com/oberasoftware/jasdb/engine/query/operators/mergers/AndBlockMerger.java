/*
 * The JASDB software and code is Copyright protected 2011 and owned by Renze de Vries
 * 
 * All the code and design principals in the codebase are also Copyright 2011 
 * protected and owned Renze de Vries. Any unauthorized usage of the code or the 
 * design and principals as in this code is prohibited.
 */
package com.oberasoftware.jasdb.engine.query.operators.mergers;

import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.index.keys.Key;
import com.oberasoftware.jasdb.core.index.keys.KeyUtil;
import com.oberasoftware.jasdb.api.index.keys.KeyNameMapper;
import com.oberasoftware.jasdb.api.index.query.IndexSearchResultIteratorCollection;
import com.oberasoftware.jasdb.core.index.query.IndexSearchResultIteratorImpl;
import com.oberasoftware.jasdb.engine.query.operators.BlockMerger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;

public class AndBlockMerger implements BlockMerger {

	@Override
	public boolean includeResult(boolean leftResultFound, boolean rightResultFound) {
		return leftResultFound && rightResultFound;
	}

    @Override
    public boolean continueEvaluation(boolean currentState) {
        return currentState;
    }

    @Override
	public IndexSearchResultIteratorCollection mergeIterators(IndexSearchResultIteratorCollection mergeInto, IndexSearchResultIteratorCollection... results)
            throws JasDBStorageException {
        List<Key> mergeIntoKeys = new LinkedList<>();
        for(Key mergeKey : mergeInto.getKeys()) {
            mergeIntoKeys.add(mergeKey.cloneKey(true));
        }

        KeyNameMapper sourceMapper = mergeInto.getKeyNameMapper();
        KeyNameMapper keyNameMapper = sourceMapper.clone();
        keyNameMapper.setValueMarker(sourceMapper.getValueMarker());

		for(IndexSearchResultIteratorCollection collection : results) {
			mergeCollection(collection, mergeIntoKeys, keyNameMapper);
		}
		
		return new IndexSearchResultIteratorImpl(mergeIntoKeys, keyNameMapper);
	}

	private void mergeCollection(IndexSearchResultIteratorCollection collection, List<Key> mergeIntoKeys, KeyNameMapper keyNameMapper)
            throws JasDBStorageException {
		Map<Key, Key> collectionKeys = new HashMap<>(mergeIntoKeys.size());
		for(Key collectionKey : collection) {
			collectionKeys.put(KeyUtil.getDocumentKey(collection.getKeyNameMapper(), collectionKey), collectionKey);
		}

        KeyNameMapper sourceNameMapper = collection.getKeyNameMapper();
        List<String> sourceFields = addSourceMappings(sourceNameMapper, keyNameMapper);

		for(Iterator<Key> mergeIterator = mergeIntoKeys.iterator(); mergeIterator.hasNext();) {
			Key key = mergeIterator.next();
            Key documentKey = KeyUtil.getDocumentKey(keyNameMapper, key);
            Key matchingKey = collectionKeys.get(documentKey);
            if(matchingKey == null) {
                mergeIterator.remove();
            } else {
                mergeKeys(key, matchingKey, sourceNameMapper, keyNameMapper, sourceFields);
            }
		}
	}

    private List<String> addSourceMappings(KeyNameMapper sourceNameMapper, KeyNameMapper targetNameMapper) {
        List<String> sourceFields = new ArrayList<>();
        for(int i = 0; i < sourceNameMapper.size(); i++) {
            String sourceField = sourceNameMapper.getFieldForIndex(i);
            if(!targetNameMapper.isMapped(sourceField)) {
                targetNameMapper.addMappedField(sourceField);
                sourceFields.add(sourceField);
            }
        }
        return sourceFields;
    }

    private void mergeKeys(Key mergeInto, Key mergeFrom, KeyNameMapper sourceNameMapper,
                           KeyNameMapper targetNameMapper, List<String> sourceFields) {
        for(String sourceField : sourceFields) {
            mergeInto.addKey(targetNameMapper, sourceField, mergeFrom.getKey(sourceNameMapper, sourceField));
        }
	}
}
