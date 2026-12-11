package com.oberasoftware.jasdb.core.index;

import com.oberasoftware.jasdb.api.index.Index;
import com.oberasoftware.jasdb.api.index.IndexIterator;
import com.oberasoftware.jasdb.api.index.IndexScanReport;
import com.oberasoftware.jasdb.api.index.IndexState;
import com.oberasoftware.jasdb.api.session.IndexableItem;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.index.keys.Key;
import com.oberasoftware.jasdb.api.index.keys.KeyFactory;
import com.oberasoftware.jasdb.api.index.keys.KeyInfo;
import com.oberasoftware.jasdb.core.index.keys.KeyUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashSet;
import java.util.Iterator;
import java.util.Set;

/**
 * @author Renze de Vries
 */
public class IndexScanner {
    private static final int REPORT_INTERVAL = 100000;
    private static final Logger LOG = LoggerFactory.getLogger(IndexScanner.class);

    public static IndexScanReport doIndexScan(Index index, KeyInfo keyInfo, Iterator<IndexableItem> indexableItems, boolean fullScan) throws JasDBStorageException {
        KeyFactory keyFactory = keyInfo.getKeyFactory();
        Set<Key> expectedKeys = new HashSet<>();

        int interval = 0;
        while(indexableItems.hasNext()) {
            IndexableItem indexableItem = indexableItems.next();

            if(KeyUtil.isAnyDataPresent(indexableItem, index)) {
                if(keyFactory.isMultiValueKey(indexableItem)) {
                    expectedKeys.addAll(keyFactory.createMultivalueKeys(indexableItem));
                } else {
                    expectedKeys.add(keyFactory.createKey(indexableItem));
                }
            }

            interval++;
            if(interval >= REPORT_INTERVAL) {
                LOG.info("Index scan progress index={} expectedCount={}", index, expectedKeys.size());
                interval = 0;
            }
        }

        int expectedCount = expectedKeys.size();
        int matchedItems = 0;
        boolean unexpectedKey = false;
        IndexIterator actualKeys = index.getIndexIterator();
        try {
            while(actualKeys.hasNext()) {
                Key actualKey = actualKeys.next();
                if(expectedKeys.remove(actualKey)) {
                    matchedItems++;
                } else {
                    unexpectedKey = true;
                    if(!fullScan) {
                        break;
                    }
                }
            }
        } finally {
            actualKeys.close();
        }

        IndexState state = !unexpectedKey && expectedKeys.isEmpty() ? IndexState.OK : IndexState.INVALID;
        LOG.info("Index scan completed index={} matchedCount={} expectedCount={} unexpectedKeys={}",
                index, matchedItems, expectedCount, unexpectedKey);
        int completeness = expectedCount == 0 ? (unexpectedKey ? 0 : 100) : (int) (((double) matchedItems / expectedCount) * 100);
        return new IndexScanReportImpl(state, System.currentTimeMillis(), completeness);
    }
}
