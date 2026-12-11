package com.oberasoftware.jasdb.core.index.btreeplus;

import com.oberasoftware.jasdb.api.session.IndexableItem;
import com.oberasoftware.jasdb.api.exceptions.ConfigurationException;
import com.oberasoftware.jasdb.api.exceptions.JasDBStorageException;
import com.oberasoftware.jasdb.api.index.IndexScanReport;
import com.oberasoftware.jasdb.api.index.IndexState;
import com.oberasoftware.jasdb.api.index.ScanIntent;
import com.oberasoftware.jasdb.core.index.keys.LongKey;
import com.oberasoftware.jasdb.api.index.keys.KeyInfo;
import com.oberasoftware.jasdb.core.index.keys.keyinfo.KeyInfoImpl;
import com.oberasoftware.jasdb.core.index.keys.types.LongKeyType;
import com.oberasoftware.jasdb.core.index.query.SimpleIndexField;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;

/**
 * @author Renze de Vries
 */
public class IndexScanRebuildTest extends IndexBaseTest {
    private Logger log = LoggerFactory.getLogger(IndexScanRebuildTest.class);

    @After
    public void tearDown() throws ConfigurationException {
        assertDelete(new File(tmpDir, "indexbag_field1.idx"));
    }

    @Before
    public void setup() {
        assertDelete(new File(tmpDir, "indexbag_field1.idx"));
    }

    @Test
    public void testIndexScan() throws JasDBStorageException {
        int testSize = 100000;
        String testField = "field1";
        List<IndexableItem> indexableItemList = new ArrayList<>(testSize);
        List<Integer> insertedKeys = new ArrayList<>(testSize);
        for(int i=0; i<testSize; i++) {
            indexableItemList.add(new MockIndexableItem(testField, i, i + 1000));
            insertedKeys.add(i);
        }

        KeyInfo keyInfo = new KeyInfoImpl(new SimpleIndexField("field1", new LongKeyType()), new SimpleIndexField("RECORD_POINTER", new LongKeyType()));
        BTreeIndex index = new BTreeIndex(new File(tmpDir, "indexbag_field1.idx"), keyInfo);
        IndexScanReport report = index.scan(ScanIntent.RESCAN, indexableItemList.iterator());
        assertEquals("Expected a 0% complete index", 0, report.getCompleteness());
        assertEquals("Expected invalid state", IndexState.INVALID, report.getState());

        long start = System.currentTimeMillis();
        index.rebuildIndex(indexableItemList.iterator());
        long end = System.currentTimeMillis();
        log.info("Completed index rebuild in {} ms.", (end - start));
        index.close();

        index = new BTreeIndex(new File(tmpDir, "indexbag_field1.idx"), keyInfo);
        try {
            start = System.currentTimeMillis();
            report = index.scan(ScanIntent.RESCAN, indexableItemList.iterator());
            end = System.currentTimeMillis();
            log.info("Completed index scan in: {} ms.", (end - start));
            assertEquals("Expected a 100% complete index", 100, report.getCompleteness());
            assertEquals("Expected ok state", IndexState.OK, report.getState());

            assertIndexKeysPresent(insertedKeys, index);
        } finally {
            index.close();
        }
    }

    @Test
    public void textIncompleteIndex() throws JasDBStorageException {
        int testSize = 100000;
        int initialFill = testSize / 4;
        String testField = "field1";
        List<IndexableItem> indexableItemList = new ArrayList<>(testSize);
        List<Integer> insertedKeys = new ArrayList<>(testSize);
        KeyInfo keyInfo = new KeyInfoImpl(new SimpleIndexField("field1", new LongKeyType()), new SimpleIndexField("RECORD_POINTER", new LongKeyType()));
        BTreeIndex index = new BTreeIndex(new File(tmpDir, "indexbag_field1.idx"), keyInfo);
        try {
            for(int i=0; i<testSize; i++) {
                indexableItemList.add(new MockIndexableItem(testField, i, i + 1000));
                insertedKeys.add(i);

                if(i < initialFill) {
                    index.insertIntoIndex(new LongKey(i).addKey(keyInfo.getKeyNameMapper(), "RECORD_POINTER", new LongKey(i + 1000)));
                }
            }
        } finally {
            index.close();
        }

        index = new BTreeIndex(new File(tmpDir, "indexbag_field1.idx"), keyInfo);
        try {
            IndexScanReport report = index.scan(ScanIntent.RESCAN, indexableItemList.iterator());
            assertEquals("Expected a 25% complete index", 25, report.getCompleteness());
            assertEquals("Expected invalid state", IndexState.INVALID, report.getState());
            long start = System.currentTimeMillis();
            index.rebuildIndex(indexableItemList.iterator());
            long end = System.currentTimeMillis();
            log.info("Completed index rebuild in {} ms.", (end - start));
        } finally {
            index.close();
        }

        index = new BTreeIndex(new File(tmpDir, "indexbag_field1.idx"), keyInfo);
        try {
            long start = System.currentTimeMillis();
            IndexScanReport report = index.scan(ScanIntent.RESCAN, indexableItemList.iterator());
            long end = System.currentTimeMillis();
            log.info("Completed index scan in: {} ms.", (end - start));
            assertEquals("Expected a 100% complete index", 100, report.getCompleteness());
            assertEquals("Expected ok state", IndexState.OK, report.getState());

            assertIndexKeysPresent(insertedKeys, index);
        } finally {
            index.close();
        }
    }

    @Test
    public void failedGenerationRebuildLeavesPreviousIndexQueryable() throws JasDBStorageException {
        String testField = "field1";
        KeyInfo keyInfo = new KeyInfoImpl(new SimpleIndexField(testField, new LongKeyType()),
                new SimpleIndexField("RECORD_POINTER", new LongKeyType()));
        BTreeIndex index = new BTreeIndex(new File(tmpDir, "indexbag_field1.idx"), keyInfo);
        try {
            index.insertIntoIndex(new LongKey(1).addKey(keyInfo.getKeyNameMapper(), "RECORD_POINTER", new LongKey(1001)));
            List<IndexableItem> invalidGeneration = List.of(
                    new MockIndexableItem(testField, 2, 1002),
                    new MockIndexableItem(testField, 2, 1003));

            assertThrows(JasDBStorageException.class, () -> index.rebuildIndex(invalidGeneration.iterator()));

            assertFalse(index.searchIndex(new com.oberasoftware.jasdb.core.index.query.EqualsCondition(new LongKey(1)),
                    com.oberasoftware.jasdb.api.index.Index.NO_SEARCH_LIMIT).isEmpty());
            assertEquals(IndexState.OK, index.getState());
        } finally {
            index.close();
        }
    }

    @Test
    public void rebuildPublishesFirstGenerationWhenNoLiveIndexExists() throws JasDBStorageException {
        String testField = "field1";
        KeyInfo keyInfo = new KeyInfoImpl(new SimpleIndexField(testField, new LongKeyType()),
                new SimpleIndexField("RECORD_POINTER", new LongKeyType()));
        File indexFile = new File(tmpDir, "indexbag_field1.idx");
        BTreeIndex index = new BTreeIndex(indexFile, keyInfo);
        try {
            index.rebuildIndex(List.<IndexableItem>of(new MockIndexableItem(testField, 7, 1007)).iterator());

            assertFalse(index.searchIndex(new com.oberasoftware.jasdb.core.index.query.EqualsCondition(new LongKey(7)),
                    com.oberasoftware.jasdb.api.index.Index.NO_SEARCH_LIMIT).isEmpty());
            assertEquals(IndexState.OK, index.getState());
        } finally {
            index.close();
        }
    }

    @Test
    public void corruptedVersionFiveHeaderIsRejected() throws Exception {
        File indexFile = new File(tmpDir, "indexbag_field1.idx");
        KeyInfo keyInfo = new KeyInfoImpl(new SimpleIndexField("field1", new LongKeyType()),
                new SimpleIndexField("RECORD_POINTER", new LongKeyType()));
        BTreeIndex index = new BTreeIndex(indexFile, keyInfo);
        index.insertIntoIndex(new LongKey(1).addKey(keyInfo.getKeyNameMapper(), "RECORD_POINTER", new LongKey(1001)));
        index.close();

        try(RandomAccessFile file = new RandomAccessFile(indexFile, "rw")) {
            long checksumPosition = 28L + 20L;
            file.seek(checksumPosition);
            int checksum = file.readInt();
            file.seek(checksumPosition);
            file.writeInt(checksum ^ 0x01010101);
        }

        BTreeIndex corrupted = new BTreeIndex(indexFile, keyInfo);
        assertThrows(JasDBStorageException.class, corrupted::openIndex);
    }

    @Test
    public void scanDetectsStaleKeysThatHaveNoBackingRecord() throws Exception {
        KeyInfo keyInfo = new KeyInfoImpl(new SimpleIndexField("field1", new LongKeyType()),
                new SimpleIndexField("RECORD_POINTER", new LongKeyType()));
        BTreeIndex index = new BTreeIndex(new File(tmpDir, "indexbag_field1.idx"), keyInfo);
        try {
            index.insertIntoIndex(new LongKey(99).addKey(keyInfo.getKeyNameMapper(), "RECORD_POINTER", new LongKey(1099)));

            IndexScanReport report = index.scan(ScanIntent.RESCAN, List.<IndexableItem>of().iterator());

            assertEquals(IndexState.INVALID, report.getState());
            assertEquals(0, report.getCompleteness());
        } finally {
            index.close();
        }
    }

    @Test
    public void versionFourHeaderRemainsReadableForInPlaceMigration() throws Exception {
        File indexFile = new File(tmpDir, "indexbag_field1.idx");
        KeyInfo keyInfo = new KeyInfoImpl(new SimpleIndexField("field1", new LongKeyType()),
                new SimpleIndexField("RECORD_POINTER", new LongKeyType()));
        BTreeIndex index = new BTreeIndex(indexFile, keyInfo);
        index.insertIntoIndex(new LongKey(7).addKey(keyInfo.getKeyNameMapper(), "RECORD_POINTER", new LongKey(1007)));
        index.close();

        try(RandomAccessFile file = new RandomAccessFile(indexFile, "rw")) {
            file.seek(28L + 4L);
            file.writeInt(4);
        }

        BTreeIndex legacy = new BTreeIndex(indexFile, keyInfo);
        try {
            assertFalse(legacy.searchIndex(new com.oberasoftware.jasdb.core.index.query.EqualsCondition(new LongKey(7)),
                    com.oberasoftware.jasdb.api.index.Index.NO_SEARCH_LIMIT).isEmpty());
        } finally {
            legacy.close();
        }
    }

    @Test
    public void validBackupGenerationIsRestoredWhenPublishedGenerationIsCorrupt() throws Exception {
        File indexFile = new File(tmpDir, "indexbag_field1.idx");
        File backupFile = new File(indexFile + ".backup");
        KeyInfo keyInfo = new KeyInfoImpl(new SimpleIndexField("field1", new LongKeyType()),
                new SimpleIndexField("RECORD_POINTER", new LongKeyType()));
        BTreeIndex index = new BTreeIndex(indexFile, keyInfo);
        index.insertIntoIndex(new LongKey(17).addKey(keyInfo.getKeyNameMapper(), "RECORD_POINTER", new LongKey(1017)));
        index.close();
        Files.copy(indexFile.toPath(), backupFile.toPath(), StandardCopyOption.REPLACE_EXISTING);

        try(RandomAccessFile file = new RandomAccessFile(indexFile, "rw")) {
            long checksumPosition = 28L + 20L;
            file.seek(checksumPosition);
            int checksum = file.readInt();
            file.seek(checksumPosition);
            file.writeInt(checksum ^ 0x01010101);
        }

        BTreeIndex recovered = new BTreeIndex(indexFile, keyInfo);
        try {
            assertFalse(recovered.searchIndex(new com.oberasoftware.jasdb.core.index.query.EqualsCondition(new LongKey(17)),
                    com.oberasoftware.jasdb.api.index.Index.NO_SEARCH_LIMIT).isEmpty());
        } finally {
            if(recovered.getState() == IndexState.OK) {
                recovered.close();
            }
        }
    }
}
