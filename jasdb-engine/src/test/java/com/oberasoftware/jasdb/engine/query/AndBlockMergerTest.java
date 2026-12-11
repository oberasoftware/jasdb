package com.oberasoftware.jasdb.engine.query;

import com.oberasoftware.jasdb.api.index.keys.Key;
import com.oberasoftware.jasdb.core.index.keys.StringKey;
import com.oberasoftware.jasdb.core.index.keys.UUIDKey;
import com.oberasoftware.jasdb.core.index.keys.keyinfo.KeyNameMapperImpl;
import com.oberasoftware.jasdb.core.index.query.IndexSearchResultIteratorImpl;
import com.oberasoftware.jasdb.engine.query.operators.mergers.AndBlockMerger;
import org.junit.Test;

import java.util.List;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class AndBlockMergerTest {
    @Test
    public void multipleAndResultsRetainCoveringPayloadFromEveryIndex() throws Exception {
        UUIDKey documentId = new UUIDKey(UUID.randomUUID());
        KeyNameMapperImpl firstMapper = mapper("first");
        KeyNameMapperImpl secondMapper = mapper("second");
        KeyNameMapperImpl thirdMapper = mapper("third");
        Key first = result(firstMapper, documentId, "first", "one");
        Key second = result(secondMapper, documentId, "second", "two");
        Key third = result(thirdMapper, documentId, "third", "three");

        var merged = new AndBlockMerger().mergeIterators(
                new IndexSearchResultIteratorImpl(List.of(first), firstMapper),
                new IndexSearchResultIteratorImpl(List.of(second), secondMapper),
                new IndexSearchResultIteratorImpl(List.of(third), thirdMapper));

        assertEquals(1, merged.size());
        Key key = merged.getKeys().getFirst();
        assertEquals("one", key.getKey(merged.getKeyNameMapper(), "first").getValue());
        assertEquals("two", key.getKey(merged.getKeyNameMapper(), "second").getValue());
        assertEquals("three", key.getKey(merged.getKeyNameMapper(), "third").getValue());
        assertTrue(secondMapper.isMapped("second"));
        assertTrue(thirdMapper.isMapped("third"));
    }

    @Test
    public void everyMatchedDocumentRetainsCoveringPayload() throws Exception {
        UUIDKey firstDocument = new UUIDKey(UUID.randomUUID());
        UUIDKey secondDocument = new UUIDKey(UUID.randomUUID());
        KeyNameMapperImpl firstMapper = mapper("first");
        KeyNameMapperImpl secondMapper = mapper("second");

        var merged = new AndBlockMerger().mergeIterators(
                new IndexSearchResultIteratorImpl(List.of(
                        result(firstMapper, firstDocument, "first", "one-a"),
                        result(firstMapper, secondDocument, "first", "one-b")), firstMapper),
                new IndexSearchResultIteratorImpl(List.of(
                        result(secondMapper, firstDocument, "second", "two-a"),
                        result(secondMapper, secondDocument, "second", "two-b")), secondMapper));

        assertEquals(2, merged.size());
        assertEquals("two-a", merged.getKeys().get(0)
                .getKey(merged.getKeyNameMapper(), "second").getValue());
        assertEquals("two-b", merged.getKeys().get(1)
                .getKey(merged.getKeyNameMapper(), "second").getValue());
    }

    private KeyNameMapperImpl mapper(String payload) {
        KeyNameMapperImpl mapper = new KeyNameMapperImpl();
        mapper.addMappedField("__ID");
        mapper.addMappedField(payload);
        mapper.setValueMarker(1);
        return mapper;
    }

    private Key result(KeyNameMapperImpl mapper, UUIDKey documentId, String field, String value) {
        return new StringKey("probe")
                .addKey(mapper, "__ID", documentId)
                .addKey(mapper, field, new StringKey(value));
    }
}
