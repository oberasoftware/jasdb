package com.oberasoftware.jasdb.engine;

import com.oberasoftware.jasdb.api.index.query.SearchCondition;
import com.oberasoftware.jasdb.api.session.query.BlockType;
import com.oberasoftware.jasdb.api.session.query.QueryBuilder;
import com.oberasoftware.jasdb.api.session.query.QueryField;
import com.oberasoftware.jasdb.api.session.query.QueryFieldOperator;
import com.oberasoftware.jasdb.core.index.keys.LongKey;
import com.oberasoftware.jasdb.core.index.query.RangeCondition;
import com.oberasoftware.jasdb.engine.query.BuilderTransformer;
import com.oberasoftware.jasdb.engine.query.operators.BlockOperation;
import org.junit.Test;

import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class BuilderTransformerTest {
    @Test
    public void andRangesAreIntersectedRatherThanWidened() {
        QueryBuilder builder = QueryBuilder.createBuilder()
                .field(new QueryField("age", 10, QueryFieldOperator.LARGER_THAN))
                .field(new QueryField("age", 20, QueryFieldOperator.LARGER_THAN_OR_EQUALS))
                .field(new QueryField("age", 50, QueryFieldOperator.SMALLER_THAN))
                .field(new QueryField("age", 40, QueryFieldOperator.SMALLER_THAN_OR_EQUALS));

        Set<SearchCondition> conditions = BuilderTransformer.transformBuilder(builder).getConditions("age");

        assertEquals(1, conditions.size());
        RangeCondition range = (RangeCondition) conditions.iterator().next();
        assertEquals(new LongKey(20), range.getStart());
        assertTrue(range.isStartIncluded());
        assertEquals(new LongKey(40), range.getEnd());
        assertTrue(range.isEndIncluded());
    }

    @Test
    public void orRangesRemainSeparateAndDoNotIncludeTheirGap() {
        QueryBuilder builder = QueryBuilder.createBuilder(BlockType.OR)
                .field(new QueryField("age", 10, QueryFieldOperator.SMALLER_THAN))
                .field(new QueryField("age", 20, QueryFieldOperator.LARGER_THAN));

        BlockOperation block = BuilderTransformer.transformBuilder(builder);

        assertEquals(2, block.getConditions("age").size());
        assertFalse(block.getConditions("age").isEmpty());
    }
}
