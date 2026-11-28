//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.by;

import io.deephaven.api.ColumnName;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.IntChunk;
import io.deephaven.chunk.LongChunk;
import io.deephaven.chunk.WritableBooleanChunk;
import io.deephaven.chunk.attributes.ChunkLengths;
import io.deephaven.chunk.attributes.ChunkPositions;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.chunkattributes.RowKeys;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.sources.LongArraySource;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.engine.util.TableTools;
import io.deephaven.util.QueryConstants;
import org.junit.Rule;
import org.junit.Test;

import java.util.List;
import java.util.Map;

import static io.deephaven.engine.testutil.TstUtils.addToTable;
import static io.deephaven.engine.testutil.TstUtils.i;
import static io.deephaven.engine.testutil.TstUtils.testRefreshingTable;
import static io.deephaven.engine.util.TableTools.col;
import static io.deephaven.engine.util.TableTools.intCol;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

/**
 * {@link AggregationProcessor#forRowKeyOperators}: a custom operator sees the row keys of each group, the result keeps
 * the initial keys in order, and records the row lookup.
 */
public class RowKeyOperatorAggregationTest {

    @Rule
    public final EngineCleanup base = new EngineCleanup();

    /** Counts the rows of each group, and sums their row keys. */
    private static class RowKeySum implements IterativeChunkedAggregationOperator {
        final LongArraySource count = new LongArraySource();
        final LongArraySource sum = new LongArraySource();

        private void add(final LongChunk<? extends RowKeys> rowKeys, final int start, final int length,
                final long destination) {
            long total = 0;
            for (int ii = start; ii < start + length; ++ii) {
                total += rowKeys.get(ii);
            }
            count.set(destination, orZero(count.getLong(destination)) + length);
            sum.set(destination, orZero(sum.getLong(destination)) + total);
        }

        private static long orZero(final long value) {
            return value == QueryConstants.NULL_LONG ? 0 : value;
        }

        @Override
        public void addChunk(final BucketedContext context, final Chunk<? extends Values> values,
                final LongChunk<? extends RowKeys> inputRowKeys, final IntChunk<RowKeys> destinations,
                final IntChunk<ChunkPositions> startPositions, final IntChunk<ChunkLengths> length,
                final WritableBooleanChunk<Values> stateModified) {
            for (int ii = 0; ii < startPositions.size(); ++ii) {
                add(inputRowKeys, startPositions.get(ii), length.get(ii), destinations.get(startPositions.get(ii)));
                stateModified.set(ii, true);
            }
        }

        @Override
        public boolean addChunk(final SingletonContext context, final int chunkSize,
                final Chunk<? extends Values> values, final LongChunk<? extends RowKeys> inputRowKeys,
                final long destination) {
            add(inputRowKeys, 0, chunkSize, destination);
            return true;
        }

        @Override
        public void removeChunk(final BucketedContext context, final Chunk<? extends Values> values,
                final LongChunk<? extends RowKeys> inputRowKeys, final IntChunk<RowKeys> destinations,
                final IntChunk<ChunkPositions> startPositions, final IntChunk<ChunkLengths> length,
                final WritableBooleanChunk<Values> stateModified) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean removeChunk(final SingletonContext context, final int chunkSize,
                final Chunk<? extends Values> values, final LongChunk<? extends RowKeys> inputRowKeys,
                final long destination) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void ensureCapacity(final long tableSize) {
            count.ensureCapacity(tableSize);
            sum.ensureCapacity(tableSize);
        }

        @Override
        public Map<String, ? extends ColumnSource<?>> getResultColumns() {
            return Map.of("Count", count, "Sum", sum);
        }

        @Override
        public void startTrackingPrevValues() {
            count.startTrackingPrevValues();
            sum.startTrackingPrevValues();
        }

        @Override
        public boolean requiresRowKeys() {
            return true;
        }
    }

    @Test
    public void operatorsSeeTheRowKeysOfEachGroupAndTheResultKeepsInitialKeysAndARowLookup() {
        final QueryTable input = testRefreshingTable(i(2, 4, 6).toTracking(),
                col("Sym", "a", "b", "a"), intCol("Size", 1, 2, 3));
        final Table initial = TableTools.newTable(col("Sym", "z", "a"));
        final RowKeySum[] operator = new RowKeySum[1];
        final QueryTable result = ExecutionContext.getContext().getUpdateGraph().sharedLock()
                .computeLocked(() -> ChunkedOperatorAggregationHelper.aggregation(
                        AggregationProcessor.forRowKeyOperators("RowKeySum",
                                table -> List.of(operator[0] = new RowKeySum())),
                        input, true, initial, ColumnName.from("Sym")));
        // the initial keys first, in order, kept though "z" has no rows; then "b" as it is found
        assertEquals(List.of("z", "a", "b"), keys(result));
        // a key with no rows was never touched
        assertEquals(0L, RowKeySum.orZero(result.getColumnSource("Count").getLong(0)));
        assertEquals(2L, result.getColumnSource("Count").getLong(1));
        assertEquals(8L, result.getColumnSource("Sum").getLong(1));
        assertEquals(4L, result.getColumnSource("Sum").getLong(2));
        final AggregationRowLookup lookup = AggregationProcessor.getRowLookup(result);
        assertEquals(0, lookup.get("z"));
        assertEquals(2, lookup.get("b"));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(input, i(8, 9), col("Sym", "z", "c"), intCol("Size", 4, 5));
            input.notifyListeners(i(8, 9), i(), i());
        });
        assertEquals(List.of("z", "a", "b", "c"), keys(result));
        assertEquals(1L, result.getColumnSource("Count").getLong(0));
        assertEquals(8L, result.getColumnSource("Sum").getLong(0));
        assertEquals(9L, result.getColumnSource("Sum").getLong(3));
        assertEquals(3, lookup.get("c"));
    }

    private static List<Object> keys(final Table table) {
        final ColumnSource<?> keys = table.getColumnSource("Sym");
        final List<Object> out = new java.util.ArrayList<>();
        try (final RowSet rows = table.getRowSet().copy()) {
            rows.forAllRowKeys(row -> out.add(keys.get(row)));
        }
        return out;
    }

    @Test
    public void operatorsMustRequireRowKeys() {
        final QueryTable input = testRefreshingTable(i(2).toTracking(), col("Sym", "a"));
        final IterativeChunkedAggregationOperator noRowKeys = new RowKeySum() {
            @Override
            public boolean requiresRowKeys() {
                return false;
            }
        };
        assertThrows(IllegalArgumentException.class, () -> ExecutionContext.getContext().getUpdateGraph()
                .sharedLock().computeLocked(() -> ChunkedOperatorAggregationHelper.aggregation(
                        AggregationProcessor.forRowKeyOperators("RowKeySum", table -> List.of(noRowKeys)),
                        input, true, null, ColumnName.from("Sym"))));
    }
}
