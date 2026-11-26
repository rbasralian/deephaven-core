//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.indexer;

import io.deephaven.api.agg.Aggregation;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.liveness.LivenessScopeStack;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.*;
import io.deephaven.engine.table.impl.PrevTableTools;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.dataindex.AbstractDataIndex;
import io.deephaven.engine.table.impl.dataindex.TableBackedDataIndex;
import io.deephaven.engine.table.impl.select.FunctionalColumn;
import io.deephaven.engine.table.impl.select.FunctionalColumnLong;
import io.deephaven.engine.table.impl.sources.InMemoryColumnSource;
import io.deephaven.engine.table.vectors.ColumnVectors;
import io.deephaven.engine.testutil.ColumnInfo;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.generator.IntGenerator;
import io.deephaven.engine.testutil.generator.SetGenerator;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.util.SafeCloseable;
import org.jetbrains.annotations.NotNull;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;

import static io.deephaven.engine.testutil.TstUtils.*;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.stringCol;
import static org.junit.Assert.*;

/**
 * Tests that aggregations and the sort-by-first-row-key {@link DataIndexTransformer transform} do not read the
 * {@link RowSet RowSets} of a {@link DataIndex} that advertises {@link BasicDataIndex#hasRowSetSummaryColumns() row set
 * summary columns}, and that results are unchanged.
 */
@Category(OutOfBandTest.class)
public class TestDataIndexRowSetSummary extends RefreshingTableTestCase {

    private static final String FIRST = "FirstRowKey";
    private static final String LAST = "LastRowKey";
    private static final String SIZE = "RowSetSize";

    private static final int TIMEOUT_SECONDS = 10;

    private ExecutorService pool;
    private ControlledUpdateGraph updateGraph;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        final ExecutionContext executionContext = ExecutionContext.makeExecutionContext(true);
        final ThreadFactory threadFactory = runnable -> {
            final Thread thread = new Thread(() -> {
                try (final SafeCloseable ignored = executionContext.open()) {
                    runnable.run();
                }
            });
            thread.setDaemon(true);
            return thread;
        };
        pool = Executors.newFixedThreadPool(1, threadFactory);
        updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        pool.shutdown();
    }

    /**
     * A {@link DataIndex} backed by a {@link TableBackedDataIndex}. Optionally, it advertises row set summary columns
     * computed from the real row sets. The row set column it exposes counts every row set read through it.
     */
    private static final class SummaryDataIndex extends AbstractDataIndex {

        private final TableBackedDataIndex delegate;
        private final boolean advertiseSummary;
        private final AtomicLong rowSetReads = new AtomicLong();
        private Table table;

        private SummaryDataIndex(@NotNull final QueryTable source, final boolean advertiseSummary,
                @NotNull final String... keyColumnNames) {
            delegate = new TableBackedDataIndex(source, keyColumnNames);
            this.advertiseSummary = advertiseSummary;
            if (source.isRefreshing()) {
                manage(delegate);
            }
        }

        long rowSetReads() {
            return rowSetReads.get();
        }

        void resetRowSetReads() {
            rowSetReads.set(0);
        }

        @Override
        public synchronized @NotNull Table table(final DataIndexOptions options) {
            if (table != null) {
                return table;
            }
            try (final SafeCloseable ignored = isRefreshing() ? LivenessScopeStack.open() : null) {
                // The summary columns read the real row sets, which are not visible to the engine.
                final Table withSummary = delegate.table().updateView(List.of(
                        new FunctionalColumnLong<>(rowSetColumnName(), RowSet.class, FIRST, RowSet::firstRowKey),
                        new FunctionalColumnLong<>(rowSetColumnName(), RowSet.class, LAST, RowSet::lastRowKey),
                        new FunctionalColumnLong<>(rowSetColumnName(), RowSet.class, SIZE, RowSet::size)));
                // The row set column the engine sees counts its reads.
                final Table counting = withSummary.updateView(List.of(
                        new FunctionalColumn<>(rowSetColumnName(), RowSet.class, rowSetColumnName(), RowSet.class,
                                (final RowSet rowSet) -> {
                                    rowSetReads.incrementAndGet();
                                    return rowSet;
                                })));
                if (isRefreshing()) {
                    manage(counting);
                }
                table = counting;
            }
            return table;
        }

        @Override
        public String firstRowKeyColumnName() {
            return advertiseSummary ? FIRST : null;
        }

        @Override
        public String lastRowKeyColumnName() {
            return advertiseSummary ? LAST : null;
        }

        @Override
        public String rowSetSizeColumnName() {
            return advertiseSummary ? SIZE : null;
        }

        @Override
        public @NotNull RowKeyLookup rowKeyLookup(final DataIndexOptions options) {
            return delegate.rowKeyLookup(options);
        }

        @Override
        public @NotNull Map<ColumnSource<?>, String> keyColumnNamesByIndexedColumn() {
            return delegate.keyColumnNamesByIndexedColumn();
        }

        @Override
        public @NotNull List<String> keyColumnNames() {
            return delegate.keyColumnNames();
        }

        @Override
        public boolean tableIsCached() {
            return table != null;
        }

        @Override
        public boolean isRefreshing() {
            return delegate.isRefreshing();
        }

        @Override
        public boolean isValid() {
            return true;
        }
    }

    private static SummaryDataIndex index(@NotNull final Table table, final boolean advertiseSummary) {
        final SummaryDataIndex index = new SummaryDataIndex((QueryTable) table, advertiseSummary, "Sym");
        index.table(); // build now, on the test thread
        DataIndexer.of(table.getRowSet()).addDataIndex(index);
        return index;
    }

    private static QueryTable randomStaticTable(final long seed, final int size) {
        final ColumnInfo<?, ?>[] columnInfo = new ColumnInfo[] {
                new ColumnInfo<>(new SetGenerator<>("a", "b", "c", "d", "e", "f", "g"), "Sym"),
                new ColumnInfo<>(new IntGenerator(10, 100), "IntCol")};
        final QueryTable table = getTable(size, new Random(seed), columnInfo);
        table.setRefreshing(false);
        return table;
    }

    private static QueryTable addOnlyRefreshing(final QueryTable table) {
        return (QueryTable) table.withAttributes(Map.of(Table.ADD_ONLY_TABLE_ATTRIBUTE, true));
    }

    private static QueryTable initialRefreshingTable() {
        final int size = 50;
        final Random random = new Random(1);
        return testRefreshingTable(RowSetFactory.flat(size).toTracking(),
                stringCol("Sym", randomSyms(random, size)), intCol("IntCol", randomInts(random, size)));
    }

    private static String[] randomSyms(final Random random, final int count) {
        final String[] syms = new String[count];
        for (int ii = 0; ii < count; ++ii) {
            syms[ii] = "s" + random.nextInt(8);
        }
        return syms;
    }

    private static int[] randomInts(final Random random, final int count) {
        return random.ints(count, 0, 1000).toArray();
    }

    private static final List<UnaryOperator<Table>> NO_INPUT_AGGREGATIONS = List.of(
            t -> t.lastBy("Sym"),
            t -> t.firstBy("Sym"),
            t -> t.countBy("Count", "Sym"),
            t -> t.aggBy(List.of(Aggregation.AggFirst("F=IntCol"), Aggregation.AggLast("L=IntCol"),
                    Aggregation.AggCount("N")), "Sym"));

    private static void appendRandom(final QueryTable[] tables, final Random random, final long firstKey,
            final int count) {
        final String[] syms = randomSyms(random, count);
        final int[] ints = randomInts(random, count);
        for (final QueryTable table : tables) {
            final RowSet added = RowSetFactory.fromRange(firstKey, firstKey + count - 1);
            addToTable(table, added, stringCol("Sym", syms), intCol("IntCol", ints));
            table.notifyListeners(added.copy(), i(), i());
        }
    }

    @Test
    public void testStaticNoRowSetReads() {
        final QueryTable indexed = randomStaticTable(0, 1000);
        final QueryTable plain = randomStaticTable(0, 1000);
        final SummaryDataIndex index = index(indexed, true);

        for (final UnaryOperator<Table> aggregation : NO_INPUT_AGGREGATIONS) {
            index.resetRowSetReads();
            final Table result = aggregation.apply(indexed);
            assertEquals("aggregation " + NO_INPUT_AGGREGATIONS.indexOf(aggregation), 0, index.rowSetReads());
            assertTableEquals(aggregation.apply(plain), result);
        }
    }

    @Test
    public void testStaticWithoutSummaryReadsRowSets() {
        final QueryTable indexed = randomStaticTable(0, 1000);
        final QueryTable plain = randomStaticTable(0, 1000);
        final SummaryDataIndex index = index(indexed, false);

        for (final UnaryOperator<Table> aggregation : NO_INPUT_AGGREGATIONS) {
            index.resetRowSetReads();
            final Table result = aggregation.apply(indexed);
            assertTrue(index.rowSetReads() > 0);
            assertTableEquals(aggregation.apply(plain), result);
        }
    }

    @Test
    public void testStaticAggregationsNeedingInputsFallBack() {
        final QueryTable indexed = randomStaticTable(0, 1000);
        final QueryTable plain = randomStaticTable(0, 1000);
        final SummaryDataIndex index = index(indexed, true);

        final List<UnaryOperator<Table>> aggregations = List.of(
                t -> t.sumBy("Sym"),
                t -> t.aggBy(List.of(Aggregation.AggSum("S=IntCol"), Aggregation.AggLast("L=IntCol"),
                        Aggregation.AggCount("N")), "Sym"));
        for (final UnaryOperator<Table> aggregation : aggregations) {
            index.resetRowSetReads();
            final Table result = aggregation.apply(indexed);
            assertTrue(index.rowSetReads() > 0);
            assertTableEquals(aggregation.apply(plain), result);
        }
    }

    @Test
    public void testAddOnlyRefreshingRandomAppends() {
        final QueryTable indexedBase = initialRefreshingTable();
        final QueryTable plainBase = initialRefreshingTable();
        final QueryTable indexed = addOnlyRefreshing(indexedBase);
        final QueryTable plain = addOnlyRefreshing(plainBase);
        final SummaryDataIndex index = index(indexed, true);

        final Table[] results = new Table[NO_INPUT_AGGREGATIONS.size()];
        final Table[] expected = new Table[NO_INPUT_AGGREGATIONS.size()];
        index.resetRowSetReads();
        for (int ai = 0; ai < results.length; ++ai) {
            results[ai] = NO_INPUT_AGGREGATIONS.get(ai).apply(indexed);
            expected[ai] = NO_INPUT_AGGREGATIONS.get(ai).apply(plain);
        }
        assertEquals("row sets read during initialization", 0, index.rowSetReads());

        final Random random = new Random(42);
        long nextKey = 50;
        for (int step = 0; step < 100; ++step) {
            final long firstKey = nextKey;
            final int count = 1 + random.nextInt(20);
            nextKey += count;
            updateGraph.runWithinUnitTestCycle(
                    () -> appendRandom(new QueryTable[] {indexedBase, plainBase}, random, firstKey, count));
            for (int ai = 0; ai < results.length; ++ai) {
                assertTableEquals(expected[ai], results[ai]);
            }
        }
        // Aggregation updates are driven by the source table, never by the index's row sets.
        assertEquals(0, index.rowSetReads());
    }

    @Test
    public void testNonAddOnlyRefreshingFallsBackAndIsCorrect() {
        final QueryTable indexedBase = initialRefreshingTable();
        final QueryTable plainBase = initialRefreshingTable();
        final SummaryDataIndex index = index(indexedBase, true);

        index.resetRowSetReads();
        final Table result = indexedBase.lastBy("Sym");
        // FirstOrLastChunkedOperator needs the row sets for its own bookkeeping.
        assertTrue(index.rowSetReads() > 0);
        final Table expected = plainBase.lastBy("Sym");

        final Random random = new Random(7);
        long nextKey = 50;
        for (int step = 0; step < 20; ++step) {
            final long firstKey = nextKey;
            final int count = 1 + random.nextInt(20);
            nextKey += count;
            updateGraph.runWithinUnitTestCycle(
                    () -> appendRandom(new QueryTable[] {indexedBase, plainBase}, random, firstKey, count));
            assertTableEquals(expected, result);
        }
    }

    @Test
    public void testInitializationMidCycleUsesPrevValues() throws Exception {
        final QueryTable indexedBase = initialRefreshingTable();
        final QueryTable plainBase = initialRefreshingTable();
        final QueryTable indexed = addOnlyRefreshing(indexedBase);
        final QueryTable plain = addOnlyRefreshing(plainBase);
        final SummaryDataIndex index = index(indexed, true);

        final Random random = new Random(99);
        long nextKey = 50;
        for (final UnaryOperator<Table> aggregation : NO_INPUT_AGGREGATIONS) {
            final Table expectedBefore = updateGraph.exclusiveLock()
                    .computeLocked(() -> aggregation.apply(plain.silent()).select());
            final Table expectedLive = aggregation.apply(plain);

            final int count = 1 + random.nextInt(20);
            final long firstKey = nextKey;
            nextKey += count;
            final QueryTable[] bases = {indexedBase, plainBase};
            final String[] syms = randomSyms(random, count);
            final int[] ints = randomInts(random, count);

            updateGraph.startCycleForUnitTests(false);
            // The new rows are in the source's current values, but the cycle has not yet been notified.
            for (final QueryTable base : bases) {
                addToTable(base, RowSetFactory.fromRange(firstKey, firstKey + count - 1),
                        stringCol("Sym", syms), intCol("IntCol", ints));
            }

            index.resetRowSetReads();
            final Table result = pool.submit(() -> aggregation.apply(indexed)).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertEquals(0, index.rowSetReads());
            assertTableEquals(expectedBefore, PrevTableTools.prevTable(result));

            for (final QueryTable base : bases) {
                base.notifyListeners(RowSetFactory.fromRange(firstKey, firstKey + count - 1), i(), i());
            }
            updateGraph.markSourcesRefreshedForUnitTests();
            updateGraph.completeCycleForUnitTests();

            assertTableEquals(expectedLive, result);
        }
    }

    @Test
    public void testSortTransformReadsNoRowSets() {
        final QueryTable table = randomStaticTable(3, 500);
        final SummaryDataIndex index = index(table, true);

        final BasicDataIndex sorted = index.transform(DataIndexTransformer.builder().sortByFirstRowKey(true).build());
        assertTrue(sorted.hasRowSetSummaryColumns());
        assertEquals(FIRST, sorted.firstRowKeyColumnName());
        assertEquals(LAST, sorted.lastRowKeyColumnName());
        assertEquals(SIZE, sorted.rowSetSizeColumnName());

        index.resetRowSetReads();
        final Table sortedTable = sorted.table();
        final long[] firsts = ColumnVectors.ofLong(sortedTable, FIRST).toArray();
        assertEquals(0, index.rowSetReads());
        assertEquals(index.table().size(), firsts.length);
        for (int ii = 1; ii < firsts.length; ++ii) {
            assertTrue(firsts[ii - 1] < firsts[ii]);
        }
    }

    @Test
    public void testSortTransformWithoutSummaryReadsRowSets() {
        final QueryTable table = randomStaticTable(3, 500);
        final SummaryDataIndex index = index(table, false);

        final BasicDataIndex sorted = index.transform(DataIndexTransformer.builder().sortByFirstRowKey(true).build());
        assertFalse(sorted.hasRowSetSummaryColumns());
        assertNull(sorted.firstRowKeyColumnName());

        index.resetRowSetReads();
        sorted.table();
        assertTrue(index.rowSetReads() > 0);
    }

    @Test
    public void testIntersectAndInvertAdvertiseNoSummary() {
        final QueryTable table = randomStaticTable(3, 500);
        final SummaryDataIndex index = index(table, true);

        try (final RowSet rowSet = RowSetFactory.fromRange(0, 100)) {
            final BasicDataIndex intersected = index.transform(
                    DataIndexTransformer.builder().intersectRowSet(rowSet).build());
            final BasicDataIndex inverted = index.transform(
                    DataIndexTransformer.builder().invertRowSet(rowSet).build());
            final BasicDataIndex intersectedAndSorted = index.transform(
                    DataIndexTransformer.builder().intersectRowSet(rowSet).sortByFirstRowKey(true).build());
            for (final BasicDataIndex transformed : List.of(intersected, inverted, intersectedAndSorted)) {
                assertFalse(transformed.hasRowSetSummaryColumns());
                assertNull(transformed.firstRowKeyColumnName());
                assertNull(transformed.lastRowKeyColumnName());
                assertNull(transformed.rowSetSizeColumnName());
            }
        }
    }

    @Test
    public void testRemappedPassesSummaryThrough() {
        final QueryTable table = randomStaticTable(3, 500);
        final SummaryDataIndex index = index(table, true);

        final DataIndex remapped = index.remapKeyColumns(Map.of(table.getColumnSource("Sym"),
                InMemoryColumnSource.makeImmutableSource(String.class, null)));
        assertTrue(remapped.hasRowSetSummaryColumns());
        assertEquals(FIRST, remapped.firstRowKeyColumnName());
        assertEquals(LAST, remapped.lastRowKeyColumnName());
        assertEquals(SIZE, remapped.rowSetSizeColumnName());
    }

    @Test
    public void testDefaultIndexesAdvertiseNoSummary() {
        final QueryTable table = randomStaticTable(3, 100);
        final DataIndex index = DataIndexer.getOrCreateDataIndex(table, "Sym");
        assertFalse(index.hasRowSetSummaryColumns());
    }
}
