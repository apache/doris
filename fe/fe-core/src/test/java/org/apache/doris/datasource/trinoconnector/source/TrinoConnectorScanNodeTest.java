// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.datasource.trinoconnector.source;

import org.apache.doris.analysis.BinaryPredicate;
import org.apache.doris.analysis.BoolLiteral;
import org.apache.doris.analysis.CastExpr;
import org.apache.doris.analysis.CompoundPredicate;
import org.apache.doris.analysis.DateLiteral;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.IsNullPredicate;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.analysis.TableName;
import org.apache.doris.analysis.TryCastExpr;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.trinoconnector.TrinoConnectorExternalCatalog;
import org.apache.doris.datasource.trinoconnector.TrinoConnectorExternalTable;
import org.apache.doris.datasource.trinoconnector.TrinoSchemaCacheValue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import io.airlift.slice.Slices;
import io.trino.connector.ConnectorName;
import io.trino.spi.connector.CatalogHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.VarcharType;
import io.trino.testing.TestingSession;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

public class TrinoConnectorScanNodeTest {
    public interface HiveDateColumn extends ColumnHandle {
        String getName();
    }

    public interface HiveHandle extends ConnectorTableHandle {
        List<ColumnHandle> getPartitionColumns();

        Optional<Map<String, String>> getTableParameters();
    }


    @Test
    public void testLimitPushdownRequiresUnfilteredScan() {
        Assert.assertTrue(TrinoConnectorScanNode.shouldApplyLimit(10, false));
        Assert.assertFalse(TrinoConnectorScanNode.shouldApplyLimit(10, true));
        Assert.assertFalse(TrinoConnectorScanNode.shouldApplyLimit(0, false));
        Assert.assertFalse(TrinoConnectorScanNode.shouldApplyLimit(-1, false));
    }

    private final TrinoConnectorScanNode node = Mockito.mock(TrinoConnectorScanNode.class, Mockito.CALLS_REAL_METHODS);
    private final TrinoSchemaCacheValue schema = Mockito.mock(TrinoSchemaCacheValue.class);
    private final TrinoConnectorSource source = Mockito.mock(TrinoConnectorSource.class);
    private final ConnectorMetadata metadata = Mockito.mock(ConnectorMetadata.class);
    private final HiveHandle handle = Mockito.mock(HiveHandle.class);
    private final TrinoConnectorExternalCatalog catalog = Mockito.mock(TrinoConnectorExternalCatalog.class);
    private final HiveDateColumn dateKey = Mockito.mock(HiveDateColumn.class);
    private final ColumnHandle flag = Mockito.mock(ColumnHandle.class);
    private final ColumnHandle k = Mockito.mock(ColumnHandle.class);
    private final ColumnHandle partition = Mockito.mock(ColumnHandle.class);
    private final UnsupportedOperationException stop = new UnsupportedOperationException("reached split manager");
    private final SlotRef slot = new SlotRef(new TableName("t"), "k");
    private final SlotRef p = new SlotRef(new TableName("t"), "p");
    private final Expr local = new IsNullPredicate(new CastExpr(Type.STRING, slot, null), false);

    @Before
    public void setUp() throws Exception {
        TrinoConnectorExternalTable table = Mockito.mock(TrinoConnectorExternalTable.class);
        Connector connector = Mockito.mock(Connector.class);
        Mockito.when(dateKey.getName()).thenReturn("d");
        Mockito.when(source.getConnectorName()).thenReturn(new ConnectorName("postgresql"));
        Mockito.when(source.getTargetTable()).thenReturn(table);
        Mockito.when(source.getConnector()).thenReturn(connector);
        Mockito.when(source.getConnectorMetadata()).thenReturn(metadata);
        Mockito.when(source.getTrinoConnectorTableHandle()).thenReturn(handle);
        Mockito.when(source.getTrinoSession()).thenReturn(TestingSession.testSession());
        Mockito.when(source.getCatalogHandle()).thenReturn(CatalogHandle.createRootCatalogHandle(
                "test", new CatalogHandle.CatalogVersion("default")));
        Mockito.when(source.getSchema()).thenReturn(schema);
        Mockito.when(schema.getColumnHandleMap())
                .thenReturn(ImmutableMap.of("k", k, "p", partition, "d", dateKey, "flag", flag));
        Mockito.when(schema.getColumnMetadataMap())
                .thenReturn(ImmutableMap.of("k", new ColumnMetadata("k", IntegerType.INTEGER),
                        "p", new ColumnMetadata("p", VarcharType.VARCHAR),
                        "d", new ColumnMetadata("d", DateType.DATE),
                        "flag", new ColumnMetadata("flag", BooleanType.BOOLEAN)));
        Deencapsulation.setField(node, "source", source);
        Deencapsulation.setField(node, "desc", Mockito.mock(TupleDescriptor.class));
        Deencapsulation.setField(node, "limit", 10L);
        // Stop immediately after the real metadata pushdown calls, before split enumeration.
        Mockito.when(connector.getSplitManager()).thenThrow(stop);
    }

    private Constraint scan(Expr... expressions) {
        Mockito.clearInvocations(metadata);
        Deencapsulation.setField(node, "conjuncts", ImmutableList.copyOf(expressions));
        node.convertPredicate();
        Assert.assertSame(stop, Assert.assertThrows(UnsupportedOperationException.class, () -> node.getSplits(1)));
        ArgumentCaptor<Constraint> filter = ArgumentCaptor.forClass(Constraint.class);
        ConnectorTableHandle current = source.getTrinoConnectorTableHandle();
        Mockito.verify(metadata).applyFilter(Mockito.any(), Mockito.eq(current), filter.capture());
        Mockito.verify(metadata).beginQuery(Mockito.any());
        Mockito.verify(metadata).cleanupQuery(Mockito.any());
        if (expressions.length > 0) {
            Mockito.verify(metadata, Mockito.never()).applyLimit(Mockito.any(), Mockito.any(), Mockito.anyLong());
        }
        return filter.getValue();
    }

    @Test
    public void testScanKeepsOneSchemaAcrossRefresh() throws Exception {
        TupleDescriptor desc = Mockito.mock(TupleDescriptor.class);
        TrinoConnectorExternalTable table = Mockito.mock(TrinoConnectorExternalTable.class);
        SlotDescriptor projected = Mockito.mock(SlotDescriptor.class);
        Mockito.when(projected.getColumn()).thenReturn(new Column("p", Type.STRING));
        Mockito.when(desc.getSlots()).thenReturn(Lists.newArrayList(projected));
        Mockito.doReturn(table).when(desc).getTable();
        Mockito.doReturn(catalog).when(table).getCatalog();
        Connector connector = Mockito.mock(Connector.class);
        ConnectorSplitManager splits = Mockito.mock(ConnectorSplitManager.class);
        ConnectorTransactionHandle transaction = Mockito.mock(ConnectorTransactionHandle.class);
        CatalogHandle catalogHandle = source.getCatalogHandle();
        Mockito.when(catalog.getTrinoCatalogHandle()).thenReturn(catalogHandle);
        Mockito.when(catalog.getTrinoSession()).thenReturn(TestingSession.testSession());
        Mockito.when(catalog.getConnector()).thenReturn(connector);
        Mockito.when(catalog.getConnectorName()).thenReturn(new ConnectorName("hive"));
        Mockito.when(connector.getSplitManager()).thenReturn(splits);
        Mockito.when(splits.getSplits(Mockito.eq(transaction), Mockito.any(), Mockito.eq(handle),
                Mockito.any(), Mockito.any())).thenThrow(stop);
        Mockito.when(handle.getPartitionColumns()).thenReturn(ImmutableList.of(partition));
        TrinoSchemaCacheValue first = new TrinoSchemaCacheValue(ImmutableList.of(), metadata, Optional.of(handle),
                transaction, ImmutableMap.of("p", partition),
                ImmutableMap.of("p", new ColumnMetadata("p", VarcharType.VARCHAR)), ImmutableMap.of());
        // A refresh replaces the cache entry immediately after the first lookup.
        TrinoSchemaCacheValue refreshed = new TrinoSchemaCacheValue(ImmutableList.of(),
                Mockito.mock(ConnectorMetadata.class), Optional.of(Mockito.mock(HiveHandle.class)),
                Mockito.mock(ConnectorTransactionHandle.class), ImmutableMap.of("p", Mockito.mock(ColumnHandle.class)),
                ImmutableMap.of("p", new ColumnMetadata("p", IntegerType.INTEGER)), ImmutableMap.of());
        Mockito.when(table.getSchemaCacheValue()).thenReturn(Optional.of(first)).thenReturn(Optional.of(refreshed));
        Mockito.when(table.getSchemaForScan()).thenCallRealMethod();
        Mockito.when(table.getConnectorTableHandle()).thenCallRealMethod();
        Mockito.when(table.getConnectorMetadata()).thenCallRealMethod();
        Mockito.when(table.getConnectorTransactionHandle()).thenCallRealMethod();
        Mockito.when(table.getColumnHandleMap()).thenCallRealMethod();
        Mockito.when(table.getColumnMetadataMap()).thenCallRealMethod();
        TrinoConnectorSource pinned = new TrinoConnectorSource(desc);
        Deencapsulation.setField(node, "source", pinned);
        Deencapsulation.setField(node, "desc", desc);
        Expr key = new BinaryPredicate(BinaryPredicate.Operator.EQ, p, new StringLiteral("x"));
        Assert.assertEquals(TupleDomain.withColumnDomains(ImmutableMap.of(partition,
                Domain.singleValue(VarcharType.VARCHAR, Slices.utf8Slice("x")))), scan(key, local).getSummary());
        Mockito.verify(metadata).applyProjection(Mockito.any(), Mockito.eq(handle), Mockito.anyList(),
                Mockito.eq(first.getColumnHandleMap()));
        Mockito.verify(table).getSchemaCacheValue();
        Mockito.verify(table, Mockito.never()).getColumnHandleMap();
        Mockito.verify(table, Mockito.never()).getColumnMetadataMap();
        Mockito.verifyNoInteractions(refreshed.getConnectorMetadata());
        Mockito.verify(splits).getSplits(Mockito.eq(transaction), Mockito.any(), Mockito.eq(handle),
                Mockito.any(), Mockito.any());
    }

    @Test
    public void testScanPushdownCalls() throws Exception {
        Expr eq = new BinaryPredicate(BinaryPredicate.Operator.EQ, slot, new IntLiteral(1, Type.INT));
        Assert.assertTrue(scan(eq, local).getSummary().isAll());
        Mockito.verify(metadata, Mockito.never()).getTableMetadata(Mockito.any(), Mockito.any());
        Assert.assertFalse(scan(eq).getSummary().isAll());
        scan();
        Mockito.verify(metadata).applyLimit(Mockito.any(), Mockito.eq(handle), Mockito.eq(10L));
    }

    @Test
    public void testEmptyDomainSkipsFilterAndSplits() throws Exception {
        Expr eq = new BinaryPredicate(BinaryPredicate.Operator.EQ, slot, new IntLiteral(1, Type.INT));
        Expr ne = new BinaryPredicate(BinaryPredicate.Operator.NE, slot, new IntLiteral(1, Type.INT));
        Deencapsulation.setField(node, "conjuncts", ImmutableList.of(eq, ne));
        node.convertPredicate();
        Assert.assertTrue(node.getSplits(1).isEmpty());
        Mockito.verifyNoInteractions(metadata);
    }

    private void hivePartitionedBy(ColumnHandle... keys) {
        Mockito.when(source.getConnectorName()).thenReturn(new ConnectorName("hive"));
        Mockito.when(source.getCatalog()).thenReturn(catalog);
        Mockito.when(handle.getPartitionColumns()).thenReturn(ImmutableList.copyOf(keys));
        // Full table metadata may fail to parse unrelated SerDe properties, even on a Parquet table.
        Mockito.when(metadata.getTableMetadata(Mockito.any(), Mockito.eq(handle)))
                .thenThrow(new IllegalArgumentException("invalid quoteChar"));
    }

    @Test
    public void testHiveTryCastAndUnknownHandle() throws Exception {
        hivePartitionedBy(k);
        Expr key = new BinaryPredicate(BinaryPredicate.Operator.EQ, slot, new IntLiteral(7, Type.INT));
        Expr residual = new IsNullPredicate(new TryCastExpr(Type.INT, p, null), false);
        Assert.assertEquals(TupleDomain.withColumnDomains(ImmutableMap.of(k,
                Domain.singleValue(IntegerType.INTEGER, 7L))), scan(key, residual).getSummary());
        Mockito.when(source.getTrinoConnectorTableHandle()).thenReturn(Mockito.mock(ConnectorTableHandle.class));
        Assert.assertTrue(scan(key, residual).getSummary().isAll());
        Mockito.verify(metadata, Mockito.never()).getTableMetadata(Mockito.any(), Mockito.any());
    }

    @Test
    public void testProjectionSettingsStayWithTheSchemaAfterCatalogAlter() throws Exception {
        hivePartitionedBy(dateKey);
        Mockito.when(schema.getHivePartitionOptions())
                .thenReturn(ImmutableMap.of("hive.partition-projection-enabled", "true"));
        // ALTER CATALOG disabled projection after the scan captured its schema and transaction.
        Mockito.when(catalog.getHivePartitionOptions())
                .thenReturn(ImmutableMap.of("hive.partition-projection-enabled", "false"));
        Mockito.when(handle.getTableParameters()).thenReturn(Optional.of(ImmutableMap.of(
                "projection.enabled", "true", "projection.d.type", "date", "projection.d.format", "yyyy-dd-MM")));
        Expr key = new BinaryPredicate(BinaryPredicate.Operator.EQ, new SlotRef(new TableName("t"), "d"),
                new DateLiteral("2023-05-08", Type.DATEV2));
        Constraint mixed = scan(key, local);
        Assert.assertTrue(mixed.getSummary().isAll());
        Assert.assertTrue(mixed.predicate().get().test(ImmutableMap.of(dateKey,
                NullableValue.of(DateType.DATE, java.time.LocalDate.of(2023, 5, 8).toEpochDay()))));
        Mockito.verify(catalog, Mockito.never()).getHivePartitionOptions();
    }

    @Test
    public void testProjectedDateUsesPhysicalNameAndChecksHistoricalDate() throws Exception {
        hivePartitionedBy(dateKey);
        Mockito.when(dateKey.getName()).thenReturn("D");
        Mockito.when(schema.getHivePartitionOptions())
                .thenReturn(ImmutableMap.of("hive.partition-projection-enabled", "true"));
        Mockito.when(handle.getTableParameters()).thenReturn(Optional.of(ImmutableMap.of(
                "projection.enabled", "true", "projection.D.type", "injected", "projection.d.type", "date")));
        assertDatePartition("1970-01-01", 0L);
        Mockito.when(handle.getTableParameters()).thenReturn(Optional.of(ImmutableMap.of(
                "projection.enabled", "true", "projection.D.type", "date", "projection.D.format", "yyyy-MM-dd")));
        Expr historical = new BinaryPredicate(BinaryPredicate.Operator.EQ, new SlotRef(new TableName("t"), "d"),
                new DateLiteral("1582-10-04", Type.DATEV2));
        Constraint mixed = scan(historical, local);
        Assert.assertTrue(mixed.getSummary().isAll());
        Assert.assertTrue(mixed.predicate().get().test(ImmutableMap.of(dateKey,
                NullableValue.of(DateType.DATE, java.time.LocalDate.of(1582, 10, 4).toEpochDay()))));
    }

    @Test
    public void testIsoProjectionUsesFormatCalendar() throws Exception {
        TrinoConnectorPredicateConverter converter = new TrinoConnectorPredicateConverter(
                source.getSchema().getColumnHandleMap(), source.getSchema().getColumnMetadataMap());
        Map<String, String> projection = ImmutableMap.of("projection.d.type", "date",
                "projection.d.format", "yyyy-MM-dd");
        for (String date : ImmutableList.of("1969-12-31", "2024-01-01", "2567-01-01")) {
            Expr key = new BinaryPredicate(BinaryPredicate.Operator.EQ, new SlotRef(new TableName("t"), "d"),
                    new DateLiteral(date, Type.DATEV2));
            List<Expr> filters = ImmutableList.of(key, local);
            long day = java.time.LocalDate.parse(date).toEpochDay();
            Constraint ordinary = converter.hivePartitionConstraint(filters, ImmutableList.of(dateKey),
                    projection, false, false, Locale.US);
            Assert.assertEquals(TupleDomain.withColumnDomains(ImmutableMap.of(dateKey,
                    Domain.singleValue(DateType.DATE, day))), ordinary.getSummary());
            Constraint buddhist = converter.hivePartitionConstraint(filters, ImmutableList.of(dateKey),
                    projection, false, false, Locale.forLanguageTag("th-TH-u-ca-buddhist"));
            Assert.assertTrue(buddhist.getSummary().isAll());
            Assert.assertTrue(buddhist.predicate().get().test(ImmutableMap.of(dateKey,
                    NullableValue.of(DateType.DATE, day))));
            Assert.assertFalse(buddhist.predicate().get().test(ImmutableMap.of(dateKey,
                    NullableValue.of(DateType.DATE, java.time.LocalDate.parse(date).minusYears(543).toEpochDay()))));
        }
    }

    @Test
    public void testNegativeSubDayProjectionFiltersParsedDates() throws Exception {
        hivePartitionedBy(dateKey);
        Mockito.when(schema.getHivePartitionOptions())
                .thenReturn(ImmutableMap.of("hive.partition-projection-enabled", "true"));
        Mockito.when(handle.getTableParameters()).thenReturn(Optional.of(ImmutableMap.of(
                "projection.enabled", "true", "projection.d.type", "date", "projection.d.format", "yyyy-MM-dd",
                "projection.d.interval.unit", "hours")));
        Expr key = new BinaryPredicate(BinaryPredicate.Operator.EQ, new SlotRef(new TableName("t"), "d"),
                new DateLiteral("1969-12-31", Type.DATEV2));
        Constraint mixed = scan(key, local);
        Assert.assertTrue(mixed.getSummary().isAll());
        Assert.assertTrue(mixed.predicate().get().test(ImmutableMap.of(dateKey, NullableValue.of(DateType.DATE, -1L))));
        Assert.assertFalse(mixed.predicate().get().test(ImmutableMap.of(dateKey, NullableValue.of(DateType.DATE, 0L))));
    }

    @Test
    public void testHiveDateProjectionChecksParsedPartitionValues() throws Exception {
        hivePartitionedBy(dateKey, partition);
        Mockito.when(schema.getHivePartitionOptions())
                .thenReturn(ImmutableMap.of("hive.partition-projection-enabled", "true"));
        Mockito.when(handle.getTableParameters()).thenReturn(Optional.of(ImmutableMap.of(
                "projection.enabled", "true", "projection.d.type", "date", "projection.d.format", "yyyy-dd-MM",
                "projection.p.type", "injected")));
        Expr date = new BinaryPredicate(BinaryPredicate.Operator.EQ, new SlotRef(new TableName("t"), "d"),
                new DateLiteral("2023-05-08", Type.DATEV2));
        Expr key = new BinaryPredicate(BinaryPredicate.Operator.EQ, p, new StringLiteral("x"));
        Constraint mixed = scan(key, date, local);
        Assert.assertEquals(TupleDomain.withColumnDomains(ImmutableMap.of(partition,
                Domain.singleValue(VarcharType.VARCHAR, Slices.utf8Slice("x")))), mixed.getSummary());
        NullableValue x = NullableValue.of(VarcharType.VARCHAR, Slices.utf8Slice("x"));
        // The August 5 instant formats to "2023-05-08", which Hive reads as May 8.
        Assert.assertTrue(mixed.predicate().get().test(ImmutableMap.of(partition, x, dateKey,
                NullableValue.of(DateType.DATE, java.time.LocalDate.of(2023, 5, 8).toEpochDay()))));
        Assert.assertFalse(mixed.predicate().get().test(ImmutableMap.of(partition, x, dateKey,
                NullableValue.of(DateType.DATE, java.time.LocalDate.of(2023, 8, 5).toEpochDay()))));
    }

    @Test
    public void testHiveGlueProjectionBypassesGlueExpressions() throws Exception {
        hivePartitionedBy(partition);
        Expr key = new BinaryPredicate(BinaryPredicate.Operator.EQ, p, new StringLiteral("O'Brien"));
        Mockito.when(schema.getHivePartitionOptions())
                .thenReturn(ImmutableMap.of("hive.metastore", "Glue", "hive.partition-projection-enabled", "true"));
        Mockito.when(handle.getTableParameters()).thenReturn(Optional.of(ImmutableMap.of(
                "projection.enabled", "true", "projection.p.type", "injected")));
        Assert.assertEquals(TupleDomain.withColumnDomains(ImmutableMap.of(partition,
                Domain.singleValue(VarcharType.VARCHAR, Slices.utf8Slice("O'Brien")))),
                scan(key, local).getSummary());
        Mockito.when(handle.getTableParameters()).thenReturn(Optional.of(ImmutableMap.of(
                "projection.enabled", "true", "trino.partition_projection.ignore", "true")));
        Assert.assertTrue(scan(key, local).getSummary().isAll());
    }

    @Test
    public void testHiveGlueCanonicalBooleanStaysLocal() throws Exception {
        hivePartitionedBy(flag);
        Expr key = new BinaryPredicate(BinaryPredicate.Operator.EQ, new SlotRef(new TableName("t"), "flag"),
                new BoolLiteral(true));
        Mockito.when(schema.getHivePartitionOptions())
                .thenReturn(ImmutableMap.of("hive.metastore", "glue"));
        Assert.assertEquals(TupleDomain.withColumnDomains(ImmutableMap.of(flag,
                Domain.singleValue(BooleanType.BOOLEAN, true))), scan(key, local).getSummary());
        Mockito.when(schema.getHivePartitionOptions()).thenReturn(ImmutableMap.of(
                "hive.metastore", "glue", "hive.metastore.glue.assume-canonical-partition-keys", "true"));
        Assert.assertTrue(scan(key, local).getSummary().isAll());
    }

    @Test
    public void testHiveGlueKeepsUnrepresentableValuesLocal() throws Exception {
        hivePartitionedBy(partition, k);
        Expr quoted = new BinaryPredicate(BinaryPredicate.Operator.EQ, p, new StringLiteral("O'Brien"));
        Expr other = new BinaryPredicate(BinaryPredicate.Operator.EQ, slot, new IntLiteral(7, Type.INT));
        Assert.assertEquals(TupleDomain.withColumnDomains(ImmutableMap.of(partition,
                Domain.singleValue(VarcharType.VARCHAR, Slices.utf8Slice("O'Brien")))),
                scan(quoted, local).getSummary());
        Mockito.when(schema.getHivePartitionOptions())
                .thenReturn(ImmutableMap.of("hive.metastore", "glue"));
        Assert.assertTrue(scan(quoted, local).getSummary().isAll());
        for (String value : ImmutableList.of("a\0", "a\b", "a\032", "a\\b", "a\uffff")) {
            Expr invalid = new BinaryPredicate(BinaryPredicate.Operator.EQ, p, new StringLiteral(value));
            Assert.assertTrue(scan(invalid, local).getSummary().isAll());
        }
        Constraint mixed = scan(quoted, other, local);
        Assert.assertEquals(TupleDomain.withColumnDomains(ImmutableMap.of(k,
                Domain.singleValue(IntegerType.INTEGER, 7L))), mixed.getSummary());
        Assert.assertEquals(2, mixed.getPredicateColumns().get().size());
        NullableValue match = NullableValue.of(VarcharType.VARCHAR, Slices.utf8Slice("O'Brien"));
        NullableValue seven = NullableValue.of(IntegerType.INTEGER, 7L);
        Assert.assertTrue(mixed.predicate().get().test(ImmutableMap.of(partition, match, k, seven)));
        Assert.assertFalse(mixed.predicate().get().test(ImmutableMap.of(partition, match, k,
                NullableValue.of(IntegerType.INTEGER, 8L))));
        Assert.assertFalse(mixed.predicate().get().test(ImmutableMap.of(partition,
                NullableValue.asNull(VarcharType.VARCHAR), k, seven)));
        Expr simple = new BinaryPredicate(BinaryPredicate.Operator.EQ, p, new StringLiteral("x"));
        Assert.assertEquals(TupleDomain.withColumnDomains(ImmutableMap.of(partition,
                Domain.singleValue(VarcharType.VARCHAR, Slices.utf8Slice("x")))), scan(simple, local).getSummary());
    }

    @Test
    public void testHiveDatePartitionUsesTrinoEpochDays() throws Exception {
        hivePartitionedBy(dateKey);
        // Trino uses the proleptic Gregorian calendar, including the leap day in year zero.
        assertDatePartition("0000-01-01", -719528L);
        assertDatePartition("0000-02-28", -719470L);
        assertDatePartition("0000-03-01", -719468L);
        assertDatePartition("1970-01-01", 0L);
    }

    private void assertDatePartition(String date, long epochDay) throws Exception {
        Expr key = new BinaryPredicate(BinaryPredicate.Operator.EQ, new SlotRef(new TableName("t"), "d"),
                new DateLiteral(date, Type.DATEV2));
        TupleDomain<ColumnHandle> expected = TupleDomain.withColumnDomains(ImmutableMap.of(dateKey,
                Domain.singleValue(DateType.DATE, epochDay)));
        Assert.assertEquals(expected, scan(key, local).getSummary());
        Assert.assertEquals(expected, scan(key).getSummary());
    }

    @Test
    public void testHiveIntegerPartitionWithLocalFunction() throws Exception {
        hivePartitionedBy(k);
        Expr key = new BinaryPredicate(BinaryPredicate.Operator.EQ, slot, new IntLiteral(100000, Type.INT));
        Expr length = new FunctionCallExpr("length", ImmutableList.of(p));
        Expr filter = new BinaryPredicate(BinaryPredicate.Operator.EQ, length, new IntLiteral(1, Type.INT));
        Assert.assertEquals(TupleDomain.withColumnDomains(ImmutableMap.of(k,
                Domain.singleValue(IntegerType.INTEGER, 100000L))), scan(filter, key).getSummary());
    }

    @Test
    public void testHiveContradictoryPartitionEqualitiesSkipQuery() throws Exception {
        hivePartitionedBy(partition);
        Expr x = new BinaryPredicate(BinaryPredicate.Operator.EQ, p, new StringLiteral("x"));
        Expr y = new BinaryPredicate(BinaryPredicate.Operator.EQ, p, new StringLiteral("y"));
        Deencapsulation.setField(node, "conjuncts", ImmutableList.of(local, x, y));
        node.convertPredicate();
        Assert.assertTrue(node.getSplits(1).isEmpty());
        Mockito.verifyNoInteractions(metadata);
    }

    @Test
    public void testHiveRetainsOnlyIndependentPartitionEqualities() throws Exception {
        hivePartitionedBy(partition);
        Expr key = new BinaryPredicate(BinaryPredicate.Operator.EQ, p, new StringLiteral("x"));
        Expr other = new BinaryPredicate(BinaryPredicate.Operator.EQ, slot, new IntLiteral(1, Type.INT));
        TupleDomain<ColumnHandle> expected = TupleDomain.withColumnDomains(ImmutableMap.of(partition,
                Domain.singleValue(VarcharType.VARCHAR, Slices.utf8Slice("x"))));
        Assert.assertEquals(expected, scan(key, other, local).getSummary());
        Mockito.verify(metadata, Mockito.never()).getTableMetadata(Mockito.any(), Mockito.any());
        Assert.assertEquals(expected, scan(key, local).getSummary());
        Assert.assertEquals(expected, scan(new CompoundPredicate(CompoundPredicate.Operator.AND, local, key))
                .getSummary());
        Assert.assertTrue(scan(other, local).getSummary().isAll());
        Assert.assertTrue(scan(new CompoundPredicate(CompoundPredicate.Operator.OR, key, local)).getSummary().isAll());
        Assert.assertTrue(scan(new BinaryPredicate(BinaryPredicate.Operator.LT, p, new StringLiteral("z")), local)
                .getSummary().isAll());
        Assert.assertTrue(scan(new BinaryPredicate(BinaryPredicate.Operator.EQ, p, new IntLiteral(1, Type.INT)), local)
                .getSummary().isAll());
        Assert.assertEquals(expected, scan(key).getSummary());
        Mockito.verify(metadata, Mockito.never()).getTableMetadata(Mockito.any(), Mockito.any());
    }
}
