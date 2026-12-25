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

package org.apache.doris.datasource.iceberg;

import org.apache.doris.analysis.BinaryPredicate;
import org.apache.doris.analysis.BoolLiteral;
import org.apache.doris.analysis.CastExpr;
import org.apache.doris.analysis.CompoundPredicate;
import org.apache.doris.analysis.DateLiteral;
import org.apache.doris.analysis.DecimalLiteral;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.FloatLiteral;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.InPredicate;
import org.apache.doris.analysis.IntLiteral;
import org.apache.doris.analysis.LiteralExpr;
import org.apache.doris.analysis.NullLiteral;
import org.apache.doris.analysis.PartitionDesc;
import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MapType;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.StructField;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.ExternalUtil;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.datasource.iceberg.source.IcebergTableQueryInfo;
import org.apache.doris.datasource.metacache.CacheSpec;
import org.apache.doris.datasource.metacache.MetaCacheWeightUtils;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.datasource.property.metastore.HMSBaseProperties;
import org.apache.doris.datasource.property.storage.AbstractS3CompatibleProperties;
import org.apache.doris.datasource.property.storage.S3Properties;
import org.apache.doris.datasource.property.storage.StorageProperties;
import org.apache.doris.mtmv.MTMVRefreshContext;
import org.apache.doris.mtmv.MTMVRelatedTableIf;
import org.apache.doris.mtmv.MTMVSnapshotIdSnapshot;
import org.apache.doris.mtmv.MTMVSnapshotIf;
import org.apache.doris.nereids.exceptions.NotSupportedException;
import org.apache.doris.nereids.trees.expressions.literal.Result;
import org.apache.doris.nereids.types.VarBinaryType;
import org.apache.doris.nereids.util.DateUtils;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TExprOpcode;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import com.google.common.io.BaseEncoding;
import com.google.gson.reflect.TypeToken;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.MetricsModes;
import org.apache.iceberg.MetricsUtil;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionsTable;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SingleValueParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.expressions.ManifestEvaluator;
import org.apache.iceberg.expressions.Not;
import org.apache.iceberg.expressions.Or;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.expressions.Unbound;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.mapping.MappedField;
import org.apache.iceberg.mapping.MappedFields;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type.TypeID;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.TimestampType;
import org.apache.iceberg.util.LocationUtil;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.iceberg.util.StructProjection;
import org.apache.iceberg.view.View;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Month;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Iceberg utils
 */
public class IcebergUtils {
    private static final Logger LOG = LogManager.getLogger(IcebergUtils.class);
    private static ThreadLocal<Integer> columnIdThreadLocal = new ThreadLocal<Integer>() {
        @Override
        public Integer initialValue() {
            return 0;
        }
    };
    // https://iceberg.apache.org/spec/#schemas-and-data-types
    // All time and timestamp values are stored with microsecond precision
    private static final int ICEBERG_DATETIME_SCALE_MS = 6;
    private static final String PARQUET_NAME = "parquet";
    private static final String ORC_NAME = "orc";
    private static final String PARQUET_SHRED_VARIANTS = "write.parquet.shred-variants";

    public static final String TOTAL_RECORDS = "total-records";
    public static final String TOTAL_POSITION_DELETES = "total-position-deletes";
    public static final String TOTAL_EQUALITY_DELETES = "total-equality-deletes";

    /**
     * Selects the storage bindings Iceberg should consume together. Iceberg can configure only one
     * S3-compatible data plane, so a concrete provider such as OSS takes precedence over the generic
     * S3 fallback while unrelated storage bindings are preserved.
     */
    public static List<StorageProperties> selectEffectiveStorageProperties(
            List<StorageProperties> storagePropertiesList) {
        StorageProperties chosenS3 = chooseS3CompatibleStorage(storagePropertiesList);
        List<StorageProperties> selected = new ArrayList<>();
        for (StorageProperties storageProperties : storagePropertiesList) {
            if (!(storageProperties instanceof AbstractS3CompatibleProperties)
                    || storageProperties == chosenS3) {
                selected.add(storageProperties);
            }
        }
        return selected;
    }

    public static Map<StorageProperties.Type, StorageProperties> selectEffectiveStorageProperties(
            Map<StorageProperties.Type, StorageProperties> storagePropertiesMap) {
        List<StorageProperties> ordered = new ArrayList<>();
        for (StorageProperties.Type type : StorageProperties.Type.values()) {
            StorageProperties storageProperties = storagePropertiesMap.get(type);
            if (storageProperties != null) {
                ordered.add(storageProperties);
            }
        }

        Map<StorageProperties.Type, StorageProperties> selected = new EnumMap<>(StorageProperties.Type.class);
        for (StorageProperties storageProperties : selectEffectiveStorageProperties(ordered)) {
            selected.put(storageProperties.getType(), storageProperties);
        }
        return selected;
    }

    private static StorageProperties chooseS3CompatibleStorage(List<StorageProperties> storagePropertiesList) {
        StorageProperties fallback = null;
        for (StorageProperties storageProperties : storagePropertiesList) {
            if (storageProperties instanceof AbstractS3CompatibleProperties) {
                if (fallback == null) {
                    fallback = storageProperties;
                }
                if (!(storageProperties instanceof S3Properties)) {
                    return storageProperties;
                }
            }
        }
        return fallback;
    }

    // nickname in flink and spark
    public static final String WRITE_FORMAT = "write-format";
    public static final String COMPRESSION_CODEC = "compression-codec";

    // nickname in spark
    public static final String SPARK_SQL_COMPRESSION_CODEC = "spark.sql.iceberg.compression-codec";

    public static final long UNKNOWN_SNAPSHOT_ID = -1;  // means an empty table
    public static final long NEWEST_SCHEMA_ID = -1;

    public static final String YEAR = "year";
    public static final String MONTH = "month";
    public static final String DAY = "day";
    public static final String HOUR = "hour";
    public static final String IDENTITY = "identity";
    public static final int PARTITION_DATA_ID_START = 1000; // org.apache.iceberg.PartitionSpec

    public static final int ICEBERG_ROW_LINEAGE_MIN_VERSION = 3;
    public static final int ICEBERG_VARIANT_MIN_VERSION = 3;
    public static final String ICEBERG_ROW_ID_COL = "_row_id";
    public static final String ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL = "_last_updated_sequence_number";

    private static final Pattern SNAPSHOT_ID = Pattern.compile("\\d+");
    // Iceberg's committed_at value may include fractional seconds, so the time-travel parser must round-trip
    // that value while preserving compatibility with existing whole-second literals.
    private static final DateTimeFormatter TIME_TRAVEL_DATETIME_FORMAT = new DateTimeFormatterBuilder()
            .appendPattern("yyyy-MM-dd HH:mm:ss")
            .optionalStart()
            .appendFraction(ChronoField.NANO_OF_SECOND, 1, 9, true)
            .optionalEnd()
            .toFormatter();

    /**
     * Check whether a concrete Iceberg table generation can be used as an MTMV related table.
     *
     * <p>This method deliberately has no Doris-table-level cache. Callers that retain an Iceberg
     * {@link Table} across a catalog refresh must classify that exact generation instead of
     * reusing a result computed for another generation.
     */
    public static boolean isValidRelatedTable(Table table) {
        Set<String> allFields = Sets.newHashSet();
        for (PartitionSpec spec : table.specs().values()) {
            if (spec == null) {
                return false;
            }
            List<PartitionField> fields = spec.fields();
            if (fields.size() != 1) {
                return false;
            }
            PartitionField partitionField = fields.get(0);
            org.apache.iceberg.types.Type sourceType = spec.schema().findType(partitionField.sourceId());
            // Calendar boundaries and NULL sentinels can exceed the signed nanosecond domain.
            if (sourceType == null || sourceType.typeId() == TypeID.TIMESTAMP_NANO) {
                return false;
            }
            String transformName = partitionField.transform().toString();
            if (!YEAR.equals(transformName)
                    && !MONTH.equals(transformName)
                    && !DAY.equals(transformName)
                    && !HOUR.equals(transformName)) {
                return false;
            }
            allFields.add(table.schema().findColumnName(partitionField.sourceId()));
        }
        return allFields.size() == 1;
    }

    public static boolean hasIcebergCatalogFormatVersion(Map<String, String> catalogProperties) {
        return catalogProperties.containsKey(CatalogProperties.TABLE_OVERRIDE_PREFIX + TableProperties.FORMAT_VERSION)
                || catalogProperties.containsKey(CatalogProperties.TABLE_DEFAULT_PREFIX
                        + TableProperties.FORMAT_VERSION);
    }

    public static int getEffectiveIcebergFormatVersion(Map<String, String> tableProperties,
            Map<String, String> catalogProperties) {
        String formatVersion = catalogProperties.get(CatalogProperties.TABLE_OVERRIDE_PREFIX
                + TableProperties.FORMAT_VERSION);
        if (formatVersion == null) {
            formatVersion = tableProperties.get(TableProperties.FORMAT_VERSION);
            if (formatVersion == null) {
                formatVersion = catalogProperties.get(CatalogProperties.TABLE_DEFAULT_PREFIX
                        + TableProperties.FORMAT_VERSION);
            }
        }
        if (formatVersion == null) {
            return 2;
        }
        try {
            return Integer.parseInt(formatVersion);
        } catch (NumberFormatException ignored) {
            return 2;
        }
    }

    public static Expression convertToIcebergExpr(Expr expr, Schema schema, Set<Integer> unsafeNanosFields) {
        // Drop the whole unsafe conjunct before conversion, including under NOT: negating a
        // partially widened operand would incorrectly prune matching files.
        return IcebergTimestampUtils.referencesUnsafe(expr, schema, unsafeNanosFields)
                ? null : convertToIcebergExpr(expr, schema);
    }

    public static Expression convertToIcebergExpr(Expr expr, Schema schema) {
        return convertToIcebergExpr(expr, schema, false);
    }

    private static Expression convertToIcebergExpr(Expr expr, Schema schema, boolean requireExact) {
        if (expr == null) {
            return null;
        }

        Expression expression = null;
        // BoolLiteral
        if (expr instanceof BoolLiteral) {
            BoolLiteral boolLiteral = (BoolLiteral) expr;
            boolean value = boolLiteral.getValue();
            if (value) {
                expression = Expressions.alwaysTrue();
            } else {
                expression = Expressions.alwaysFalse();
            }
        } else if (expr instanceof CompoundPredicate) {
            CompoundPredicate compoundPredicate = (CompoundPredicate) expr;
            switch (compoundPredicate.getOp()) {
                case AND: {
                    Expression left = convertToIcebergExpr(compoundPredicate.getChild(0), schema, requireExact);
                    Expression right = convertToIcebergExpr(compoundPredicate.getChild(1), schema, requireExact);
                    if (left != null && right != null) {
                        expression = Expressions.and(left, right);
                    } else if (requireExact) {
                        return null;
                    } else if (left != null) {
                        return left;
                    } else if (right != null) {
                        return right;
                    }
                    break;
                }
                case OR: {
                    Expression left = convertToIcebergExpr(compoundPredicate.getChild(0), schema, requireExact);
                    Expression right = convertToIcebergExpr(compoundPredicate.getChild(1), schema, requireExact);
                    if (left != null && right != null) {
                        expression = Expressions.or(left, right);
                    }
                    break;
                }
                case NOT: {
                    // Negation must never invert a widened operand after a nanos conversion fails.
                    Expression child = convertToIcebergExpr(compoundPredicate.getChild(0), schema, true);
                    if (child != null) {
                        expression = Expressions.not(child);
                    }
                    break;
                }
                default:
                    return null;
            }
        } else if (expr instanceof BinaryPredicate) {
            TExprOpcode opCode = expr.getOpcode();
            switch (opCode) {
                case EQ:
                case NE:
                case GE:
                case GT:
                case LE:
                case LT:
                case EQ_FOR_NULL:
                    BinaryPredicate eq = (BinaryPredicate) expr;
                    SlotRef slotRef = convertDorisExprToSlotRef(eq.getChild(0), schema);
                    LiteralExpr literalExpr = null;
                    if (slotRef == null && eq.getChild(0).isLiteral()) {
                        // Swapping operands without reversing the inequality discards matching files.
                        if (opCode != TExprOpcode.EQ && opCode != TExprOpcode.NE
                                && opCode != TExprOpcode.EQ_FOR_NULL) {
                            return null;
                        }
                        literalExpr = (LiteralExpr) eq.getChild(0);
                        slotRef = convertDorisExprToSlotRef(eq.getChild(1), schema);
                    } else if (eq.getChild(1).isLiteral()) {
                        literalExpr = (LiteralExpr) eq.getChild(1);
                    }
                    if (slotRef == null || literalExpr == null) {
                        return null;
                    }
                    String colName = slotRef.getColumnName();
                    Types.NestedField nestedField = getPushdownField(schema, colName);
                    if (nestedField == null) {
                        return null;
                    }
                    colName = nestedField.name();
                    Object value = pruningLiteral(nestedField, literalExpr);
                    if (value == null) {
                        if (opCode == TExprOpcode.EQ_FOR_NULL && literalExpr instanceof NullLiteral) {
                            expression = Expressions.isNull(colName);
                        } else {
                            return null;
                        }
                    } else if (isFloatingField(nestedField)) {
                        expression = floatingComparison(colName, opCode, (Number) value);
                    } else {
                        switch (opCode) {
                            case EQ:
                            case EQ_FOR_NULL:
                                expression = Expressions.equal(colName, value);
                                break;
                            case NE:
                                expression = Expressions.not(Expressions.equal(colName, value));
                                break;
                            case GE:
                                expression = Expressions.greaterThanOrEqual(colName, value);
                                break;
                            case GT:
                                expression = Expressions.greaterThan(colName, value);
                                break;
                            case LE:
                                expression = Expressions.lessThanOrEqual(colName, value);
                                break;
                            case LT:
                                expression = Expressions.lessThan(colName, value);
                                break;
                            default:
                                return null;
                        }
                    }
                    break;
                default:
                    return null;
            }
        } else if (expr instanceof InPredicate) {
            // InPredicate, only support a in (1,2,3)
            InPredicate inExpr = (InPredicate) expr;
            SlotRef slotRef = convertDorisExprToSlotRef(inExpr.getChild(0), schema);
            if (slotRef == null) {
                return null;
            }
            String colName = slotRef.getColumnName();
            Types.NestedField nestedField = getPushdownField(schema, colName);
            if (nestedField == null) {
                return null;
            }
            colName = nestedField.name();
            List<Object> valueList = new ArrayList<>();
            for (int i = 1; i < inExpr.getChildren().size(); ++i) {
                if (!(inExpr.getChild(i) instanceof LiteralExpr)) {
                    return null;
                }
                LiteralExpr literalExpr = (LiteralExpr) inExpr.getChild(i);
                Object value = pruningLiteral(nestedField, literalExpr);
                if (value == null) {
                    return null;
                }
                if (isFloatingField(nestedField) && ((Number) value).doubleValue() == 0.0d) {
                    // IN uses Iceberg's total order, while both signs match a Doris zero.
                    valueList.add(-0.0d);
                    valueList.add(0.0d);
                } else {
                    valueList.add(value);
                }
            }
            if (inExpr.isNotIn()) {
                // not in
                expression = Expressions.notIn(colName, valueList);
            } else {
                // in
                expression = Expressions.in(colName, valueList);
            }
            if (isFloatingField(nestedField)) {
                expression = withNanSemantics(colName, expression, inExpr.isNotIn());
            }
        }

        return checkConversion(expression, schema, requireExact);
    }

    private static boolean isFloatingField(Types.NestedField field) {
        return field.type().typeId() == TypeID.FLOAT || field.type().typeId() == TypeID.DOUBLE;
    }

    private static Object pruningLiteral(Types.NestedField field, LiteralExpr literal) {
        // Multiple exact decimals can round to one floating literal. A decimal bound is unsafe.
        if (field.type().typeId() == TypeID.DECIMAL && literal instanceof FloatLiteral) {
            return null;
        }
        Object value = extractDorisLiteral(field.type(), literal);
        // Iceberg rejects a NaN literal. Keep the complete predicate for row evaluation.
        if (isFloatingField(field) && (!(value instanceof Number)
                || Double.isNaN(((Number) value).doubleValue()))) {
            return null;
        }
        return value;
    }

    private static Expression withNanSemantics(String name, Expression predicate, boolean matchesNan) {
        // Bounds omit NaNs. Keep the complementary guard too, since Iceberg can rewrite NOT.
        return matchesNan ? Expressions.or(predicate, Expressions.isNaN(name))
                : Expressions.and(predicate, Expressions.notNaN(name));
    }

    private static Expression floatingComparison(String name, TExprOpcode op, Number value) {
        // Iceberg orders -0.0 before +0.0. Pick the inclusive or exclusive endpoint accordingly.
        boolean zero = value.doubleValue() == 0.0d;
        switch (op) {
            case EQ:
            case EQ_FOR_NULL:
            case NE:
                Expression equality = zero ? Expressions.in(name, -0.0d, 0.0d) : Expressions.equal(name, value);
                return withNanSemantics(name, op == TExprOpcode.NE ? Expressions.not(equality) : equality,
                        op == TExprOpcode.NE);
            case GT:
                return withNanSemantics(name, Expressions.greaterThan(name, zero ? 0.0d : value), true);
            case GE:
                return withNanSemantics(name, Expressions.greaterThanOrEqual(name, zero ? -0.0d : value), true);
            case LT:
                return withNanSemantics(name, Expressions.lessThan(name, zero ? -0.0d : value), false);
            case LE:
                return withNanSemantics(name, Expressions.lessThanOrEqual(name, zero ? 0.0d : value), false);
            default:
                return null;
        }
    }

    private static Types.NestedField getPushdownField(Schema schema, String colName) {
        if (ICEBERG_ROW_ID_COL.equalsIgnoreCase(colName)
                || ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL.equalsIgnoreCase(colName)) {
            return null;
        }
        return schema.caseInsensitiveFindField(colName);
    }

    static Expression checkConversion(Expression expression, Schema schema, boolean requireExact) {
        if (expression == null) {
            return null;
        }
        switch (expression.op()) {
            case AND: {
                And andExpr = (And) expression;
                Expression left = checkConversion(andExpr.left(), schema, requireExact);
                Expression right = checkConversion(andExpr.right(), schema, requireExact);
                if (left != null && right != null) {
                    return andExpr;
                } else if (requireExact) {
                    return null;
                } else if (left != null) {
                    return left;
                } else if (right != null) {
                    return right;
                } else {
                    return null;
                }
            }
            case OR: {
                Or orExpr = (Or) expression;
                Expression left = checkConversion(orExpr.left(), schema, requireExact);
                Expression right = checkConversion(orExpr.right(), schema, requireExact);
                if (left == null || right == null) {
                    return null;
                } else {
                    return orExpr;
                }
            }
            case NOT: {
                Not notExpr = (Not) expression;
                Expression child = checkConversion(notExpr.child(), schema, true);
                if (child == null) {
                    return null;
                } else {
                    return notExpr;
                }
            }
            case TRUE:
            case FALSE:
                return expression;
            default:
                if (!(expression instanceof Unbound)) {
                    return null;
                }
                try {
                    ((Unbound<?, ?>) expression).bind(schema.asStruct(), true);
                    return expression;
                } catch (Exception e) {
                    LOG.debug("Failed to check expression: {}", e.getMessage());
                    return null;
                }
        }
    }

    public static Object extractDorisLiteral(org.apache.iceberg.types.Type icebergType, Expr expr) {
        if (icebergType.typeId() == TypeID.UUID) {
            // UUID file bounds may use a different order from Iceberg's evaluator, even for equality.
            // Keep value predicates as Doris residuals; null-count predicates are still safe.
            return null;
        }
        if (icebergType.typeId() == TypeID.TIMESTAMP_NANO) {
            if (expr instanceof NullLiteral || ((Types.TimestampNanoType) icebergType).shouldAdjustToUTC()) {
                return null;
            }
            try {
                // Iceberg treats raw Long literals as micros; preserve the unit explicitly.
                return Expressions.nanos(IcebergTimestampUtils.parseNanos(expr.getStringValue(), ZoneOffset.UTC));
            } catch (IllegalArgumentException | ArithmeticException | java.time.DateTimeException
                    | org.apache.doris.nereids.exceptions.AnalysisException e) {
                return null;
            }
        }
        TypeID icebergTypeID = icebergType.typeId();
        if (expr instanceof BoolLiteral) {
            BoolLiteral boolLiteral = (BoolLiteral) expr;
            switch (icebergTypeID) {
                case BOOLEAN:
                    return boolLiteral.getValue();
                case STRING:
                    return boolLiteral.getStringValue();
                default:
                    return null;
            }
        } else if (expr instanceof DateLiteral) {
            DateLiteral dateLiteral = (DateLiteral) expr;
            switch (icebergTypeID) {
                case STRING:
                case DATE:
                    return dateLiteral.getStringValue();
                case TIMESTAMP:
                    // TIMESTAMPTZ literals already contain UTC fields after planner coercion.
                    // Applying the session zone again changes the pushed predicate's instant.
                    if (((Types.TimestampType) icebergType).shouldAdjustToUTC()
                            && !dateLiteral.getType().isTimeStampTz()) {
                        return dateLiteral.getUnixTimestampWithMicroseconds(TimeUtils.getTimeZone());
                    } else {
                        return dateLiteral.getUnixTimestampWithMicroseconds(TimeUtils.getUTCTimeZone());
                    }
                default:
                    return null;
            }
        } else if (expr instanceof DecimalLiteral) {
            DecimalLiteral decimalLiteral = (DecimalLiteral) expr;
            switch (icebergTypeID) {
                case DECIMAL:
                    return decimalLiteral.getValue();
                case STRING:
                    return decimalLiteral.getStringValue();
                case DOUBLE:
                    return decimalLiteral.getDoubleValue();
                default:
                    return null;
            }
        } else if (expr instanceof FloatLiteral) {
            FloatLiteral floatLiteral = (FloatLiteral) expr;
            if (floatLiteral.getType() == Type.FLOAT) {
                switch (icebergTypeID) {
                    case FLOAT:
                    case DOUBLE:
                    case DECIMAL:
                        return floatLiteral.getValue();
                    default:
                        return null;
                }
            } else {
                switch (icebergTypeID) {
                    case DOUBLE:
                    case DECIMAL:
                        return floatLiteral.getValue();
                    default:
                        return null;
                }
            }
        } else if (expr instanceof IntLiteral) {
            IntLiteral intLiteral = (IntLiteral) expr;
            Type type = intLiteral.getType();
            if (type.isInteger32Type()) {
                switch (icebergTypeID) {
                    case INTEGER:
                    case LONG:
                    case FLOAT:
                    case DOUBLE:
                    case DATE:
                    case DECIMAL:
                        return (int) intLiteral.getValue();
                    default:
                        return null;
                }
            } else {
                // only PrimitiveType.BIGINT
                switch (icebergTypeID) {
                    case INTEGER:
                    case LONG:
                    case FLOAT:
                    case DOUBLE:
                    case TIME:
                    case TIMESTAMP:
                    case DATE:
                    case DECIMAL:
                        return intLiteral.getValue();
                    default:
                        return null;
                }
            }
        } else if (expr instanceof StringLiteral) {
            String value = expr.getStringValue();
            switch (icebergTypeID) {
                case DATE:
                case TIME:
                case TIMESTAMP:
                case STRING:
                case UUID:
                case DECIMAL:
                    return value;
                case INTEGER:
                    try {
                        return Integer.parseInt(value);
                    } catch (Exception e) {
                        return null;
                    }
                case LONG:
                    try {
                        return Long.parseLong(value);
                    } catch (Exception e) {
                        return null;
                    }
                default:
                    return null;
            }
        }
        return null;
    }

    private static SlotRef convertDorisExprToSlotRef(Expr expr, Schema schema) {
        SlotRef slotRef = ExternalUtil.getSlotForPredicatePushdown(expr);
        if (slotRef != null && expr instanceof CastExpr) {
            // File bounds describe source values. A type-changing cast can round, truncate or reorder them.
            if (!expr.getType().equals(slotRef.getType())) {
                return null;
            }
            Types.NestedField field = getPushdownField(schema, slotRef.getColumnName());
            // An older slot descriptor can already carry a reduced timestamp precision.
            if (field != null && field.type().typeId() == TypeID.TIMESTAMP_NANO
                    && !expr.getType().equals(Type.TIMESTAMP_NS)) {
                return null;
            }
        }
        return slotRef;
    }

    public static PartitionSpec solveIcebergPartitionSpec(PartitionDesc partitionDesc, Schema schema)
            throws UserException {
        if (partitionDesc == null) {
            return PartitionSpec.unpartitioned();
        }

        ArrayList<Expr> partitionExprs = partitionDesc.getPartitionExprs();
        PartitionSpec.Builder builder = PartitionSpec.builderFor(schema);
        for (Expr expr : partitionExprs) {
            if (expr instanceof SlotRef) {
                builder.identity(getIcebergColumnName(schema, ((SlotRef) expr).getColumnName()));
            } else if (expr instanceof FunctionCallExpr) {
                String exprName = expr.getExprName();
                List<Expr> params = ((FunctionCallExpr) expr).getParams().exprs();
                switch (exprName.toLowerCase()) {
                    case "bucket":
                        builder.bucket(
                                getIcebergColumnName(schema,
                                        params.get(1).getExprName()),
                                Integer.parseInt(params.get(0).getStringValue()));
                        break;
                    case "year":
                    case "years":
                        builder.year(getIcebergColumnName(schema,
                                params.get(0).getExprName()));
                        break;
                    case "month":
                    case "months":
                        builder.month(getIcebergColumnName(schema,
                                params.get(0).getExprName()));
                        break;
                    case "date":
                    case "day":
                    case "days":
                        builder.day(getIcebergColumnName(schema,
                                params.get(0).getExprName()));
                        break;
                    case "date_hour":
                    case "hour":
                    case "hours":
                        builder.hour(getIcebergColumnName(schema,
                                params.get(0).getExprName()));
                        break;
                    case "truncate":
                        builder.truncate(
                                getIcebergColumnName(schema,
                                        params.get(1).getExprName()),
                                Integer.parseInt(params.get(0).getStringValue()));
                        break;
                    default:
                        throw new UserException("unsupported partition for " + exprName);
                }
            }
        }
        return builder.build();
    }

    private static String getIcebergColumnName(Schema schema, String columnName) {
        Types.NestedField field = schema.caseInsensitiveFindField(columnName);
        return field == null ? columnName : field.name();
    }

    private static Type icebergPrimitiveTypeToDorisType(org.apache.iceberg.types.Type.PrimitiveType primitive,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) {
        switch (primitive.typeId()) {
            case BOOLEAN:
                return Type.BOOLEAN;
            case INTEGER:
                return Type.INT;
            case LONG:
                return Type.BIGINT;
            case FLOAT:
                return Type.FLOAT;
            case DOUBLE:
                return Type.DOUBLE;
            case STRING:
                return Type.STRING;
            case UUID:
                return Type.UUID;
            case BINARY:
                // Arbitrary binary payloads are not valid UTF-8 in general, so exposing them as
                // STRING makes Arrow clients reject otherwise valid Iceberg values.
                return ScalarType.createVarbinaryType(VarBinaryType.MAX_VARBINARY_LENGTH);
            case FIXED:
                Types.FixedType fixed = (Types.FixedType) primitive;
                // Iceberg fixed(N) is an arbitrary N-byte value, not text, so retain both its
                // binary semantics and declared width.
                return ScalarType.createVarbinaryType(fixed.length());
            case DECIMAL:
                Types.DecimalType decimal = (Types.DecimalType) primitive;
                return ScalarType.createDecimalV3Type(decimal.precision(), decimal.scale());
            case DATE:
                return ScalarType.createDateV2Type();
            case TIMESTAMP:
                // Preserve the logical distinction between instants and wall-clock timestamps.
                if (((TimestampType) primitive).shouldAdjustToUTC()) {
                    return ScalarType.createTimeStampTzType(ICEBERG_DATETIME_SCALE_MS);
                }
                return ScalarType.createDatetimeV2Type(ICEBERG_DATETIME_SCALE_MS);
            case TIMESTAMP_NANO:
                // Unzoned nanos have a wall-clock carrier; zoned nanos remain unsupported.
                return ((Types.TimestampNanoType) primitive).shouldAdjustToUTC()
                        ? Type.UNSUPPORTED : Type.TIMESTAMP_NS;
            case TIME:
                return Type.UNSUPPORTED;
            default:
                throw new IllegalArgumentException("Cannot transform unknown type: " + primitive);
        }
    }

    public static Type icebergTypeToDorisType(org.apache.iceberg.types.Type type, boolean enableMappingVarbinary,
            boolean enableMappingTimestampTz) {
        if (type.isPrimitiveType()) {
            return icebergPrimitiveTypeToDorisType((org.apache.iceberg.types.Type.PrimitiveType) type,
                    enableMappingVarbinary, enableMappingTimestampTz);
        }
        switch (type.typeId()) {
            case LIST:
                Types.ListType list = (Types.ListType) type;
                return ArrayType.create(
                        icebergTypeToDorisType(list.elementType(), enableMappingVarbinary, enableMappingTimestampTz),
                        true);
            case MAP:
                Types.MapType map = (Types.MapType) type;
                return new MapType(
                        icebergTypeToDorisType(map.keyType(), enableMappingVarbinary, enableMappingTimestampTz),
                        icebergTypeToDorisType(map.valueType(), enableMappingVarbinary, enableMappingTimestampTz));
            case STRUCT:
                Types.StructType struct = (Types.StructType) type;
                ArrayList<StructField> nestedTypes = struct.fields().stream().map(
                        // Nested docs live on Iceberg fields, so carry them into the Doris type;
                        // otherwise DESC can only expose the top-level column comment.
                        x -> new StructField(x.name(),
                                icebergTypeToDorisType(x.type(), enableMappingVarbinary, enableMappingTimestampTz),
                                x.doc(), x.isOptional()))
                        .collect(Collectors.toCollection(ArrayList::new));
                return new StructType(nestedTypes);
            case VARIANT:
                // Iceberg Variant always uses the Parquet Variant encoding, independent of the
                // global switch that selects V1/V2 for Doris table storage.
                return org.apache.doris.catalog.VariantType.COMPUTE_V2_INSTANCE;
            default:
                throw new IllegalArgumentException("Cannot transform unknown type: " + type);
        }
    }

    public static boolean containsVariant(Type type) {
        if (type.isVariantType()) {
            return true;
        }
        if (type.isArrayType()) {
            return containsVariant(((ArrayType) type).getItemType());
        }
        if (type.isMapType()) {
            MapType map = (MapType) type;
            return containsVariant(map.getKeyType()) || containsVariant(map.getValueType());
        }
        if (type.isStructType()) {
            return ((StructType) type).getFields().stream()
                    .anyMatch(field -> containsVariant(field.getType()));
        }
        return false;
    }

    public static void validateWriteSchema(Table table, List<Column> columns) {
        boolean writesVariant = columns.stream().anyMatch(column -> containsVariant(column.getType()));
        FileFormat fileFormat = getFileFormat(table);
        if (writesVariant) {
            validateWriteSchema(columns, getFormatVersion(table), fileFormat);
            validateVariantWriteProperties(columns, table.properties());
        }
        boolean writesOrcBinary = fileFormat == FileFormat.ORC
                && TypeUtil.indexById(table.schema().asStruct()).values().stream()
                        .anyMatch(field -> isBinaryLike(field.type()));
        if (!writesVariant && !writesOrcBinary) {
            return;
        }
        try {
            Iterable<Backend> backends = Env.getCurrentSystemInfo().getBackendsByCurrentCluster().values();
            validateVariantWriteBackendCompatibility(columns, backends);
            validateOrcBinaryWriteBackendCompatibility(table.schema(), fileFormat, backends);
        } catch (AnalysisException e) {
            throw new org.apache.doris.nereids.exceptions.AnalysisException(
                    "Failed to check backend compatibility for Iceberg writes", e);
        }
    }

    @VisibleForTesting
    static void validateVariantWriteProperties(List<Column> columns, Map<String, String> properties) {
        if (columns.stream().noneMatch(column -> containsVariant(column.getType()))) {
            return;
        }
        if (PropertyUtil.propertyAsBoolean(properties, PARQUET_SHRED_VARIANTS, false)) {
            throw new org.apache.doris.nereids.exceptions.AnalysisException(
                    "Doris currently supports only unshredded Iceberg VARIANT writes; set "
                            + PARQUET_SHRED_VARIANTS + "=false before writing");
        }
    }

    @VisibleForTesting
    public static void validateWriteSchema(List<Column> columns, int formatVersion, FileFormat fileFormat) {
        if (columns.stream().noneMatch(column -> containsVariant(column.getType()))) {
            return;
        }
        if (formatVersion < ICEBERG_VARIANT_MIN_VERSION) {
            throw new org.apache.doris.nereids.exceptions.AnalysisException(
                    "Iceberg VARIANT writes require table format-version 3, but found " + formatVersion);
        }
        if (fileFormat != FileFormat.PARQUET) {
            throw new org.apache.doris.nereids.exceptions.AnalysisException(
                    "Iceberg VARIANT writes require Parquet data files, but found " + fileFormat);
        }
    }

    @VisibleForTesting
    static void validateVariantWriteBackendCompatibility(List<Column> columns, Iterable<Backend> backends) {
        if (columns.stream().noneMatch(column -> containsVariant(column.getType()))) {
            return;
        }
        for (Backend backend : backends) {
            if (backend.isQueryAvailable() && backend.isSmoothUpgradeSrc()) {
                throw new org.apache.doris.nereids.exceptions.AnalysisException(
                        "Iceberg Variant writes are unavailable while backend "
                                + backend.getId() + " is a smooth upgrade source");
            }
        }
    }

    @VisibleForTesting
    static void validateOrcBinaryWriteBackendCompatibility(
            Schema schema, FileFormat fileFormat, Iterable<Backend> backends) {
        if (fileFormat != FileFormat.ORC
                || TypeUtil.indexById(schema.asStruct()).values().stream()
                        .noneMatch(field -> isBinaryLike(field.type()))) {
            return;
        }
        for (Backend backend : backends) {
            if (backend.isQueryAvailable() && backend.isSmoothUpgradeSrc()) {
                throw new org.apache.doris.nereids.exceptions.AnalysisException(
                        "Iceberg ORC writes with UUID, FIXED, or BINARY columns are unavailable "
                                + "while backend " + backend.getId() + " is a smooth upgrade source");
            }
        }
    }

    /**
     * Get partition info map for identity partitions only, considering partition
     * evolution.
     * For non-identity partitions (e.g., day, bucket, truncate), returns null to
     * skip
     * dynamic partition pruning.
     *
     * @param partitionData The partition data from the file
     * @param partitionSpec The partition spec corresponding to the file's specId
     *                      (required)
     * @param timeZone      The time zone for timestamp serialization
     * @return Map of partition field name to partition value string, or null if
     *         there are non-identity partitions
     */
    public static Map<String, String> getPartitionInfoMap(PartitionData partitionData, PartitionSpec partitionSpec,
            String timeZone) {
        Map<String, String> partitionInfoMap = new HashMap<>();
        List<NestedField> fields = partitionData.getPartitionType().asNestedType().fields();

        // Check if all partition fields are identity transform
        // If any field is not identity, return null to skip dynamic partition pruning
        List<PartitionField> partitionFields = partitionSpec.fields();
        Preconditions.checkArgument(fields.size() == partitionFields.size(),
                "PartitionData fields size does not match PartitionSpec fields size");

        for (int i = 0; i < fields.size(); i++) {
            NestedField field = fields.get(i);
            PartitionField partitionField = partitionFields.get(i);

            // Only process identity transform partitions
            // For other transforms (day, bucket, truncate, etc.), skip dynamic partition
            // pruning
            if (!partitionField.transform().isIdentity()) {
                if (LOG.isDebugEnabled()) {
                    LOG.debug(
                            "Skip dynamic partition pruning for non-identity partition field: {} with transform: {}",
                            field.name(), partitionField.transform().toString());
                }
                return null;
            }

            TypeID partitionTypeId = field.type().typeId();
            if (partitionTypeId == TypeID.BINARY || partitionTypeId == TypeID.FIXED) {
                if (LOG.isDebugEnabled()) {
                    LOG.debug(
                            "Skip dynamic partition pruning for binary partition field: {}",
                            field.name());
                }
                return null;
            }

            Object value = partitionData.get(i);
            try {
                String partitionString = serializePartitionValue(field.type(), value, timeZone);
                partitionInfoMap.put(field.name(), partitionString);
            } catch (UnsupportedOperationException e) {
                LOG.warn("Failed to serialize Iceberg table partition value for field {}: {}", field.name(),
                        e.getMessage());
                return null;
            }
        }
        return partitionInfoMap;
    }

    /**
     * Whether <b>any</b> partition spec of the table is partitioned. Scan planning must use this instead of
     * the current default spec: after evolving to an unpartitioned spec, data files written under an older
     * partitioned spec still carry their partition metadata (identity values, spec id, partition data).
     */
    public static boolean hasPartitionedSpec(Table table) {
        for (PartitionSpec spec : table.specs().values()) {
            if (spec.isPartitioned()) {
                return true;
            }
        }
        return false;
    }

    public static List<String> getIdentityPartitionColumns(Table table) {
        return getIdentityPartitionColumns(table, false, false);
    }

    public static List<String> getIdentityPartitionColumns(Table table, Schema scanSchema) {
        return getIdentityPartitionColumns(table, scanSchema, false, false);
    }

    public static List<String> getIdentityPartitionColumns(Table table,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) {
        return getIdentityPartitionColumns(
                table, table.schema(), enableMappingVarbinary, enableMappingTimestampTz);
    }

    /**
     * Resolve identity partition names against the schema that owns this scan, rather than the
     * table's latest schema. A pinned snapshot can expose a renamed field whose case-sensitive
     * name must match the scan slots in {@code scanSchema}.
     */
    public static List<String> getIdentityPartitionColumns(Table table, Schema scanSchema,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) {
        LinkedHashSet<String> partitionColumns = new LinkedHashSet<>();
        for (PartitionSpec spec : table.specs().values()) {
            for (PartitionField partitionField : spec.fields()) {
                if (!partitionField.transform().isIdentity()) {
                    continue;
                }
                NestedField sourceField = scanSchema.findField(partitionField.sourceId());
                if (sourceField == null || !isSupportedPartitionValueType(
                        sourceField.type(), enableMappingVarbinary, enableMappingTimestampTz)) {
                    continue;
                }
                String columnName = topLevelSourceColumnName(scanSchema, partitionField.sourceId());
                if (columnName != null) {
                    partitionColumns.add(columnName);
                }
            }
        }
        return new ArrayList<>(partitionColumns);
    }

    /**
     * Rewrites a static-partition spec keyed by identity source columns to partition field names.
     *
     * <p>The FE binder materializes a static literal through the identity partition's source column, while both
     * the BE sink and the overwrite row filter address the partition field. A renamed identity field makes those
     * names different, so the conversion must happen before either consumer sees the spec.</p>
     */
    public static Map<String, String> toPartitionFieldKeys(Map<String, String> staticPartitions,
            Schema schema, PartitionSpec spec) {
        if (staticPartitions == null || staticPartitions.isEmpty() || schema == null || spec == null) {
            return staticPartitions;
        }
        Map<String, String> fieldKeyed = new HashMap<>(staticPartitions.size());
        for (Map.Entry<String, String> entry : staticPartitions.entrySet()) {
            PartitionField identity = identityPartitionBySourceColumn(schema, spec, entry.getKey());
            if (identity != null) {
                fieldKeyed.put(identity.name(), entry.getValue());
                continue;
            }
            PartitionField named = partitionFieldByName(spec, entry.getKey());
            fieldKeyed.put(named == null ? entry.getKey() : named.name(), entry.getValue());
        }
        return fieldKeyed;
    }

    /**
     * Returns the top-level column a partition source resolves to, or {@code null} for a nested source.
     * A nested field's leaf name must not be mistaken for a top-level static partition column.
     */
    public static String topLevelSourceColumnName(Schema schema, int sourceId) {
        for (NestedField column : schema.columns()) {
            if (column.fieldId() == sourceId) {
                return column.name();
            }
        }
        return null;
    }

    /** Returns the identity partition over the top-level source column, or {@code null}. */
    public static PartitionField identityPartitionBySourceColumn(
            Schema schema, PartitionSpec spec, String columnName) {
        for (PartitionField field : spec.fields()) {
            if (!field.transform().isIdentity()) {
                continue;
            }
            String source = topLevelSourceColumnName(schema, field.sourceId());
            if (source != null && source.equalsIgnoreCase(columnName)) {
                return field;
            }
        }
        return null;
    }

    /** Returns any partition field over the top-level source column, or {@code null}. */
    public static PartitionField partitionFieldBySourceColumn(
            Schema schema, PartitionSpec spec, String columnName) {
        for (PartitionField field : spec.fields()) {
            String source = topLevelSourceColumnName(schema, field.sourceId());
            if (source != null && source.equalsIgnoreCase(columnName)) {
                return field;
            }
        }
        return null;
    }

    /** Returns the top-level source columns of identity partitions in partition-field order. */
    public static List<String> identityPartitionSourceColumns(Schema schema, PartitionSpec spec) {
        List<String> columns = new ArrayList<>();
        for (PartitionField field : spec.fields()) {
            if (!field.transform().isIdentity()) {
                continue;
            }
            String source = topLevelSourceColumnName(schema, field.sourceId());
            if (source != null) {
                columns.add(source);
            }
        }
        return columns;
    }

    /** Returns the first partition field whose name matches case-insensitively, or {@code null}. */
    private static PartitionField partitionFieldByName(PartitionSpec spec, String name) {
        for (PartitionField field : spec.fields()) {
            if (field.name().equalsIgnoreCase(name)) {
                return field;
            }
        }
        return null;
    }

    /**
     * Get identity partition columns that exist in all partition specs.
     * The legacy file scanner uses partition columns in the first scan range for all ranges,
     * so only common identity partition columns can be used for partition pruning.
     */
    public static List<String> getCommonIdentityPartitionColumns(Table table) {
        return getCommonIdentityPartitionColumns(table, false, false);
    }

    public static List<String> getCommonIdentityPartitionColumns(Table table, Schema scanSchema) {
        return getCommonIdentityPartitionColumns(table, scanSchema, false, false);
    }

    public static List<String> getCommonIdentityPartitionColumns(Table table,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) {
        return getCommonIdentityPartitionColumns(
                table, table.schema(), enableMappingVarbinary, enableMappingTimestampTz);
    }

    public static List<String> getCommonIdentityPartitionColumns(Table table, Schema scanSchema,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) {
        LinkedHashSet<Integer> commonSourceIds = new LinkedHashSet<>();
        for (PartitionField field : table.spec().fields()) {
            NestedField sourceField = scanSchema.findField(field.sourceId());
            if (field.transform().isIdentity() && sourceField != null
                    && isSupportedPartitionValueType(
                            sourceField.type(), enableMappingVarbinary, enableMappingTimestampTz)) {
                commonSourceIds.add(field.sourceId());
            }
        }
        for (PartitionSpec spec : table.specs().values()) {
            Set<Integer> specIdentitySourceIds = spec.fields().stream()
                    .filter(field -> field.transform().isIdentity())
                    .map(PartitionField::sourceId)
                    .collect(Collectors.toSet());
            commonSourceIds.retainAll(specIdentitySourceIds);
        }
        return commonSourceIds.stream()
                .map(sourceId -> topLevelSourceColumnName(scanSchema, sourceId))
                .filter(columnName -> columnName != null)
                .collect(Collectors.toList());
    }

    public static Map<String, String> getIdentityPartitionInfoMap(PartitionData partitionData,
            PartitionSpec partitionSpec, Table table, String timeZone) {
        return getIdentityPartitionInfoMap(
                partitionData, partitionSpec, table, timeZone, false, false);
    }

    public static Map<String, String> getIdentityPartitionInfoMap(
            PartitionData partitionData, PartitionSpec partitionSpec, Schema scanSchema,
            String timeZone) {
        return getIdentityPartitionInfoMap(
                partitionData, partitionSpec, scanSchema, timeZone, false, false);
    }

    public static Map<String, String> getIdentityPartitionInfoMap(PartitionData partitionData,
            PartitionSpec partitionSpec, Table table, String timeZone,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) {
        return getIdentityPartitionInfoMap(
                partitionData, partitionSpec, table.schema(), timeZone,
                enableMappingVarbinary, enableMappingTimestampTz);
    }

    public static Map<String, String> getIdentityPartitionInfoMap(PartitionData partitionData,
            PartitionSpec partitionSpec, Schema scanSchema, String timeZone,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) {
        Map<String, String> partitionInfoMap = Maps.newLinkedHashMap();
        List<NestedField> fields = partitionData.getPartitionType().asNestedType().fields();
        List<PartitionField> partitionFields = partitionSpec.fields();
        Preconditions.checkArgument(fields.size() == partitionFields.size(),
                "PartitionData fields size does not match PartitionSpec fields size");

        for (int i = 0; i < fields.size(); i++) {
            NestedField field = fields.get(i);
            PartitionField partitionField = partitionFields.get(i);
            if (!partitionField.transform().isIdentity()) {
                continue;
            }
            if (!isSupportedPartitionValueType(
                    field.type(), enableMappingVarbinary, enableMappingTimestampTz)) {
                continue;
            }

            String columnName = topLevelSourceColumnName(scanSchema, partitionField.sourceId());
            if (columnName == null) {
                continue;
            }
            Object value = partitionData.get(i);
            try {
                partitionInfoMap.put(columnName, serializePartitionValue(field.type(), value, timeZone));
            } catch (UnsupportedOperationException e) {
                LOG.warn("Failed to serialize Iceberg table partition value for field {}: {}", field.name(),
                        e.getMessage());
            }
        }
        return partitionInfoMap;
    }

    private static boolean isSupportedPartitionValueType(org.apache.iceberg.types.Type type,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) {
        TypeID typeId = type.typeId();
        if (typeId == TypeID.BINARY || typeId == TypeID.FIXED) {
            return false;
        }
        if (typeId == TypeID.UUID) {
            return false;
        }
        return typeId != TypeID.TIMESTAMP
                || !((TimestampType) type).shouldAdjustToUTC();
    }

    public static List<String> getPartitionValues(PartitionData partitionData, PartitionSpec partitionSpec,
            String timeZone) {
        List<NestedField> fields = partitionData.getPartitionType().asNestedType().fields();
        Preconditions.checkArgument(fields.size() == partitionSpec.fields().size(),
                "PartitionData fields size does not match PartitionSpec fields size");

        List<String> partitionValues = new ArrayList<>(fields.size());
        for (int i = 0; i < fields.size(); i++) {
            NestedField field = fields.get(i);
            Object value = partitionData.get(i);
            // These values also identify delete-file partitions; an unsupported value must never become NULL.
            partitionValues.add(serializePartitionValue(field.type(), value, timeZone));
        }
        return partitionValues;
    }

    public static String getPartitionDataJson(PartitionData partitionData, PartitionSpec partitionSpec,
            String timeZone) {
        List<String> partitionValues = getPartitionValues(partitionData, partitionSpec, timeZone);
        return GsonUtils.GSON.toJson(partitionValues);
    }

    public static List<String> parsePartitionValuesFromJson(String partitionDataJson) {
        if (StringUtils.isBlank(partitionDataJson)) {
            return Lists.newArrayList();
        }
        try {
            java.lang.reflect.Type listType = new TypeToken<List<String>>() {}.getType();
            return GsonUtils.GSON.fromJson(partitionDataJson, listType);
        } catch (Exception e) {
            LOG.warn("Failed to parse partition data JSON: {}", partitionDataJson, e);
            return Lists.newArrayList();
        }
    }

    public static String serializePartitionValue(org.apache.iceberg.types.Type type, Object value, String timeZone) {
        switch (type.typeId()) {
            case BOOLEAN:
            case INTEGER:
            case LONG:
            case FLOAT:
            case DOUBLE:
            case STRING:
            case UUID:
            case DECIMAL:
                if (value == null) {
                    return null;
                }
                return value.toString();
            case BINARY:
            case FIXED:
                if (value == null) {
                    return null;
                }
                // Read only the buffer's remaining bytes and never mutate a metadata buffer.
                ByteBuffer buffer = ((ByteBuffer) value).duplicate();
                byte[] bytes = new byte[buffer.remaining()];
                buffer.get(bytes);
                return "0x" + BaseEncoding.base16().lowerCase().encode(bytes);
            case DATE:
                if (value == null) {
                    return null;
                }
                // Iceberg date is stored as days since epoch (1970-01-01)
                LocalDate date = LocalDate.ofEpochDay((Integer) value);
                return date.format(DateTimeFormatter.ISO_LOCAL_DATE);
            case TIME:
                if (value == null) {
                    return null;
                }
                // Iceberg time is stored as microseconds since midnight
                long micros = (Long) value;
                LocalTime time = LocalTime.ofNanoOfDay(micros * 1000);
                return time.format(DateTimeFormatter.ISO_LOCAL_TIME);
            case TIMESTAMP_NANO:
                return value == null ? null : Transforms.identity(type).toHumanString(type, value);
            case TIMESTAMP:
                if (value == null) {
                    return null;
                }
                // Iceberg timestamp is stored as microseconds since epoch
                // (1970-01-01T00:00:00)
                long timestampMicros = (Long) value;
                TimestampType timestampType = (TimestampType) type;
                // Floor the seconds so pre-epoch fractions still have a non-negative nanos field.
                LocalDateTime timestamp = LocalDateTime.ofEpochSecond(
                        Math.floorDiv(timestampMicros, 1_000_000),
                        (int) Math.floorMod(timestampMicros, 1_000_000) * 1000,
                        ZoneOffset.UTC);
                // type is timestamptz if timestampType.shouldAdjustToUTC() is true
                if (timestampType.shouldAdjustToUTC()) {
                    // Delete/overwrite commits must distinguish both instants in a DST overlap.
                    return timestamp.atOffset(ZoneOffset.UTC).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
                }
                return timestamp.format(DateTimeFormatter.ISO_LOCAL_DATE_TIME);
            default:
                throw new UnsupportedOperationException("Unsupported type for serializePartitionValue: " + type);
        }
    }

    public static Table getIcebergTable(ExternalTable dorisTable) {
        if (useSessionCatalog(dorisTable)) {
            return loadIcebergTableWithSession(dorisTable);
        }
        return icebergExternalMetaCache(dorisTable).getIcebergTable(dorisTable);
    }

    public static Table getQueryScopedIcebergTable(ExternalTable dorisTable) {
        useSessionCatalog(dorisTable);
        return icebergExternalMetaCache(dorisTable).getQueryScopedIcebergTable(dorisTable);
    }

    @VisibleForTesting
    static Table getWritableIcebergTable(ExternalTable dorisTable) {
        return icebergExternalMetaCache(dorisTable).getWritableIcebergTable(dorisTable);
    }

    /** Writable acquisition anchored to the caller's retained catalog generation. */
    @VisibleForTesting
    static Table getWritableIcebergTable(ExternalTable dorisTable, IcebergMetadataOps expectedOps) {
        return icebergExternalMetaCache(dorisTable).getWritableIcebergTable(dorisTable, expectedOps);
    }

    public static IcebergExternalMetaCache.WritableTableLease acquireWritableIcebergTable(
            ExternalTable dorisTable) {
        return icebergExternalMetaCache(dorisTable).acquireWritableIcebergTable(dorisTable);
    }

    public static IcebergExternalMetaCache.WritableTableLease acquireWritableIcebergTable(
            ExternalTable dorisTable, IcebergMetadataOps expectedOps) {
        return icebergExternalMetaCache(dorisTable).acquireWritableIcebergTable(dorisTable, expectedOps);
    }

    public static IcebergSnapshotCacheValue getSnapshotForWritableLease(
            ExternalTable dorisTable, IcebergExternalMetaCache.WritableTableLease lease) {
        return icebergExternalMetaCache(dorisTable).getSnapshotForWritableLease(dorisTable, lease);
    }

    public static ThreadPoolExecutor getIcebergTableExecutor(ExternalTable dorisTable) {
        return icebergExternalMetaCache(dorisTable).getIcebergTableExecutor(dorisTable);
    }

    public static Closeable retainStatementTableGenerationForAsyncPlanning(TableIf table) {
        ExternalTable ownerTable;
        if (table instanceof IcebergSysExternalTable) {
            ownerTable = ((IcebergSysExternalTable) table).getSourceTable();
        } else {
            Preconditions.checkArgument(table instanceof ExternalTable,
                    "Iceberg asynchronous planning requires an external table");
            ownerTable = (ExternalTable) table;
        }
        return icebergExternalMetaCache(ownerTable)
                .retainStatementTableGenerationForAsyncPlanning(ownerTable);
    }

    /**
     * Retain the exact table generation asynchronous split planning will read. When the scan is
     * bound to a pinned frozen snapshot (for example an MTMV refresh executing its outer task's
     * snapshot in a fresh statement), that frozen generation is retained instead of the
     * statement's current generation; the two can differ after a catalog reset, and retaining the
     * current generation leaves the frozen one free to retire underneath a still-running planner.
     */
    public static Closeable retainTableGenerationForAsyncPlanning(
            TableIf table, IcebergSnapshotCacheValue frozenGenerationSource) {
        if (frozenGenerationSource != null) {
            Closeable frozenLease = frozenGenerationSource.retainSourceGeneration();
            if (frozenLease != null) {
                return frozenLease;
            }
        }
        return retainStatementTableGenerationForAsyncPlanning(table);
    }

    /** The action must return derived metadata rather than retain the supplied table. */
    public static <T> T withIcebergTable(ExternalTable dorisTable, Function<Table, T> action) {
        useSessionCatalog(dorisTable);
        return icebergExternalMetaCache(dorisTable).withIcebergTable(dorisTable, action);
    }

    /** The action must return metadata derived from one retained table generation. */
    static <T> T withIcebergTableGeneration(
            ExternalTable dorisTable, IcebergExternalMetaCache.TableGenerationAction<T> action) {
        if (dorisTable.getCatalog() instanceof IcebergUserSessionCatalog) {
            ((IcebergUserSessionCatalog) dorisTable.getCatalog()).useSessionCatalog(SessionContext.current());
        }
        return icebergExternalMetaCache(dorisTable).withIcebergTableGeneration(dorisTable, action);
    }

    private static IcebergExternalMetaCache icebergExternalMetaCache(ExternalCatalog catalog) {
        Preconditions.checkNotNull(catalog, "catalog can not be null");
        return Env.getCurrentEnv().getExtMetaCacheMgr().iceberg(catalog.getId());
    }

    private static IcebergExternalMetaCache icebergExternalMetaCache(ExternalTable table) {
        return icebergExternalMetaCache(table.getCatalog());
    }

    public static org.apache.iceberg.types.Type dorisTypeToIcebergType(Type type) {
        DorisTypeToIcebergType visitor = type.isStructType() ? new DorisTypeToIcebergType((StructType) type)
                : new DorisTypeToIcebergType();
        return DorisTypeToIcebergType.visit(type, visitor);
    }

    public static Literal<?> parseIcebergLiteral(String value, org.apache.iceberg.types.Type type) {
        if (value == null) {
            return null;
        }
        switch (type.typeId()) {
            case BOOLEAN:
                try {
                    return Literal.of(Boolean.parseBoolean(value));
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("Invalid Boolean string: " + value, e);
                }
            case INTEGER:
            case DATE:
                try {
                    return Literal.of(Integer.parseInt(value));
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("Invalid Int string: " + value, e);
                }
            case TIMESTAMP_NANO:
                // ADD COLUMN sends validated SQL text, while integer metadata is already nanos.
                return Expressions.nanos(value.matches("[+-]?[0-9]+") ? Long.parseLong(value)
                        : IcebergTimestampUtils.parseNanos(value, ZoneOffset.UTC));
            case LONG:
            case TIME:
            case TIMESTAMP:
                try {
                    return Literal.of(Long.parseLong(value));
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("Invalid Long string: " + value, e);
                }
            case FLOAT:
                try {
                    return Literal.of(Float.parseFloat(value));
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("Invalid Float string: " + value, e);
                }
            case DOUBLE:
                try {
                    return Literal.of(Double.parseDouble(value));
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("Invalid Double string: " + value, e);
                }
            case STRING:
                return Literal.of(value);
            case UUID:
                try {
                    return Literal.of(UUID.fromString(value));
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("Invalid UUID string: " + value, e);
                }
            case FIXED:
            case BINARY:
            case GEOMETRY:
            case GEOGRAPHY:
                return Literal.of(ByteBuffer.wrap(value.getBytes()));
            case DECIMAL:
                try {
                    return Literal.of(new BigDecimal(value));
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("Invalid Decimal string: " + value, e);
                }
            case VARIANT:
                throw new IllegalArgumentException("Iceberg VARIANT default values must be NULL");
            default:
                throw new IllegalArgumentException("Cannot parse unknown type: " + type);
        }
    }

    /**
     * Convert human-readable partition value string to appropriate Java type for
     * Iceberg expression.
     * This is used for static partition overwrite where user specifies partition
     * values like PARTITION (dt='2025-01-01', region='bj').
     *
     * @param valueStr    Partition value as human-readable string (e.g.,
     *                    "2025-01-01" for date)
     * @param icebergType Iceberg type of the partition field
     * @return Converted value object suitable for Iceberg Expression, or null if
     *         value is null
     */
    public static Object parsePartitionValueFromString(String valueStr, org.apache.iceberg.types.Type icebergType) {
        if (valueStr == null) {
            return null;
        }

        try {
            switch (icebergType.typeId()) {
                case STRING:
                    return valueStr;
                case UUID:
                    if (!valueStr.startsWith("0x")) {
                        // Static SQL partitions accept the same compact UUID text as the sink cast.
                        return new org.apache.doris.nereids.trees.expressions.literal.UuidLiteral(valueStr).getValue();
                    }
                    ByteBuffer uuidBytes = decodeBinaryPartitionValue(valueStr);
                    Preconditions.checkArgument(uuidBytes.remaining() == 16, "UUID requires 16 bytes");
                    return new UUID(uuidBytes.getLong(), uuidBytes.getLong());
                case BINARY:
                case FIXED:
                    ByteBuffer binary = decodeBinaryPartitionValue(valueStr);
                    Preconditions.checkArgument(icebergType.typeId() != TypeID.FIXED
                                    || binary.remaining() == ((Types.FixedType) icebergType).length(),
                            "Invalid fixed partition length");
                    return binary;
                case INTEGER:
                    return Integer.parseInt(valueStr);
                case LONG:
                    return Long.parseLong(valueStr);
                case FLOAT:
                    return Float.parseFloat(normalizeFloatingPointPartitionValue(valueStr));
                case DOUBLE:
                    return Double.parseDouble(normalizeFloatingPointPartitionValue(valueStr));
                case BOOLEAN:
                    return Boolean.parseBoolean(valueStr);
                case DATE:
                    // Parse date string (format: yyyy-MM-dd) to epoch day
                    return (int) LocalDate.parse(valueStr, DateTimeFormatter.ISO_LOCAL_DATE).toEpochDay();
                case TIMESTAMP_NANO:
                    return IcebergTimestampUtils.parseNanos(valueStr,
                            org.apache.doris.nereids.util.DateUtils.getTimeZone());
                case TIMESTAMP:
                    return parseTimestampToMicros(valueStr, (TimestampType) icebergType);
                case TIME:
                    return LocalTime.parse(valueStr, DateTimeFormatter.ISO_LOCAL_TIME).toNanoOfDay() / 1000;
                case DECIMAL:
                    return new BigDecimal(valueStr);
                default:
                    throw new IllegalArgumentException("Unsupported partition value type: " + icebergType);
            }
        } catch (Exception e) {
            throw new IllegalArgumentException(String.format("Failed to convert partition value '%s' to type %s",
                    valueStr, icebergType), e);
        }
    }

    private static ByteBuffer decodeBinaryPartitionValue(String value) {
        // The explicit prefix distinguishes bytes from text across static input and BE commits.
        Preconditions.checkArgument(value.startsWith("0x"), "Binary partition values require a 0x prefix");
        return ByteBuffer.wrap(BaseEncoding.base16().decode(value.substring(2).toUpperCase(Locale.ROOT)));
    }

    private static String normalizeFloatingPointPartitionValue(String valueStr) {
        if ("nan".equalsIgnoreCase(valueStr)) {
            return "NaN";
        }
        if ("inf".equalsIgnoreCase(valueStr) || "+inf".equalsIgnoreCase(valueStr)
                || "infinity".equalsIgnoreCase(valueStr) || "+infinity".equalsIgnoreCase(valueStr)) {
            return "Infinity";
        }
        if ("-inf".equalsIgnoreCase(valueStr) || "-infinity".equalsIgnoreCase(valueStr)) {
            return "-Infinity";
        }
        return valueStr;
    }

    /**
     * Parse timestamp string to microseconds using Doris's built-in datetime
     * parser.
     *
     * @param valueStr      Timestamp string in various formats
     * @param timestampType Iceberg timestamp type (with or without timezone)
     * @return Microseconds since epoch
     * @throws IllegalArgumentException if the timestamp string cannot be parsed
     */
    private static long parseTimestampToMicros(String valueStr, TimestampType timestampType) {
        // Use Doris's built-in DateLiteral.parseDateTime() which supports multiple formats
        Result<TemporalAccessor, org.apache.doris.nereids.exceptions.AnalysisException> parseResult =
                org.apache.doris.nereids.trees.expressions.literal.DateLiteral.parseDateTime(valueStr);

        if (parseResult.isError()) {
            throw new IllegalArgumentException(
                    String.format("Failed to parse timestamp string '%s'", valueStr));
        }

        TemporalAccessor temporal = parseResult.get();

        // Build LocalDateTime from TemporalAccessor using DateUtils helper methods
        LocalDateTime ldt = LocalDateTime.of(
                DateUtils.getOrDefault(temporal, ChronoField.YEAR),
                DateUtils.getOrDefault(temporal, ChronoField.MONTH_OF_YEAR),
                DateUtils.getOrDefault(temporal, ChronoField.DAY_OF_MONTH),
                DateUtils.getHourOrDefault(temporal),
                DateUtils.getOrDefault(temporal, ChronoField.MINUTE_OF_HOUR),
                DateUtils.getOrDefault(temporal, ChronoField.SECOND_OF_MINUTE),
                DateUtils.getOrDefault(temporal, ChronoField.NANO_OF_SECOND));

        // Convert to microseconds
        ZoneId zone = ZoneOffset.UTC;
        if (timestampType.shouldAdjustToUTC()) {
            // Dynamic BE commits carry an explicit offset. Only unqualified static literals
            // should inherit the session zone; ignoring the offset corrupts partition metadata.
            ZoneId explicitZone = temporal.query(java.time.temporal.TemporalQueries.zone());
            zone = explicitZone != null ? explicitZone : DateUtils.getTimeZone();
        }

        // Static overwrite values are still raw literals on branch-4.2. Match the writer's
        // microsecond rounding before resolving the zone: a carry can leave a DST gap.
        int remainder = ldt.getNano() % 1000;
        ldt = ldt.plusNanos(remainder >= 500 ? 1000 - remainder : -remainder);
        java.time.Instant instant = DateUtils.convertLocalToInstant(ldt, zone);
        return instant.getEpochSecond() * 1_000_000L + instant.getNano() / 1000L;
    }

    private static void updateIcebergColumnMetadata(Column column, Types.NestedField icebergField) {
        column.setUniqueId(icebergField.fieldId());
        // Iceberg requiredness is transported separately through required field ids. Keep the
        // generic Doris scan columns nullable, including nested struct children, so historical
        // rows can still materialize schema-evolution defaults before requiredness is enforced.
        column.setIsAllowNull(true);
        List<NestedField> icebergFields = Lists.newArrayList();
        switch (icebergField.type().typeId()) {
            case LIST:
                icebergFields = ((Types.ListType) icebergField.type()).fields();
                break;
            case MAP:
                icebergFields =  ((Types.MapType) icebergField.type()).fields();
                break;
            case STRUCT:
                icebergFields = ((Types.StructType) icebergField.type()).fields();
                break;
            default:
                return;
        }

        if (column.getChildren() != null) {
            List<Column> childColumns = column.getChildren();
            for (int idx = 0; idx < childColumns.size(); idx++) {
                updateIcebergColumnMetadata(childColumns.get(idx), icebergFields.get(idx));
            }
        }
    }

    /**
     * Get iceberg schema from catalog and convert them to doris schema
     */
    private static List<Column> getSchema(ExternalTable dorisTable, long schemaId, boolean isView,
            Table icebergTable) {
        return getSchema(dorisTable, schemaId, isView, icebergTable,
                dorisTable.getCatalog().getExecutionAuthenticator(),
                dorisTable.getCatalog().getEnableMappingVarbinary(),
                dorisTable.getCatalog().getEnableMappingTimestampTz());
    }

    private static List<Column> getSchema(ExternalTable dorisTable, long schemaId, boolean isView,
            Table icebergTable, ExecutionAuthenticator authenticator,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) {
        try {
            return authenticator.execute(() -> {
                Schema schema;
                if (isView) {
                    View icebergView = getIcebergView(dorisTable);
                    if (schemaId == NEWEST_SCHEMA_ID) {
                        schema = icebergView.schema();
                    } else {
                        schema = icebergView.schemas().get((int) schemaId);
                    }
                } else {
                    Table table = icebergTable != null ? icebergTable : getIcebergTable(dorisTable);
                    schema = schemaForTable(table, schemaId);
                }
                String type = isView ? "view" : "table";
                Preconditions.checkNotNull(schema,
                        "Schema for " + type + " " + dorisTable.getCatalog().getName()
                                + "." + dorisTable.getDbName() + "." + dorisTable.getName() + " is null");
                return parseSchema(schema, enableMappingVarbinary, enableMappingTimestampTz);
            });
        } catch (Exception e) {
            throw new RuntimeException(ExceptionUtils.getRootCauseMessage(e), e);
        }

    }

    private static Schema schemaForTable(Table table, long schemaId) {
        return schemaId == NEWEST_SCHEMA_ID || table.currentSnapshot() == null
                ? table.schema() : table.schemas().get((int) schemaId);
    }

    /**
     * Parse iceberg schema to doris schema
     */
    public static List<Column> parseSchema(Schema schema, boolean enableMappingVarbinary,
            boolean enableMappingTimestampTz) {
        List<Types.NestedField> columns = schema.columns();
        List<Column> resSchema = Lists.newArrayListWithCapacity(columns.size());
        for (Types.NestedField field : columns) {
            resSchema.add(parseField(field, enableMappingVarbinary, enableMappingTimestampTz));
        }
        return resSchema;
    }

    /** Build independent display columns without changing the nullable columns used by scans. */
    public static List<Column> parseSchemaForDisplay(Schema schema, boolean enableMappingVarbinary,
            boolean enableMappingTimestampTz) {
        List<Column> columns = parseSchema(schema, enableMappingVarbinary, enableMappingTimestampTz);
        for (Column column : columns) {
            column.setIsAllowNull(schema.findField(column.getUniqueId()).isOptional());
        }
        return columns;
    }

    /** Convert one Iceberg field to a Doris column without using the generic Doris default-value channel. */
    public static Column parseField(Types.NestedField field, boolean enableMappingVarbinary,
            boolean enableMappingTimestampTz) {
        Column column = new Column(field.name(),
                IcebergUtils.icebergTypeToDorisType(
                        field.type(), enableMappingVarbinary, enableMappingTimestampTz),
                true, null, true, null, field.doc(), true, -1);
        updateIcebergColumnMetadata(column, field);
        if (field.type().isPrimitiveType() && field.type().typeId() == TypeID.TIMESTAMP
                && ((Types.TimestampType) field.type()).shouldAdjustToUTC()) {
            column.setWithTZExtraInfo();
        }
        return column;
    }

    private static String serializeInitialDefault(org.apache.iceberg.types.Type type, Object value,
            boolean enableMappingTimestampTz) {
        if (type.typeId() == TypeID.VARIANT) {
            throw new IllegalArgumentException("Iceberg VARIANT initial-default must be NULL");
        }
        if (type.isNestedType()) {
            // Keep Iceberg's type-directed JSON representation for struct/list/map values. In
            // particular, struct members are keyed by field id and an empty object is the V3
            // non-null struct sentinel whose children are resolved from their own defaults.
            return SingleValueParser.toJson(type, value);
        }
        String humanValue = Transforms.identity(type).toHumanString(type, value);
        if (type.typeId() == TypeID.TIMESTAMP || type.typeId() == TypeID.TIMESTAMP_NANO) {
            // Iceberg formats timestamps as ISO-8601 (for example 2024-01-01T00:00:00), while
            // Doris' DATETIMEV2 default parser requires a space between the date and time.
            String dorisValue = humanValue.replace('T', ' ');
            return dorisValue;
        }
        if (isBinaryLike(type)) {
            // Always use the lossless Base64 carrier. Binary-like Iceberg fields may map to either
            // VARBINARY or STRING/CHAR, and the scan schema marker tells BE to decode both forms
            // back to the raw bytes stored in equality-delete files.
            return serializeBinaryInitialDefault(type, value);
        }
        return humanValue;
    }

    public static String getSerializedInitialDefault(Types.NestedField field,
            boolean enableMappingTimestampTz) {
        Preconditions.checkArgument(field.initialDefault() != null,
                "Iceberg field %s has no initial default", field.fieldId());
        return serializeInitialDefault(field.type(), field.initialDefault(), enableMappingTimestampTz);
    }

    /** Serialize an initial default for FE's legacy missing-column expression. */
    public static String getSerializedInitialDefaultForDorisExpression(
            Types.NestedField field, boolean enableMappingTimestampTz) {
        Preconditions.checkArgument(field.initialDefault() != null,
                "Iceberg field %s has no initial default", field.fieldId());
        // TIMESTAMPTZ defaults must retain their offset, not become session-local wall times.
        return getSerializedInitialDefault(field, enableMappingTimestampTz);
    }

    /**
     * Return binary-like initial defaults in a lossless transport representation. These defaults
     * cannot be carried as raw Java strings. UUID defaults instead use canonical text and their
     * native Doris UUID type.
     */
    public static Map<Integer, String> getBase64EncodedInitialDefaults(Schema schema) {
        Map<Integer, String> result = Maps.newHashMap();
        for (Types.NestedField field : TypeUtil.indexById(schema.asStruct()).values()) {
            if (field.initialDefault() == null || !isBinaryLike(field.type())) {
                continue;
            }
            result.put(field.fieldId(), serializeBinaryInitialDefault(field.type(), field.initialDefault()));
        }
        return result;
    }

    /**
     * Serialize every non-null initial default in a schema, keyed by Iceberg field id.
     *
     * <p>The map is recursive because defaults are attached to Iceberg struct fields, including
     * fields nested below structs, list elements, and map values. Binary-like values use the same
     * lossless Base64 carrier as {@link #getBase64EncodedInitialDefaults(Schema)}.
     */
    public static Map<Integer, String> getSerializedInitialDefaults(Schema schema,
            boolean enableMappingTimestampTz) {
        return getSerializedInitialDefaults(schema.columns(), enableMappingTimestampTz);
    }

    public static Map<Integer, String> getSerializedInitialDefaults(
            Iterable<Types.NestedField> fields, boolean enableMappingTimestampTz) {
        Map<Integer, String> result = Maps.newHashMap();
        for (Types.NestedField root : fields) {
            for (Types.NestedField field : TypeUtil.indexById(Types.StructType.of(root)).values()) {
                if (field.initialDefault() != null) {
                    result.put(field.fieldId(), getSerializedInitialDefault(field, enableMappingTimestampTz));
                }
            }
        }
        return result;
    }

    /**
     * Return every binary-like field id, including list elements and map keys/values without a
     * field-level default. BE needs this type identity while decoding binary values nested inside
     * a complex initial-default JSON value, whose string tokens do not identify binary payloads.
     */
    public static Set<Integer> getBinaryLikeFieldIds(Schema schema) {
        return getBinaryLikeFieldIds(schema.columns());
    }

    public static Set<Integer> getBinaryLikeFieldIds(Iterable<Types.NestedField> fields) {
        Set<Integer> result = Sets.newHashSet();
        for (Types.NestedField root : fields) {
            for (Types.NestedField field : TypeUtil.indexById(Types.StructType.of(root)).values()) {
                if (isBinaryLike(field.type())) {
                    result.add(field.fieldId());
                }
            }
        }
        return result;
    }

    /** Return every required field id without exposing Iceberg nullability through generic Columns. */
    public static Set<Integer> getRequiredFieldIds(Iterable<Types.NestedField> fields) {
        Set<Integer> result = Sets.newHashSet();
        for (Types.NestedField root : fields) {
            for (Types.NestedField field : TypeUtil.indexById(Types.StructType.of(root)).values()) {
                if (field.isRequired()) {
                    result.add(field.fieldId());
                }
            }
        }
        return result;
    }

    public static boolean isBinaryLike(org.apache.iceberg.types.Type type) {
        return type.typeId() == TypeID.BINARY || type.typeId() == TypeID.FIXED;
    }

    private static String serializeBinaryInitialDefault(org.apache.iceberg.types.Type type, Object value) {
        return Transforms.identity(type).toHumanString(type, value);
    }

    /**
     * Decide whether a row count can be read from an Iceberg snapshot summary.
     * Returns {@link TableIf#UNKNOWN_ROW_COUNT} when required counters are absent
     * or when delete semantics make the summary count unsafe to use.
     */
    @VisibleForTesting
    public static long getCountFromSummary(Map<String, String> summary, boolean ignoreDanglingDelete) {
        String equalityDeletes = summary.get(TOTAL_EQUALITY_DELETES);
        String positionDeletes = summary.get(TOTAL_POSITION_DELETES);
        String totalRecords = summary.get(TOTAL_RECORDS);
        if (equalityDeletes == null || positionDeletes == null || totalRecords == null) {
            return TableIf.UNKNOWN_ROW_COUNT;
        }
        if (!equalityDeletes.equals("0")) {
            return TableIf.UNKNOWN_ROW_COUNT;
        }

        long deleteCount = Long.parseLong(positionDeletes);
        if (deleteCount == 0) {
            return Long.parseLong(totalRecords);
        }
        if (ignoreDanglingDelete) {
            return Long.parseLong(totalRecords) - deleteCount;
        } else {
            return TableIf.UNKNOWN_ROW_COUNT;
        }
    }

    /**
     * Estimate iceberg table row count.
     * Get the row count by adding all task file recordCount.
     *
     * @return estimated row count
     */
    public static long getIcebergRowCount(ExternalTable tbl) {
        return withIcebergTable(tbl, icebergTable -> getIcebergRowCount(tbl, icebergTable));
    }

    private static long getIcebergRowCount(ExternalTable tbl, Table icebergTable) {
        Snapshot snapshot = icebergTable.currentSnapshot();
        if (snapshot == null) {
            LOG.info("Iceberg table {}.{}.{} is empty, return -1.",
                    tbl.getCatalog().getName(), tbl.getDbName(), tbl.getName());
            // empty table
            return TableIf.UNKNOWN_ROW_COUNT;
        }
        Map<String, String> summary = snapshot.summary();
        long rows = getCountFromSummary(summary, true);
        if (rows == TableIf.UNKNOWN_ROW_COUNT) {
            LOG.info("Iceberg table {}.{}.{} row count in summary is unknown, return -1.",
                    tbl.getCatalog().getName(), tbl.getDbName(), tbl.getName());
            return TableIf.UNKNOWN_ROW_COUNT;
        }
        LOG.info("Iceberg table {}.{}.{} row count in summary is {}",
                tbl.getCatalog().getName(), tbl.getDbName(), tbl.getName(), rows);
        return rows;
    }


    public static FileFormat getFileFormat(Table icebergTable) {
        Map<String, String> properties = icebergTable.properties();
        String fileFormatName = resolveFileFormatName(properties);
        return parseFileFormatName(fileFormatName);
    }

    public static FileFormat getEffectiveFileFormat(Map<String, String> tableProperties,
            Map<String, String> catalogProperties) {
        Map<String, String> effectiveProperties = new HashMap<>();
        copyCatalogFileFormatProperty(effectiveProperties, catalogProperties,
                CatalogProperties.TABLE_DEFAULT_PREFIX, WRITE_FORMAT);
        copyCatalogFileFormatProperty(effectiveProperties, catalogProperties,
                CatalogProperties.TABLE_DEFAULT_PREFIX, TableProperties.DEFAULT_FILE_FORMAT);
        if (tableProperties.containsKey(WRITE_FORMAT)) {
            effectiveProperties.put(WRITE_FORMAT, tableProperties.get(WRITE_FORMAT));
        }
        if (tableProperties.containsKey(TableProperties.DEFAULT_FILE_FORMAT)) {
            effectiveProperties.put(TableProperties.DEFAULT_FILE_FORMAT,
                    tableProperties.get(TableProperties.DEFAULT_FILE_FORMAT));
        }
        copyCatalogFileFormatProperty(effectiveProperties, catalogProperties,
                CatalogProperties.TABLE_OVERRIDE_PREFIX, WRITE_FORMAT);
        copyCatalogFileFormatProperty(effectiveProperties, catalogProperties,
                CatalogProperties.TABLE_OVERRIDE_PREFIX, TableProperties.DEFAULT_FILE_FORMAT);
        return parseFileFormatName(resolveFileFormatName(effectiveProperties));
    }

    private static void copyCatalogFileFormatProperty(Map<String, String> effectiveProperties,
            Map<String, String> catalogProperties, String prefix, String property) {
        String value = catalogProperties.get(prefix + property);
        if (value != null) {
            effectiveProperties.put(property, value);
        }
    }

    private static FileFormat parseFileFormatName(String fileFormatName) {
        FileFormat fileFormat;
        if (fileFormatName.toLowerCase().contains(ORC_NAME)) {
            fileFormat = FileFormat.ORC;
        } else if (fileFormatName.toLowerCase().contains(PARQUET_NAME)) {
            fileFormat = FileFormat.PARQUET;
        } else {
            throw new RuntimeException("Unsupported input format type: " + fileFormatName);
        }
        return fileFormat;
    }

    private static String resolveFileFormatName(Map<String, String> properties) {
        String configured = configuredFileFormatName(properties);
        return configured == null ? PARQUET_NAME : configured;
    }

    private static String configuredFileFormatName(Map<String, String> properties) {
        // 1. Check "write-format" (nickname in Flink and Spark)
        if (properties.containsKey(WRITE_FORMAT)) {
            return properties.get(WRITE_FORMAT);
        }
        // 2. Check "write.format.default" (standard Iceberg property)
        if (properties.containsKey(TableProperties.DEFAULT_FILE_FORMAT)) {
            return properties.get(TableProperties.DEFAULT_FILE_FORMAT);
        }
        return null;
    }


    public static String getFileCompress(Table table) {
        Map<String, String> properties = table.properties();
        if (properties.containsKey(COMPRESSION_CODEC)) {
            return properties.get(COMPRESSION_CODEC);
        } else if (properties.containsKey(SPARK_SQL_COMPRESSION_CODEC)) {
            return properties.get(SPARK_SQL_COMPRESSION_CODEC);
        }
        FileFormat fileFormat = getFileFormat(table);
        if (fileFormat == FileFormat.PARQUET) {
            return properties.getOrDefault(
                    TableProperties.PARQUET_COMPRESSION, TableProperties.PARQUET_COMPRESSION_DEFAULT_SINCE_1_4_0);
        } else if (fileFormat == FileFormat.ORC) {
            return properties.getOrDefault(
                    TableProperties.ORC_COMPRESSION, TableProperties.ORC_COMPRESSION_DEFAULT);
        }
        throw new NotSupportedException("Unsupported file format: " + fileFormat);
    }

    public static String dataLocation(Table table) {
        Map<String, String> properties = table.properties();
        if (properties.containsKey(TableProperties.WRITE_LOCATION_PROVIDER_IMPL)) {
            throw new NotSupportedException(
                    "Table " + table.name() + " specifies " + properties
                            .get(TableProperties.WRITE_LOCATION_PROVIDER_IMPL)
                            + " as a location provider. "
                            + "Writing to Iceberg tables with custom location provider is not supported.");
        }
        return storageLocation(table);
    }

    static String storageLocation(Table table) {
        Map<String, String> properties = table.properties();
        String dataLocation = properties.get(TableProperties.WRITE_DATA_LOCATION);
        if (dataLocation == null) {
            dataLocation = Boolean.parseBoolean(properties.get(TableProperties.OBJECT_STORE_ENABLED))
                    ? properties.get(TableProperties.OBJECT_STORE_PATH) : null;
            if (dataLocation == null) {
                dataLocation = properties.get(TableProperties.WRITE_FOLDER_STORAGE_LOCATION);
                if (dataLocation == null) {
                    dataLocation = String.format("%s/data", LocationUtil.stripTrailingSlash(table.location()));
                }
            }
        }
        return dataLocation;
    }

    public static HiveCatalog createIcebergHiveCatalog(ExternalCatalog externalCatalog, String name) {
        Map<String, String> catalogProperties = externalCatalog.getProperties();
        if (!catalogProperties.containsKey(HiveCatalog.LIST_ALL_TABLES)) {
            // This configuration will display all tables (including non-Iceberg type tables),
            // which can save the time of obtaining table objects.
            // Later, type checks will be performed when loading the table.
            catalogProperties.put(HiveCatalog.LIST_ALL_TABLES, "true");
        }
        String metastoreUris = catalogProperties.getOrDefault(HMSBaseProperties.HIVE_METASTORE_URIS, "");
        catalogProperties.put(CatalogProperties.URI, metastoreUris);
        return createIcebergHiveCatalog(name, catalogProperties, externalCatalog.getConfiguration());
    }

    /** Creates an HMS catalog whose generation owns the FileIO allocated by Iceberg. */
    public static HiveCatalog createIcebergHiveCatalog(
            String name, Map<String, String> catalogProperties, Configuration configuration) {
        DorisHiveCatalog hiveCatalog = new DorisHiveCatalog();
        hiveCatalog.setConf(configuration);
        hiveCatalog.initialize(name, catalogProperties);
        return hiveCatalog;
    }

    // Retrieve the manifest files that match the query based on partitions in filter
    public static CloseableIterable<ManifestFile> getMatchingManifest(
                List<ManifestFile> dataManifests,
                Map<Integer, PartitionSpec> specsById,
                Expression dataFilter) {
        LoadingCache<Integer, ManifestEvaluator> evalCache = Caffeine.newBuilder()
                .build(
                        specId -> {
                            PartitionSpec spec = specsById.get(specId);
                            return ManifestEvaluator.forPartitionFilter(
                                    Expressions.and(
                                            Expressions.alwaysTrue(),
                                            Projections.inclusive(spec, true).project(dataFilter)),
                                    spec,
                                    true);
                        });

        CloseableIterable<ManifestFile> matchingManifests = CloseableIterable.filter(
                CloseableIterable.withNoopClose(dataManifests),
                manifest -> evalCache.get(manifest.partitionSpecId()).eval(manifest));

        matchingManifests =
                CloseableIterable.filter(
                        matchingManifests,
                        manifest -> manifest.hasAddedFiles() || manifest.hasExistingFiles());

        return matchingManifests;
    }

    // get snapshot id from query like 'for version/time as of' or '@branch/@tag'
    public static IcebergTableQueryInfo getQuerySpecSnapshot(
            Table table,
            Optional<TableSnapshot> queryTableSnapshot,
            Optional<TableScanParams> scanParams) throws UserException {

        Preconditions.checkArgument(
                queryTableSnapshot.isPresent() || isIcebergBranchOrTag(scanParams),
                "should spec version or time or branch or tag");

        // not support `select * from tb@branch/tag(b) for version/time as of ...`
        Preconditions.checkArgument(
                !(queryTableSnapshot.isPresent() && isIcebergBranchOrTag(scanParams)),
                "could not spec a version/time with tag/branch");

        // solve @branch/@tag
        if (scanParams.isPresent()) {
            String refName;
            TableScanParams params = scanParams.get();
            if (!params.getMapParams().isEmpty()) {
                refName = params.getMapParams().get("name");
            } else {
                refName = params.getListParams().get(0);
            }
            SnapshotRef snapshotRef = table.refs().get(refName);
            if (params.isBranch()) {
                if (snapshotRef == null || !snapshotRef.isBranch()) {
                    throw new UserException("Table " + table.name() + " does not have branch named " + refName);
                }
            } else {
                if (snapshotRef == null || !snapshotRef.isTag()) {
                    throw new UserException("Table " + table.name() + " does not have tag named " + refName);
                }
            }
            return new IcebergTableQueryInfo(
                snapshotRef.snapshotId(),
                refName,
                // Branches use the table's current schema while tags retain their snapshot schema.
                SnapshotUtil.schemaFor(table, refName).schemaId());
        }

        // solve version/time as of
        String value = queryTableSnapshot.get().getValue();
        TableSnapshot.VersionType type = queryTableSnapshot.get().getType();
        if (type == TableSnapshot.VersionType.VERSION) {
            if (SNAPSHOT_ID.matcher(value).matches()) {
                long snapshotId = Long.parseLong(value);
                Snapshot snapshot = table.snapshot(snapshotId);
                if (snapshot == null) {
                    throw new UserException("Table " + table.name() + " does not have snapshotId " + value);
                }
                return new IcebergTableQueryInfo(
                    snapshotId,
                    null,
                    snapshot.schemaId()
                );
            }

            if (!table.refs().containsKey(value)) {
                throw new UserException("Table " + table.name() + " does not have tag or branch named " + value);
            }
            SnapshotRef snapshotRef = table.refs().get(value);
            return new IcebergTableQueryInfo(
                snapshotRef.snapshotId(),
                value,
                // VERSION must preserve Iceberg's branch-current/tag-historical schema contract.
                SnapshotUtil.schemaFor(table, value).schemaId()
            );
        } else {
            long timestamp = timeTravelTimestampToLong(value);
            if (timestamp < 0) {
                throw new DateTimeException("can't parse time: " + value);
            }
            long snapshotId = SnapshotUtil.snapshotIdAsOfTime(table, timestamp);
            return new IcebergTableQueryInfo(
                snapshotId,
                null,
                table.snapshot(snapshotId).schemaId()
                );
        }
    }

    private static long timeTravelTimestampToLong(String value) {
        try {
            return LocalDateTime.parse(value, TIME_TRAVEL_DATETIME_FORMAT)
                    .atZone(TimeUtils.getTimeZone().toZoneId()).toInstant().toEpochMilli();
        } catch (DateTimeParseException e) {
            return -1;
        }
    }

    public static boolean isIcebergBranchOrTag(Optional<TableScanParams> scanParams) {
        if (scanParams == null || !scanParams.isPresent()) {
            return false;
        }
        TableScanParams params = scanParams.get();
        if (params.isBranch() || params.isTag()) {
            if (!params.getMapParams().isEmpty()) {
                Preconditions.checkArgument(
                        params.getMapParams().containsKey("name"),
                        "must contain key 'name' in params"
                );
            } else {
                Preconditions.checkArgument(
                        params.getListParams().size() == 1
                                && params.getListParams().get(0) != null,
                        "must contain a branch/tag name in params"
                );
            }
            return true;
        }
        return false;
    }

    // read schema from iceberg.schema entry
    public static IcebergSchemaCacheValue getSchemaCacheValue(ExternalTable dorisTable, long schemaId) {
        if (dorisTable instanceof IcebergExternalTable && dorisTable.isView()) {
            // Per-user view metadata must not be read through the shared catalog cache.
            if (useSessionCatalog(dorisTable)) {
                IcebergSchemaCacheValue value =
                        (IcebergSchemaCacheValue) loadViewSchemaCacheValue(dorisTable, schemaId).get();
                value.validateSchema();
                return value;
            }
            return icebergExternalMetaCache(dorisTable).getIcebergViewSchemaCacheValue(dorisTable, schemaId);
        }
        if (useSessionCatalog(dorisTable)) {
            return buildTableSchemaCacheValue(dorisTable, schemaId, loadIcebergTableWithSession(dorisTable));
        }
        return icebergExternalMetaCache(dorisTable)
                .getIcebergSchemaCacheValue(dorisTable.getOrBuildNameMapping(), schemaId);
    }

    static IcebergSchemaCacheValue getSchemaCacheValue(
            ExternalTable dorisTable, long schemaId, Table retainedTable) {
        return icebergExternalMetaCache(dorisTable).getIcebergSchemaCacheValue(
                dorisTable.getOrBuildNameMapping(), schemaId, retainedTable);
    }

    private static IcebergSchemaCacheValue getSchemaCacheValue(
            ExternalTable dorisTable, long schemaId, IcebergSnapshotCacheValue snapshotValue, Table retainedTable) {
        if (useSessionCatalog(dorisTable)) {
            return snapshotValue.getCapturedAuthenticator() == null
                    ? buildTableSchemaCacheValue(dorisTable, schemaId, retainedTable)
                    : buildTableSchemaCacheValue(dorisTable, schemaId, retainedTable,
                            snapshotValue.getCapturedAuthenticator(), snapshotValue.isEnableMappingVarbinary(),
                            snapshotValue.isEnableMappingTimestampTz());
        }
        if (snapshotValue.getCapturedAuthenticator() == null) {
            return getSchemaCacheValue(dorisTable, schemaId, retainedTable);
        }
        return icebergExternalMetaCache(dorisTable).getIcebergSchemaCacheValue(
                dorisTable.getOrBuildNameMapping(), schemaId, retainedTable,
                snapshotValue.getCapturedAuthenticator(), snapshotValue.isEnableMappingVarbinary(),
                snapshotValue.isEnableMappingTimestampTz(), snapshotValue.getRuntimeContext());
    }

    public static IcebergSnapshot getLatestIcebergSnapshot(Table table) {
        Snapshot snapshot = table.currentSnapshot();
        long snapshotId = snapshot == null ? IcebergUtils.UNKNOWN_SNAPSHOT_ID : snapshot.snapshotId();
        // Use the latest table schema even if the current snapshot doesn't advance its schemaId,
        // e.g. schema-only changes without a new snapshot.
        long schemaId = table.schema().schemaId();
        return new IcebergSnapshot(snapshotId, schemaId);
    }

    public static IcebergPartitionInfo loadPartitionInfo(ExternalTable dorisTable, Table table, long snapshotId)
            throws AnalysisException {
        // snapshotId == UNKNOWN_SNAPSHOT_ID means this is an empty table, haven't contained any snapshot yet.
        if (snapshotId == IcebergUtils.UNKNOWN_SNAPSHOT_ID) {
            return IcebergPartitionInfo.empty();
        }
        return loadPartitionInfo(dorisTable, table, snapshotId, table.snapshot(snapshotId).schemaId());
    }

    public static IcebergPartitionInfo loadPartitionInfo(ExternalTable dorisTable, Table table, long snapshotId,
            long schemaId) throws AnalysisException {
        return loadPartitionInfo(dorisTable, table, snapshotId, schemaId,
                dorisTable.getCatalog().getExecutionAuthenticator(),
                dorisTable.getCatalog().getEnableMappingVarbinary(),
                dorisTable.getCatalog().getEnableMappingTimestampTz());
    }

    static IcebergPartitionInfo loadPartitionInfo(ExternalTable dorisTable, Table table, long snapshotId,
            long schemaId, ExecutionAuthenticator authenticator,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) throws AnalysisException {
        String displayName = dorisTable.getCatalog().getName() + "." + dorisTable.getDbName()
                + "." + dorisTable.getName();
        return loadPartitionInfo(displayName, table, snapshotId, schemaId, authenticator,
                enableMappingVarbinary, enableMappingTimestampTz);
    }

    static IcebergPartitionInfo loadPartitionInfo(String displayName, Table table,
            long snapshotId, long schemaId, ExecutionAuthenticator authenticator,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) throws AnalysisException {
        if (snapshotId == IcebergUtils.UNKNOWN_SNAPSHOT_ID) {
            return IcebergPartitionInfo.empty();
        }
        List<IcebergPartition> icebergPartitions;
        List<Column> partitionColumns;
        try {
            icebergPartitions = authenticator.execute(() -> loadIcebergPartition(table, snapshotId));
            // A retained projection may outlive its catalog cache group. Its columns and ranges
            // must use the same frozen table/schema, without looking up a new catalog generation.
            partitionColumns = authenticator.execute(() -> {
                List<Column> schema = parseSchema(Preconditions.checkNotNull(schemaForTable(table, schemaId),
                        "Schema for Iceberg table %s is null", displayName),
                        enableMappingVarbinary, enableMappingTimestampTz);
                // This retained-table path bypasses the schema-cache loader's validation boundary.
                new SchemaCacheValue(schema).validateSchema();
                return buildTableSchemaCacheValue(table, schema).getPartitionColumns();
            });
        } catch (Exception e) {
            String errorMsg = String.format("Failed to get iceberg partition info, table: %s, snapshotId: %s",
                    displayName, snapshotId);
            LOG.warn(errorMsg, e);
            throw new AnalysisException(errorMsg, e);
        }
        Map<String, IcebergPartition> nameToPartition = Maps.newHashMap();
        Map<String, PartitionItem> nameToPartitionItem = Maps.newHashMap();
        long retainedPayloadBytes = 0L;

        for (IcebergPartition partition : icebergPartitions) {
            nameToPartition.put(partition.getPartitionName(), partition);
            retainedPayloadBytes = MetaCacheWeightUtils.saturatedAdd(
                    retainedPayloadBytes, partition.getRetainedPayloadBytes());
            String transform = table.specs().get(partition.getSpecId()).fields().get(0).transform().toString();
            Range<PartitionKey> partitionRange = getPartitionRange(
                    partition.getPartitionValues().get(0), transform, partitionColumns);
            PartitionItem item = new RangePartitionItem(partitionRange);
            nameToPartitionItem.put(partition.getPartitionName(), item);
        }
        Map<String, Set<String>> partitionNameMap = mergeOverlapPartitions(nameToPartitionItem);
        // Only the surviving Doris partitions keep their range endpoints; enclosed items were
        // dropped by the merge, so the per-column width applies to the merged map size.
        retainedPayloadBytes = MetaCacheWeightUtils.saturatedAdd(retainedPayloadBytes,
                MetaCacheWeightUtils.saturatedMultiply(
                        IcebergPartitionInfo.partitionItemColumnBytes(partitionColumns.size()),
                        nameToPartitionItem.size()));
        retainedPayloadBytes = MetaCacheWeightUtils.saturatedAdd(
                retainedPayloadBytes, IcebergPartitionInfo.partitionAliasBytes(partitionNameMap));
        return new IcebergPartitionInfo(
                nameToPartitionItem, nameToPartition, partitionNameMap, retainedPayloadBytes);
    }

    private static List<IcebergPartition> loadIcebergPartition(Table table, long snapshotId) {
        PartitionsTable partitionsTable = (PartitionsTable) MetadataTableUtils
                .createMetadataTableInstance(table, MetadataTableType.PARTITIONS);
        List<IcebergPartition> partitions = Lists.newArrayList();
        try (CloseableIterable<FileScanTask> tasks = partitionsTable.newScan().useSnapshot(snapshotId).planFiles()) {
            for (FileScanTask task : tasks) {
                CloseableIterable<StructLike> rows = task.asDataTask().rows();
                for (StructLike row : rows) {
                    partitions.add(generateIcebergPartition(table, row));
                }
            }
        } catch (IOException e) {
            LOG.warn("Failed to get Iceberg table {} partition info.", table.name(), e);
        }
        return partitions;
    }

    private static IcebergPartition generateIcebergPartition(Table table, StructLike row) {
        // row format :
        // 0. partitionData,
        // 1. spec_id,
        // 2. record_count,
        // 3. file_count,
        // 4. total_data_file_size_in_bytes,
        // 5. position_delete_record_count,
        // 6. position_delete_file_count,
        // 7. equality_delete_record_count,
        // 8. equality_delete_file_count,
        // 9. last_updated_at,
        // 10. last_updated_snapshot_id
        Preconditions.checkState(!table.spec().fields().isEmpty(), table.name() + " is not a partition table.");
        int specId = row.get(1, Integer.class);
        PartitionSpec partitionSpec = table.specs().get(specId);
        StructProjection partitionData = row.get(0, StructProjection.class);
        StringBuilder sb = new StringBuilder();
        List<String> partitionValues = Lists.newArrayList();
        List<String> transforms = Lists.newArrayList();
        long retainedPayloadBytes = 0L;
        for (int i = 0; i < partitionSpec.fields().size(); ++i) {
            PartitionField partitionField = partitionSpec.fields().get(i);
            Class<?> fieldClass = partitionSpec.javaClasses()[i];
            int fieldId = partitionField.fieldId();
            // Iceberg partition field id starts at PARTITION_DATA_ID_START,
            // So we can get the field index in partitionData using fieldId - PARTITION_DATA_ID_START
            int index = fieldId - PARTITION_DATA_ID_START;
            Object o = partitionData.get(index, fieldClass);
            String fieldValue = o == null ? null : o.toString();
            String fieldName = partitionField.name();
            sb.append(fieldName);
            sb.append("=");
            sb.append(fieldValue);
            sb.append("/");
            partitionValues.add(fieldValue);
            String transform = partitionField.transform().toString();
            transforms.add(transform);
            retainedPayloadBytes = MetaCacheWeightUtils.saturatedAdd(retainedPayloadBytes,
                    MetaCacheWeightUtils.estimatedStringBytes(fieldValue));
            retainedPayloadBytes = MetaCacheWeightUtils.saturatedAdd(retainedPayloadBytes,
                    MetaCacheWeightUtils.estimatedStringBytes(transform));
        }
        if (sb.length() > 0) {
            sb.delete(sb.length() - 1, sb.length());
        }
        String partitionName = sb.toString();
        retainedPayloadBytes = MetaCacheWeightUtils.saturatedAdd(retainedPayloadBytes,
                MetaCacheWeightUtils.estimatedStringBytes(partitionName));
        long recordCount = row.get(2, Long.class);
        long fileCount = row.get(3, Integer.class);
        long fileSizeInBytes = row.get(4, Long.class);
        // last_updated_at and last_updated_snapshot_id are optional, so we need to
        // handle the null case.
        long lastUpdateTime;
        long lastUpdateSnapShotId;
        try {
            lastUpdateTime = row.get(9, Long.class);
        } catch (NullPointerException e) {
            lastUpdateTime = 0;
        }
        try {
            lastUpdateSnapShotId = row.get(10, Long.class);
        } catch (NullPointerException e) {
            lastUpdateSnapShotId = UNKNOWN_SNAPSHOT_ID;
        }
        return new IcebergPartition(partitionName, specId, recordCount, fileSizeInBytes, fileCount,
            lastUpdateTime, lastUpdateSnapShotId, partitionValues, transforms, retainedPayloadBytes);
    }

    @VisibleForTesting
    public static Range<PartitionKey> getPartitionRange(String value, String transform, List<Column> partitionColumns)
            throws AnalysisException {
        // For NULL value, create a minimum partition for it.
        if (value == null) {
            // The sentinel is not a session-local timestamp; parsing year zero through a
            // positive timezone offset would underflow the supported timestamp range.
            PartitionKey nullLowKey = PartitionKey.createInfinityPartitionKey(partitionColumns, false);
            PartitionKey nullUpKey = nullLowKey.successor();
            return Range.closedOpen(nullLowKey, nullUpKey);
        }
        LocalDateTime epoch = Instant.EPOCH.atZone(ZoneId.of("UTC")).toLocalDateTime();
        LocalDateTime target;
        LocalDateTime lower;
        LocalDateTime upper;
        long longValue = Long.parseLong(value);
        switch (transform) {
            case HOUR:
                target = epoch.plusHours(longValue);
                lower = LocalDateTime.of(target.getYear(), target.getMonth(), target.getDayOfMonth(),
                    target.getHour(), 0, 0);
                upper = lower.plusHours(1);
                break;
            case DAY:
                target = epoch.plusDays(longValue);
                lower = LocalDateTime.of(target.getYear(), target.getMonth(), target.getDayOfMonth(), 0, 0, 0);
                upper = lower.plusDays(1);
                break;
            case MONTH:
                target = epoch.plusMonths(longValue);
                lower = LocalDateTime.of(target.getYear(), target.getMonth(), 1, 0, 0, 0);
                upper = lower.plusMonths(1);
                break;
            case YEAR:
                target = epoch.plusYears(longValue);
                lower = LocalDateTime.of(target.getYear(), Month.JANUARY, 1, 0, 0, 0);
                upper = lower.plusYears(1);
                break;
            default:
                throw new RuntimeException("Unsupported transform " + transform);
        }
        // Use proleptic years: year-of-era formatting aliases year zero to year one and empties its range.
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss");
        Column c = partitionColumns.get(0);
        Preconditions.checkState(c.getDataType().isDateLikeType(), "Only support date type partition column");
        if (c.getType().isDate() || c.getType().isDateV2()) {
            formatter = DateTimeFormatter.ofPattern("uuuu-MM-dd");
        } else if (c.getType().isTimeStampTz()) {
            // Iceberg time transforms count UTC intervals, independently of the query timezone.
            formatter = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss'+00:00'");
        }
        PartitionValue lowerValue = new PartitionValue(lower.format(formatter));
        PartitionValue upperValue = new PartitionValue(upper.format(formatter));
        PartitionKey lowKey = PartitionKey.createPartitionKey(Lists.newArrayList(lowerValue), partitionColumns);
        PartitionKey upperKey =  PartitionKey.createPartitionKey(Lists.newArrayList(upperValue), partitionColumns);
        return Range.closedOpen(lowKey, upperKey);
    }

    /**
     * Merge overlapped iceberg partitions into one Doris partition.
     */
    @VisibleForTesting
    public static Map<String, Set<String>> mergeOverlapPartitions(Map<String, PartitionItem> originPartitions) {
        List<Map.Entry<String, PartitionItem>> entries = sortPartitionMap(originPartitions);
        Map<String, Set<String>> map = Maps.newHashMap();
        for (int i = 0; i < entries.size() - 1; i++) {
            Range<PartitionKey> firstValue = entries.get(i).getValue().getItems();
            String firstKey = entries.get(i).getKey();
            Range<PartitionKey> secondValue = entries.get(i + 1).getValue().getItems();
            String secondKey = entries.get(i + 1).getKey();
            // If the first entry enclose the second one, remove the second entry and keep a record in the return map.
            // So we can track the iceberg partitions those contained by one Doris partition.
            while (i < entries.size() && firstValue.encloses(secondValue)) {
                originPartitions.remove(secondKey);
                map.putIfAbsent(firstKey, Sets.newHashSet(firstKey));
                String finalSecondKey = secondKey;
                map.computeIfPresent(firstKey, (key, value) -> {
                    value.add(finalSecondKey);
                    return value;
                });
                i++;
                if (i >= entries.size() - 1) {
                    break;
                }
                secondValue = entries.get(i + 1).getValue().getItems();
                secondKey = entries.get(i + 1).getKey();
            }
        }
        return map;
    }

    /**
     * Sort the given map entries by PartitionItem Range(LOW, HIGH)
     * When comparing two ranges, the one with smaller LOW value is smaller than the other one.
     * If two ranges have same values of LOW, the one with larger HIGH value is smaller.
     *
     * For now, we only support year, month, day and hour,
     * so it is impossible to have two partially intersect partitions.
     * One range is either enclosed by another or has no intersection at all with another.
     *
     *
     * For example, we have these 4 ranges:
     * [10, 20), [30, 40), [0, 30), [10, 15)
     *
     * After sort, they become:
     * [0, 30), [10, 20), [10, 15), [30, 40)
     */
    @VisibleForTesting
    public static List<Map.Entry<String, PartitionItem>> sortPartitionMap(Map<String, PartitionItem> originPartitions) {
        List<Map.Entry<String, PartitionItem>> entries = new ArrayList<>(originPartitions.entrySet());
        entries.sort(new RangeComparator());
        return entries;
    }

    public static class RangeComparator implements Comparator<Map.Entry<String, PartitionItem>> {
        @Override
        public int compare(Map.Entry<String, PartitionItem> p1, Map.Entry<String, PartitionItem> p2) {
            PartitionItem value1 = p1.getValue();
            PartitionItem value2 = p2.getValue();
            if (value1 instanceof RangePartitionItem && value2 instanceof RangePartitionItem) {
                Range<PartitionKey> items1 = value1.getItems();
                Range<PartitionKey> items2 = value2.getItems();
                if (!items1.hasLowerBound()) {
                    return -1;
                }
                if (!items2.hasLowerBound()) {
                    return 1;
                }
                PartitionKey upper1 = items1.upperEndpoint();
                PartitionKey lower1 = items1.lowerEndpoint();
                PartitionKey upper2 = items2.upperEndpoint();
                PartitionKey lower2 = items2.lowerEndpoint();
                int compareLow = lower1.compareTo(lower2);
                return compareLow == 0 ? upper2.compareTo(upper1) : compareLow;
            }
            return 0;
        }
    }

    public static IcebergSchemaCacheValue getSchemaCacheValue(ExternalTable dorisTable, IcebergSnapshotCacheValue sv) {
        if (useSessionCatalog(dorisTable)) {
            Table icebergTable = sv.getRetainedIcebergTable().orElseGet(() -> loadIcebergTableWithSession(dorisTable));
            return getSchemaCacheValue(dorisTable, sv.getSnapshot().getSchemaId(), sv, icebergTable);
        }
        Optional<Table> retainedTable = sv.getRetainedIcebergTable();
        return retainedTable.isPresent()
                ? getSchemaCacheValue(dorisTable, sv.getSnapshot().getSchemaId(), sv, retainedTable.get())
                : getSchemaCacheValue(dorisTable, sv.getSnapshot().getSchemaId());
    }

    public static IcebergSnapshotCacheValue getLatestSnapshotCacheValue(ExternalTable dorisTable) {
        useSessionCatalog(dorisTable);
        return icebergExternalMetaCache(dorisTable).getSnapshotCache(dorisTable);
    }

    /** The action must return metadata derived from the snapshot rather than retain its table. */
    public static <T> T withLatestSnapshotCacheValue(
            ExternalTable dorisTable, Function<IcebergSnapshotCacheValue, T> action) {
        useSessionCatalog(dorisTable);
        return icebergExternalMetaCache(dorisTable).withSnapshotCacheValue(dorisTable, action);
    }

    /** Project metadata from a pinned snapshot or one bounded latest-generation lease. */
    public static <T> T withSnapshotCacheValue(Optional<MvccSnapshot> snapshot,
            ExternalTable dorisTable, Function<IcebergSnapshotCacheValue, T> action) {
        Optional<IcebergSnapshotCacheValue> pinnedSnapshot = snapshot
                .filter(IcebergMvccSnapshot.class::isInstance)
                .map(IcebergMvccSnapshot.class::cast)
                .map(IcebergMvccSnapshot::getSnapshotCacheValue);
        if (pinnedSnapshot.isPresent()) {
            Preconditions.checkState(pinnedSnapshot.get().getIcebergTable().isPresent(),
                    "Pinned Iceberg snapshot does not retain its table generation");
            return action.apply(pinnedSnapshot.get());
        }
        return withLatestSnapshotCacheValue(dorisTable, action);
    }

    /** Derive all MV partition versions from one view without retaining an unbudgeted map. */
    public static Map<String, MTMVSnapshotIf> getPartitionSnapshots(ExternalTable dorisTable,
            Set<String> partitionNames, MTMVRefreshContext context, Optional<MvccSnapshot> snapshot)
            throws AnalysisException {
        Map<String, MTMVSnapshotIf> versions = new LinkedHashMap<>();
        if (partitionNames.isEmpty()) {
            return versions;
        }
        IcebergSnapshotCacheValue value = getSnapshotCacheValue(snapshot, dorisTable);
        IcebergPartitionInfo info = value.getPartitionInfo();
        for (String name : partitionNames) {
            try {
                versions.put(name, partitionSnapshotOf(name, info, value.getSnapshot().getSnapshotId()));
            } catch (AnalysisException e) {
                context.recordPartitionSnapshotFailure((MTMVRelatedTableIf) dorisTable, name, e);
            }
        }
        return versions;
    }

    public static MTMVSnapshotIf getPartitionSnapshot(String partitionName, IcebergSnapshotCacheValue value)
            throws AnalysisException {
        return partitionSnapshotOf(partitionName, value.getPartitionInfo(), value.getSnapshot().getSnapshotId());
    }

    private static MTMVSnapshotIf partitionSnapshotOf(String partitionName,
            IcebergPartitionInfo info, long tableSnapshotId) throws AnalysisException {
        long latestSnapshotId = info.getLatestSnapshotId(partitionName);
        // last_updated_snapshot_id can be absent; retain the table-snapshot fallback for MV refresh.
        if (latestSnapshotId <= 0) {
            if (tableSnapshotId <= 0) {
                throw new AnalysisException("can not find partition: " + partitionName
                        + ", and table snapshot ID is also invalid");
            }
            return new MTMVSnapshotIdSnapshot(tableSnapshotId);
        }
        return new MTMVSnapshotIdSnapshot(latestSnapshotId);
    }

    public static IcebergSnapshotCacheValue getSnapshotCacheValue(Optional<MvccSnapshot> snapshot,
            ExternalTable dorisTable) {
        if (snapshot.isPresent() && snapshot.get() instanceof IcebergMvccSnapshot) {
            return ((IcebergMvccSnapshot) snapshot.get()).getSnapshotCacheValue();
        }
        return getLatestSnapshotCacheValue(dorisTable);
    }

    public static IcebergSnapshotCacheValue getSnapshotCacheValue(
            Optional<TableSnapshot> tableSnapshot,
            ExternalTable dorisTable,
            Optional<TableScanParams> scanParams) {
        if (tableSnapshot.isPresent() || IcebergUtils.isIcebergBranchOrTag(scanParams)) {
            useSessionCatalog(dorisTable);
            // If a snapshot is specified, use the specified snapshot and the corresponding schema (not latest).
            // Resolve the generation once so the retained query-scoped table and the execution
            // context it is planned under always come from the same catalog generation.
            IcebergExternalMetaCache metaCache = icebergExternalMetaCache(dorisTable);
            IcebergTableCacheValue tableValue = metaCache.getTableCacheValue(dorisTable);
            Table icebergTable = metaCache.createQueryScopedTable(dorisTable, tableValue);
            IcebergTableQueryInfo info;
            try {
                info = getQuerySpecSnapshot(icebergTable, tableSnapshot, scanParams);
            } catch (UserException e) {
                throw new RuntimeException(e);
            }
            return newExplicitSnapshotValue(info, icebergTable, tableValue);
        }
        return getLatestSnapshotCacheValue(dorisTable);
    }

    /**
     * An explicit VERSION/TIME or branch/tag relation retains its query-scoped table exactly like
     * a latest projection retains the frozen generation, so the value must carry the generation's
     * captured execution context so planning never mixes this generation with live catalog state.
     */
    static IcebergSnapshotCacheValue newExplicitSnapshotValue(
            IcebergTableQueryInfo info, Table queryScopedTable, IcebergTableCacheValue generation) {
        Optional<Map<Integer, List<String>>> nameMapping;
        try {
            nameMapping = getNameMapping(queryScopedTable);
        } catch (UserException e) {
            throw new RuntimeException(e.getMessage(), e);
        }
        return new IcebergSnapshotCacheValue(
                IcebergPartitionInfo.empty(),
                new IcebergSnapshot(info.getSnapshotId(), info.getSchemaId()),
                nameMapping, queryScopedTable)
                .bindCapturedAuthenticator(generation.getAuthenticator())
                .bindRuntimeContext(generation.getRuntimeContext())
                .bindSchemaMappingOptions(generation.isEnableMappingVarbinary(),
                        generation.isEnableMappingTimestampTz())
                .bindSourceGeneration(generation);
    }

    public static List<Column> getIcebergSchema(ExternalTable dorisTable) {
        return getIcebergSchema(dorisTable, MvccUtil.getSnapshotFromContext(dorisTable));
    }

    public static List<Column> getIcebergSchema(ExternalTable dorisTable, Optional<MvccSnapshot> snapshot) {
        if (dorisTable instanceof IcebergExternalTable && dorisTable.isView()) {
            return getSchemaCacheValue(dorisTable, NEWEST_SCHEMA_ID).getSchema();
        }
        if (useSessionCatalog(dorisTable) && dorisTable.isView()) {
            return loadViewSchemaCacheValue(dorisTable, NEWEST_SCHEMA_ID).get().getSchema();
        }
        return withSnapshotCacheValue(snapshot, dorisTable,
                cacheValue -> getSchemaCacheValue(dorisTable, cacheValue).getSchema());
    }

    public static List<Column> getIcebergPartitionColumns(Optional<MvccSnapshot> snapshot, ExternalTable dorisTable) {
        return withSnapshotCacheValue(snapshot, dorisTable,
                snapshotValue -> getIcebergPartitionColumns(dorisTable, snapshotValue));
    }

    private static List<Column> getIcebergPartitionColumns(
            ExternalTable dorisTable, IcebergSnapshotCacheValue snapshotValue) {
        Optional<Table> snapshotTable = snapshotValue.getIcebergTable();
        if (snapshotTable.isPresent()) {
            // Schema ID alone cannot identify the partition spec; metadata-only evolution may keep
            // the same schema and snapshot IDs while changing spec(), so derive both from T0.
            return getSchemaCacheValue(dorisTable, snapshotValue.getSnapshot().getSchemaId(),
                    snapshotValue, snapshotTable.get()).getPartitionColumns();
        }
        return getSchemaCacheValue(dorisTable, snapshotValue).getPartitionColumns();
    }

    public static Map<String, PartitionItem> getIcebergPartitionItems(Optional<MvccSnapshot> snapshot,
            ExternalTable dorisTable) {
        return getSnapshotCacheValue(snapshot, dorisTable).getPartitionInfo().getNameToPartitionItem();
    }

    public static View getIcebergView(ExternalTable dorisTable) {
        if (useSessionCatalog(dorisTable)) {
            return loadIcebergViewWithSession(dorisTable);
        }
        return icebergExternalMetaCache(dorisTable).getIcebergView(dorisTable);
    }

    public static Optional<SchemaCacheValue> loadSchemaCacheValue(
            ExternalTable dorisTable, long schemaId, boolean isView) {
        return loadSchemaCacheValue(dorisTable, schemaId, isView, null);
    }

    public static Optional<SchemaCacheValue> loadSchemaCacheValue(
            ExternalTable dorisTable, long schemaId, boolean isView, Table retainedTable) {
        return isView
                ? loadViewSchemaCacheValue(dorisTable, schemaId)
                : retainedTable == null
                        ? loadTableSchemaCacheValue(dorisTable, schemaId)
                        : Optional.of(buildTableSchemaCacheValue(dorisTable, schemaId, retainedTable));
    }

    static IcebergSchemaCacheValue buildTableSchemaCacheValue(ExternalTable dorisTable, long schemaId,
            Table icebergTable, ExecutionAuthenticator authenticator,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) {
        List<Column> schema = getSchema(dorisTable, schemaId, false, icebergTable, authenticator,
                enableMappingVarbinary, enableMappingTimestampTz);
        return buildTableSchemaCacheValue(icebergTable, schema);
    }

    static IcebergSchemaCacheValue buildViewSchemaCacheValue(View icebergView, long schemaId,
            boolean enableMappingVarbinary, boolean enableMappingTimestampTz) {
        Schema schema = schemaId == NEWEST_SCHEMA_ID
                ? icebergView.schema() : icebergView.schemas().get((int) schemaId);
        Preconditions.checkNotNull(schema, "Schema for Iceberg view %s is null", icebergView.name());
        return new IcebergSchemaCacheValue(
                parseSchema(schema, enableMappingVarbinary, enableMappingTimestampTz), Lists.newArrayList());
    }

    private static Optional<SchemaCacheValue> loadViewSchemaCacheValue(ExternalTable dorisTable, long schemaId) {
        List<Column> schema = IcebergUtils.getSchema(dorisTable, schemaId, true, null);
        return Optional.of(new IcebergSchemaCacheValue(schema, Lists.newArrayList()));
    }

    private static Optional<SchemaCacheValue> loadTableSchemaCacheValue(ExternalTable dorisTable, long schemaId) {
        return Optional.of(IcebergUtils.withIcebergTable(dorisTable,
                icebergTable -> buildTableSchemaCacheValue(dorisTable, schemaId, icebergTable)));
    }

    private static IcebergSchemaCacheValue buildTableSchemaCacheValue(ExternalTable dorisTable, long schemaId,
            Table icebergTable) {
        List<Column> schema = IcebergUtils.getSchema(dorisTable, schemaId, false, icebergTable);
        return buildTableSchemaCacheValue(icebergTable, schema);
    }

    private static IcebergSchemaCacheValue buildTableSchemaCacheValue(Table icebergTable, List<Column> schema) {
        // get table partition column info
        List<Column> tmpColumns = Lists.newArrayList();
        PartitionSpec spec = icebergTable.spec();
        for (PartitionField field : spec.fields()) {
            for (Column c : schema) {
                if (c.getUniqueId() == field.sourceId()) {
                    tmpColumns.add(c);
                    break;
                }
            }
        }
        return new IcebergSchemaCacheValue(schema, tmpColumns);
    }

    /**
     * Extract the Iceberg name mapping while retaining the distinction between an absent property
     * and a valid (possibly empty) mapping.
     *
     * <p>A property that is present but cannot be parsed is a metadata fault rather than an absent
     * mapping. Iceberg readers refuse such tables outright (Spark's {@code BaseReader} parses
     * {@code schema.name-mapping.default} while constructing the file reader), so Doris reports the
     * fault instead of silently degrading to the current column names. Degrading hides renamed
     * columns behind NULLs when reading data files without field ids, and can even return wrong
     * values once a column name has been reused.
     *
     * @throws UserException if the property is present but cannot be parsed as a name mapping
     */
    public static Optional<Map<Integer, List<String>>> getNameMapping(Table icebergTable)
            throws UserException {
        String nameMappingJson = icebergTable.properties().get(TableProperties.DEFAULT_NAME_MAPPING);
        if (nameMappingJson == null || nameMappingJson.isEmpty()) {
            return Optional.empty();
        }
        try {
            NameMapping mapping = NameMappingParser.fromJson(nameMappingJson);
            if (mapping == null) {
                return Optional.empty();
            }
            Map<Integer, List<String>> result = new HashMap<>();
            extractMappingsFromNameMapping(mapping.asMappedFields(), result);
            return Optional.of(result);
        } catch (Exception e) {
            LOG.warn("Failed to parse name mapping of table {}", icebergTable.name(), e);
            throw new UserException(String.format(
                    "Invalid table property '%s' of Iceberg table %s: %s. "
                            + "The value must be an Iceberg name mapping JSON array; please fix or drop "
                            + "the property (for example with ALTER TABLE ... UNSET TBLPROPERTIES in "
                            + "Spark) and refresh the table.",
                    TableProperties.DEFAULT_NAME_MAPPING, icebergTable.name(),
                    ExceptionUtils.getRootCauseMessage(e)), e);
        }
    }

    private static void extractMappingsFromNameMapping(
            MappedFields mappingFields, Map<Integer, List<String>> result) {
        if (mappingFields == null) {
            return;
        }
        for (MappedField mappedField : mappingFields.fields()) {
            // Iceberg permits id-less wrapper entries; only their nested ID-bearing aliases can
            // participate in Doris field-id lookup and in the immutable snapshot cache.
            if (mappedField.id() != null) {
                result.put(mappedField.id(), new ArrayList<>(mappedField.names()));
            }
            extractMappingsFromNameMapping(mappedField.nestedMapping(), result);
        }
    }

    private static Table loadIcebergTableWithSession(ExternalTable dorisTable) {
        return icebergExternalMetaCache(dorisTable).getIcebergTable(dorisTable);
    }

    private static View loadIcebergViewWithSession(ExternalTable dorisTable) {
        IcebergExternalCatalog catalog = (IcebergExternalCatalog) dorisTable.getCatalog();
        IcebergMetadataOps ops = (IcebergMetadataOps) catalog.getMetadataOps();
        return (View) ops.loadView(SessionContext.current(), dorisTable.getRemoteDbName(), dorisTable.getRemoteName());
    }

    static boolean useSessionCatalog(ExternalTable dorisTable) {
        // Defer to the catalog's single session decision (IcebergUserSessionCatalog): false when dynamic
        // identity is off, true when on and the request carries a delegated credential, and it throws when
        // dynamic identity is on but the request has no credential (no shared identity to borrow).
        return dorisTable.getCatalog() instanceof IcebergUserSessionCatalog
                && ((IcebergUserSessionCatalog) dorisTable.getCatalog()).useSessionCatalog(SessionContext.current());
    }

    public static boolean isIcebergRowLineageColumn(Column column) {
        return column.nameEquals(IcebergUtils.ICEBERG_ROW_ID_COL, false)
                || column.nameEquals(IcebergUtils.ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL, false);
    }

    public static boolean isIcebergRowLineageColumn(String columnName) {
        return IcebergUtils.ICEBERG_ROW_ID_COL.equalsIgnoreCase(columnName)
                || IcebergUtils.ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL.equalsIgnoreCase(columnName);
    }

    public static List<Column> appendRowLineageColumnsForV3(List<Column> schema, Table table) {
        if (getFormatVersion(table) < ICEBERG_ROW_LINEAGE_MIN_VERSION) {
            return schema;
        }
        List<Column> newSchema = Lists.newArrayList(schema);

        Column rowIdColumn = new Column(ICEBERG_ROW_ID_COL, Type.BIGINT, true);
        rowIdColumn.setUniqueId(2147483540);
        rowIdColumn.setIsVisible(false);
        newSchema.add(rowIdColumn);

        Column lastUpdatedSequenceNumberColumn =
                new Column(ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL, Type.BIGINT, true);
        lastUpdatedSequenceNumberColumn.setUniqueId(2147483539);
        lastUpdatedSequenceNumberColumn.setIsVisible(false);
        newSchema.add(lastUpdatedSequenceNumberColumn);

        return newSchema;
    }

    public static Schema appendRowLineageFieldsForV3(Schema schema) {
        return TypeUtil.join(schema, new Schema(
                MetadataColumns.ROW_ID, MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER));
    }

    public static boolean shouldCollectColumnStats(Table table, Schema writerSchema) {
        return shouldCollectColumnStats(
                writerSchema, MetricsConfig.forTable(table), getFileFormat(table));
    }

    public static boolean shouldCollectColumnStats(
            Schema writerSchema, MetricsConfig metricsConfig, FileFormat fileFormat) {
        if (fileFormat == FileFormat.ORC) {
            // Match the footer collectors: ORC reports top-level collection counts, while Parquet reports leaf fields.
            return writerSchema.columns().stream()
                    .anyMatch(field -> MetricsUtil.metricsMode(writerSchema, metricsConfig, field.fieldId())
                            != MetricsModes.None.get());
        }
        return TypeUtil.indexById(writerSchema.asStruct()).values().stream()
                // Iceberg Variant is primitive-like for Parquet metrics, but deliberately does
                // not implement Type.PrimitiveType. Its unshredded metadata leaf still provides
                // logical value/null counts for the Variant field.
                .filter(field -> field.type().isPrimitiveType() || field.type().isVariantType())
                .anyMatch(field -> MetricsUtil.metricsMode(writerSchema, metricsConfig, field.fieldId())
                        != MetricsModes.None.get());
    }

    public static int getFormatVersion(Table table) {
        int formatVersion = 2; // default format version : 2
        if (table instanceof HasTableOperations) {
            // TransactionTable exposes the real format version through operations, not table properties.
            formatVersion = ((HasTableOperations) table).operations().current().formatVersion();
        } else if (table != null && table.properties() != null) {
            String version = table.properties().get(TableProperties.FORMAT_VERSION);
            if (version != null) {
                try {
                    formatVersion = Integer.parseInt(version);
                } catch (NumberFormatException ignored) {
                    // keep default value
                }
            }
        }
        return formatVersion;
    }

    public static String showCreateView(IcebergExternalTable icebergExternalTable) {
        return String.format("CREATE VIEW `%s` AS ", icebergExternalTable.getName())
                +
                icebergExternalTable.getViewText();
    }

    public static boolean isManifestCacheEnabled(ExternalCatalog catalog) {
        CacheSpec spec = CacheSpec.fromProperties(catalog.getProperties(), CacheSpec.propertySpecBuilder()
                .enable(IcebergExternalCatalog.ICEBERG_MANIFEST_CACHE_ENABLE,
                        IcebergExternalCatalog.DEFAULT_ICEBERG_MANIFEST_CACHE_ENABLE)
                .ttl(IcebergExternalCatalog.ICEBERG_MANIFEST_CACHE_TTL_SECOND,
                        IcebergExternalCatalog.DEFAULT_ICEBERG_MANIFEST_CACHE_TTL_SECOND)
                .capacity(IcebergExternalCatalog.ICEBERG_MANIFEST_CACHE_CAPACITY,
                        IcebergExternalCatalog.DEFAULT_ICEBERG_MANIFEST_CACHE_CAPACITY)
                .build());
        return CacheSpec.isCacheEnabled(spec.isEnable(), spec.getTtlSecond(), spec.getCapacity());
    }

}
