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

package org.apache.doris.analysis;

import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.HdfsResource;
import org.apache.doris.catalog.MapType;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.Resource;
import org.apache.doris.catalog.S3Resource;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.StructField;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.FeNameFormat;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.ParseUtil;
import org.apache.doris.common.util.PrintableMap;
import org.apache.doris.common.util.S3Util;
import org.apache.doris.datasource.property.common.AwsCredentialsProviderMode;
import org.apache.doris.datasource.property.fileformat.CsvFileFormatProperties;
import org.apache.doris.datasource.property.fileformat.FileFormatProperties;
import org.apache.doris.datasource.property.fileformat.ParquetFileFormatProperties;
import org.apache.doris.datasource.property.storage.HdfsProperties;
import org.apache.doris.datasource.property.storage.HdfsPropertiesUtils;
import org.apache.doris.datasource.property.storage.ObjectStorageProperties;
import org.apache.doris.datasource.property.storage.S3Properties;
import org.apache.doris.datasource.property.storage.StorageProperties;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TParquetDataType;
import org.apache.doris.thrift.TParquetRepetitionType;
import org.apache.doris.thrift.TParquetSchema;
import org.apache.doris.thrift.TResultFileSinkOptions;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.base.Utf8;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.primitives.Ints;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

// For syntax select * from tbl INTO OUTFILE xxxx
public class OutFileClause {
    private static final Logger LOG = LogManager.getLogger(OutFileClause.class);

    private static final int S3_KEY_MAX_BYTES = 1024;
    // VFileResultWriter appends two hex longs separated by '-', '_', an int index and '.'.
    // Padding is a minimum width, so reserve all ten digits even when the first file uses only one.
    private static final int S3_GENERATED_NAME_BYTES = 16 + 1 + 16 + 1 + 10 + 1;
    private static final Pattern S3_PATH_STYLE = Pattern.compile("true|false", Pattern.CASE_INSENSITIVE);
    private static final Pattern S3_RESOURCE_FILE_SUFFIX =
            Pattern.compile("[\\p{L}\\p{N}_-]+(?:\\.[\\p{L}\\p{N}_-]+)*+");

    public static final List<String> RESULT_COL_NAMES = Lists.newArrayList();
    public static final List<Type> RESULT_COL_TYPES = Lists.newArrayList();
    public static final Map<String, TParquetRepetitionType> PARQUET_REPETITION_TYPE_MAP = Maps.newHashMap();
    public static final Map<String, TParquetDataType> PARQUET_DATA_TYPE_MAP = Maps.newHashMap();
    public static final Set<String> ORC_DATA_TYPE = Sets.newHashSet();
    public static final String FILE_NUMBER = "FileNumber";
    public static final String TOTAL_ROWS = "TotalRows";
    public static final String FILE_SIZE = "FileSize";
    public static final String URL = "URL";
    public static final String WRITE_TIME_SEC = "WriteTimeSec";
    public static final String WRITE_SPEED_KB = "WriteSpeedKB";

    static {
        RESULT_COL_NAMES.add(FILE_NUMBER);
        RESULT_COL_NAMES.add(TOTAL_ROWS);
        RESULT_COL_NAMES.add(FILE_SIZE);
        RESULT_COL_NAMES.add(URL);
        RESULT_COL_NAMES.add(WRITE_TIME_SEC);
        RESULT_COL_NAMES.add(WRITE_SPEED_KB);

        RESULT_COL_TYPES.add(ScalarType.createType(PrimitiveType.INT));
        RESULT_COL_TYPES.add(ScalarType.createType(PrimitiveType.BIGINT));
        RESULT_COL_TYPES.add(ScalarType.createType(PrimitiveType.BIGINT));
        RESULT_COL_TYPES.add(ScalarType.createType(PrimitiveType.VARCHAR));
        RESULT_COL_TYPES.add(ScalarType.createType(PrimitiveType.VARCHAR));
        RESULT_COL_TYPES.add(ScalarType.createType(PrimitiveType.VARCHAR));

        PARQUET_REPETITION_TYPE_MAP.put("required", TParquetRepetitionType.REQUIRED);
        PARQUET_REPETITION_TYPE_MAP.put("repeated", TParquetRepetitionType.REPEATED);
        PARQUET_REPETITION_TYPE_MAP.put("optional", TParquetRepetitionType.OPTIONAL);

        PARQUET_DATA_TYPE_MAP.put("boolean", TParquetDataType.BOOLEAN);
        PARQUET_DATA_TYPE_MAP.put("int32", TParquetDataType.INT32);
        PARQUET_DATA_TYPE_MAP.put("int64", TParquetDataType.INT64);
        PARQUET_DATA_TYPE_MAP.put("int96", TParquetDataType.INT96);
        PARQUET_DATA_TYPE_MAP.put("byte_array", TParquetDataType.BYTE_ARRAY);
        PARQUET_DATA_TYPE_MAP.put("float", TParquetDataType.FLOAT);
        PARQUET_DATA_TYPE_MAP.put("double", TParquetDataType.DOUBLE);
        PARQUET_DATA_TYPE_MAP.put("fixed_len_byte_array", TParquetDataType.FIXED_LEN_BYTE_ARRAY);

        ORC_DATA_TYPE.add("bigint");
        ORC_DATA_TYPE.add("boolean");
        ORC_DATA_TYPE.add("double");
        ORC_DATA_TYPE.add("float");
        ORC_DATA_TYPE.add("int");
        ORC_DATA_TYPE.add("smallint");
        ORC_DATA_TYPE.add("string");
        ORC_DATA_TYPE.add("tinyint");
    }

    public static final String LOCAL_FILE_PREFIX = "file:///";
    private static final String HDFS_FILE_PREFIX = "hdfs://";
    private static final String BROKER_PROP_PREFIX = "broker.";
    private static final String PROP_S3_RESOURCE = "s3.resource";
    public static final String PROP_BROKER_NAME = "broker.name";
    public static final String PROP_COLUMN_SEPARATOR = "column_separator";
    public static final String PROP_LINE_DELIMITER = "line_delimiter";
    public static final String PROP_MAX_FILE_SIZE = "max_file_size";
    private static final String PROP_SUCCESS_FILE_NAME = "success_file_name";
    public static final String PROP_DELETE_EXISTING_FILES = "delete_existing_files";
    public static final String PROP_FILE_SUFFIX = "file_suffix";
    public static final String PROP_WITH_BOM = "with_bom";
    public static final String PROP_FILE_NAME_PADDING = "file_name_padding";

    private static final String SCHEMA = "schema";

    private static final long DEFAULT_MAX_FILE_SIZE_BYTES = 1 * 1024 * 1024 * 1024; // 1GB
    private static final long MIN_FILE_SIZE_BYTES = 5 * 1024 * 1024L; // 5MB
    // Upper bound on the zero-padding width for the per-file index in output file
    // names. _file_idx on the BE is a 32-bit int, so 10 digits covers its full range.
    private static final int MAX_FILE_NAME_PADDING = 10;

    private String filePath;
    private Map<String, String> properties;

    private long maxFileSizeBytes = DEFAULT_MAX_FILE_SIZE_BYTES;
    private boolean deleteExistingFiles = false;
    private String fileSuffix = "";
    private boolean withBom = false;
    private int fileNamePadding = 0;
    private BrokerDesc brokerDesc = null;
    // True if result is written to local disk.
    // If set to true, the brokerDesc must be null.
    private boolean isLocalOutput = false;
    private String successFileName = "";

    private List<TParquetSchema> parquetSchemas = new ArrayList<>();

    private List<Pair<String, String>> orcSchemas = new ArrayList<>();

    private boolean isAnalyzed = false;

    private FileFormatProperties fileFormatProperties;

    public OutFileClause(String filePath, String format, Map<String, String> properties) {
        this.filePath = filePath;
        this.properties = properties;
        this.isAnalyzed = false;
        if (Strings.isNullOrEmpty(format)) {
            fileFormatProperties = FileFormatProperties.createFileFormatProperties("csv");
        } else {
            fileFormatProperties = FileFormatProperties.createFileFormatProperties(format.toLowerCase());
        }
    }

    public OutFileClause(OutFileClause other) {
        this.filePath = other.filePath;
        this.fileFormatProperties = other.fileFormatProperties;
        this.properties = other.properties == null ? null : Maps.newHashMap(other.properties);
        this.isAnalyzed = other.isAnalyzed;
    }

    public String getColumnSeparator() {
        return ((CsvFileFormatProperties) fileFormatProperties).getColumnSeparator();
    }

    public String getLineDelimiter() {
        return ((CsvFileFormatProperties) fileFormatProperties).getLineDelimiter();
    }

    public String getHeaderType() {
        return ((CsvFileFormatProperties) fileFormatProperties).getHeaderType();
    }

    public TFileFormatType getFileFormatType() {
        return fileFormatProperties.getFileFormatType();
    }

    public long getMaxFileSizeBytes() {
        return maxFileSizeBytes;
    }

    public boolean shouldDeleteExistingFiles() {
        return deleteExistingFiles;
    }

    public BrokerDesc getBrokerDesc() {
        return brokerDesc;
    }

    public List<TParquetSchema> getParquetSchemas() {
        return parquetSchemas;
    }

    public void analyze(List<Expr> resultExprs, List<String> colLabels) throws UserException {
        if (isAnalyzed) {
            // If the query stmt is rewritten, the whole stmt will be analyzed again.
            // But some of fields in this OutfileClause has been changed,
            // such as `filePath`'s schema header has been removed.
            // So OutfileClause does not support to be analyzed again.
            return;
        }
        if (resultExprs.stream().anyMatch(expr -> expr.getType().typeContainsFile())) {
            throw new AnalysisException("OUTFILE does not support FILE");
        }
        analyzeFilePath();

        analyzeProperties();

        if (brokerDesc != null && isLocalOutput) {
            throw new AnalysisException("No need to specify BROKER properties in OUTFILE clause for local file output");
        } else if (brokerDesc == null && !isLocalOutput) {
            throw new AnalysisException("Please specify BROKER properties or check your local file path.");
        }
        isAnalyzed = true;

        if (isParquetFormat()) {
            analyzeForParquetFormat(resultExprs, colLabels);
        } else if (isOrcFormat()) {
            analyzeForOrcFormat(resultExprs, colLabels);
        }
    }

    private void genOrcSchema(List<Expr> resultExprs, List<String> colLabels) throws AnalysisException {
        Preconditions.checkState(this.orcSchemas.isEmpty());
        for (int i = 0; i < resultExprs.size(); ++i) {
            Expr expr = resultExprs.get(i);
            String type = dorisTypeToOrcTypeMap(expr.getType());
            orcSchemas.add(Pair.of(colLabels.get(i), type));
        }
    }

    private String dorisTypeToOrcTypeMap(Type dorisType) throws AnalysisException {
        String orcType = "";
        switch (dorisType.getPrimitiveType()) {
            case NULL_TYPE:
                orcType = "tinyint";
                break;
            case BOOLEAN:
            case TINYINT:
            case SMALLINT:
            case INT:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case STRING:
                orcType = dorisType.getPrimitiveType().toString().toLowerCase();
                break;
            case HLL:
            case BITMAP:
            case QUANTILE_STATE:
            case VARBINARY:
            case UUID:
                orcType = "binary";
                break;
            case DATEV2:
                orcType = "date";
                break;
            case DATETIMEV2:
                orcType = "timestamp";
                break;
            case TIMESTAMPTZ:
                orcType = "timestamp with local time zone";
                break;
            case CHAR:
                orcType = "char(" + dorisType.getLength() + ")";
                break;
            case VARCHAR:
                orcType = "varchar(" + dorisType.getLength() + ")";
                break;
            case IPV4:
                orcType = "int";
                break;
            case LARGEINT:
            case DATE:
            case DATETIME:
            case IPV6:
            case VARIANT:
            case JSONB:
                orcType = "string";
                break;
            case DECIMALV2:
                if (!dorisType.isWildcardDecimal()) {
                    orcType = String.format("decimal(%d, 9)", ScalarType.MAX_DECIMAL128_PRECISION);
                } else {
                    throw new AnalysisException("currently ORC writer do not support WildcardDecimal!");
                }
                break;
            case DECIMAL32:
            case DECIMAL64:
            case DECIMAL128:
                if (!dorisType.isWildcardDecimal()) {
                    orcType = String.format("decimal(%d, %d)", ((ScalarType) dorisType).getPrecision(),
                            ((ScalarType) dorisType).decimalScale());
                } else {
                    throw new AnalysisException("currently ORC outfile do not support WildcardDecimal!");
                }
                break;
            case STRUCT: {
                StructType structType = (StructType) dorisType;

                StringBuilder sb = new StringBuilder();
                sb.append("struct<");
                for (int i = 0; i < structType.getFields().size(); ++i) {
                    if (i != 0) {
                        sb.append(",");
                    }
                    StructField field = structType.getFields().get(i);
                    sb.append(field.getName())
                            .append(":")
                            .append(dorisTypeToOrcTypeMap(field.getType()));
                }
                sb.append(">");
                orcType = sb.toString();
                break;
            }
            case MAP: {
                MapType mapType = (MapType) dorisType;
                StringBuilder sb = new StringBuilder();
                sb.append("map<")
                        .append(dorisTypeToOrcTypeMap(mapType.getKeyType()))
                        .append(",")
                        .append(dorisTypeToOrcTypeMap(mapType.getValueType()));
                sb.append(">");
                orcType = sb.toString();
                break;
            }
            case ARRAY: {
                StringBuilder sb = new StringBuilder();
                ArrayType arrayType = (ArrayType) dorisType;
                sb.append("array<")
                        .append(dorisTypeToOrcTypeMap(arrayType.getItemType()))
                        .append(">");
                orcType = sb.toString();
                break;
            }
            default:
                throw new AnalysisException("currently orc do not support column type: "
                        + dorisType.getPrimitiveType());
        }
        return orcType;
    }

    private String serializeOrcSchema() {
        StringBuilder sb = new StringBuilder();
        sb.append("struct<");
        this.orcSchemas.forEach(pair -> sb.append(pair.first + ":" + pair.second + ","));
        if (!this.orcSchemas.isEmpty()) {
            return sb.substring(0, sb.length() - 1) + ">";
        } else {
            return sb.toString() + ">";
        }
    }

    private void analyzeForOrcFormat(List<Expr> resultExprs, List<String> colLabels) throws AnalysisException {
        if (this.orcSchemas.isEmpty()) {
            genOrcSchema(resultExprs, colLabels);
        }
        // check schema number
        if (resultExprs.size() != this.orcSchemas.size()) {
            throw new AnalysisException("Orc schema number does not equal to select item number");
        }
        // check type
        for (int i = 0; i < this.orcSchemas.size(); ++i) {
            Pair<String, String> schema = this.orcSchemas.get(i);
            Type resultType = resultExprs.get(i).getType();
            switch (resultType.getPrimitiveType()) {
                case NULL_TYPE:
                    checkOrcType(schema.second, "tinyint", true, resultType.getPrimitiveType().toString());
                    break;
                case BOOLEAN:
                case TINYINT:
                case SMALLINT:
                case INT:
                case BIGINT:
                case FLOAT:
                case DOUBLE:
                case STRING:
                    checkOrcType(schema.second, resultType.getPrimitiveType().toString().toLowerCase(), true,
                            resultType.getPrimitiveType().toString());
                    break;
                case DATEV2:
                    checkOrcType(schema.second, "date", true, resultType.getPrimitiveType().toString());
                    break;
                case DATETIMEV2:
                    checkOrcType(schema.second, "timestamp", true, resultType.getPrimitiveType().toString());
                    break;
                case TIMESTAMPTZ:
                    checkOrcType(schema.second, "timestamp with local time zone", true,
                            resultType.getPrimitiveType().toString());
                    break;
                case CHAR:
                    checkOrcType(schema.second, "char", false, resultType.getPrimitiveType().toString());
                    break;
                case VARCHAR:
                    checkOrcType(schema.second, "varchar", false, resultType.getPrimitiveType().toString());
                    break;
                case IPV4:
                    checkOrcType(schema.second, "int", false, resultType.getPrimitiveType().toString());
                    break;
                case LARGEINT:
                case DATE:
                case DATETIME:
                case IPV6:
                case VARIANT:
                case JSONB:
                    checkOrcType(schema.second, "string", true, resultType.getPrimitiveType().toString());
                    break;
                case DECIMAL32:
                case DECIMAL64:
                case DECIMAL128:
                case DECIMALV2:
                    checkOrcType(schema.second, "decimal", false, resultType.getPrimitiveType().toString());
                    break;
                case HLL:
                case BITMAP:
                case QUANTILE_STATE:
                case VARBINARY:
                case UUID:
                    checkOrcType(schema.second, "binary", true, resultType.getPrimitiveType().toString());
                    break;
                case STRUCT:
                    checkOrcType(schema.second, "struct", false, resultType.getPrimitiveType().toString());
                    break;
                case MAP:
                    checkOrcType(schema.second, "map", false, resultType.getPrimitiveType().toString());
                    break;
                case ARRAY:
                    checkOrcType(schema.second, "array", false, resultType.getPrimitiveType().toString());
                    break;
                default:
                    throw new AnalysisException("Orc format does not support column type: "
                            + resultType.getPrimitiveType());
            }
        }
    }

    private void checkOrcType(String orcType, String expectType, boolean isEqual, String dorisType)
            throws AnalysisException {
        if (isEqual) {
            if (orcType.equals(expectType)) {
                return;
            }
        } else {
            if (orcType.startsWith(expectType)) {
                return;
            }
        }
        throw new AnalysisException("project field type is " + dorisType
                + ", should use " + expectType + ", but the definition type is " + orcType);
    }

    private void analyzeForParquetFormat(List<Expr> resultExprs, List<String> colLabels) throws AnalysisException {
        if (this.parquetSchemas.isEmpty()) {
            genParquetColumnName(resultExprs, colLabels);
        }
        // check schema number
        if (resultExprs.size() != this.parquetSchemas.size()) {
            throw new AnalysisException("Parquet schema number does not equal to select item number");
        }
    }

    private void genParquetColumnName(List<Expr> resultExprs, List<String> colLabels) throws AnalysisException {
        for (int i = 0; i < resultExprs.size(); ++i) {
            TParquetSchema parquetSchema = new TParquetSchema();
            parquetSchema.schema_column_name = colLabels.get(i);
            parquetSchemas.add(parquetSchema);
        }
    }

    private void analyzeFilePath() throws AnalysisException {
        if (Strings.isNullOrEmpty(filePath)) {
            throw new AnalysisException("Must specify file in OUTFILE clause");
        }

        if (filePath.startsWith(LOCAL_FILE_PREFIX)) {
            if (!Config.enable_outfile_to_local) {
                throw new AnalysisException("Exporting results to local disk is not allowed."
                        + " To enable this feature, you need to add `enable_outfile_to_local=true`"
                        + " in fe.conf and restart FE");
            }
            isLocalOutput = true;
            filePath = filePath.substring(LOCAL_FILE_PREFIX.length() - 1); // leave last '/'
        } else {
            isLocalOutput = false;
        }
        if (properties != null) {
            String namePrefix = properties.containsKey(PROP_BROKER_NAME)
                    ? BROKER_PROP_PREFIX + HdfsResource.DSF_NAMESERVICES : HdfsResource.DSF_NAMESERVICES;
            String dfsNameServices = properties.getOrDefault(namePrefix, "");
            if (!Strings.isNullOrEmpty(dfsNameServices) && !filePath.contains(dfsNameServices)) {
                filePath = filePath.replace(HDFS_FILE_PREFIX, HDFS_FILE_PREFIX + dfsNameServices);
            }
        }
        if (properties != null && properties.keySet().stream().anyMatch(PROP_S3_RESOURCE::equalsIgnoreCase)) {
            // The object store consumes a literal key. Check its segments in analyzeS3Resource.
            return;
        }
        // delete repeated '/'
        try {
            filePath = new URI(filePath).normalize().toString();
        } catch (URISyntaxException e) {
            throw new AnalysisException("Can not normalize the URI, error: " + e.getMessage());
        }
        if (Strings.isNullOrEmpty(filePath)) {
            throw new AnalysisException("Must specify file in OUTFILE clause");
        }
    }

    private void analyzeProperties() throws UserException {
        if (properties == null || properties.isEmpty()) {
            return;
        }
        // Copy the properties, because we will remove the key from properties.
        Map<String, String> copiedProps = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        copiedProps.putAll(properties);

        boolean useResource = copiedProps.containsKey(PROP_S3_RESOURCE);
        if (!useResource) {
            analyzeBrokerDesc(copiedProps);
        }

        fileFormatProperties.analyzeFileFormatProperties(copiedProps, true);
        // check if compression type for csv is supported
        if (fileFormatProperties instanceof CsvFileFormatProperties) {
            CsvFileFormatProperties csvFileFormatProperties = (CsvFileFormatProperties) fileFormatProperties;
            csvFileFormatProperties.checkSupportedCompressionType(true);
        }

        if (copiedProps.containsKey(PROP_MAX_FILE_SIZE)) {
            maxFileSizeBytes = ParseUtil.analyzeDataVolume(copiedProps.get(PROP_MAX_FILE_SIZE));
            if (maxFileSizeBytes < MIN_FILE_SIZE_BYTES) {
                throw new AnalysisException("max file size should larger than 5MB. Given: " + maxFileSizeBytes);
            }
            copiedProps.remove(PROP_MAX_FILE_SIZE);
        }

        if (copiedProps.containsKey(PROP_DELETE_EXISTING_FILES)) {
            deleteExistingFiles = Boolean.parseBoolean(copiedProps.get(PROP_DELETE_EXISTING_FILES));
            if (deleteExistingFiles && !Config.enable_delete_existing_files) {
                throw new AnalysisException("Deleting existing files is not allowed."
                        + " To enable this feature, you need to add `enable_delete_existing_files=true`"
                        + " in fe.conf");
            }
            if (deleteExistingFiles && isLocalOutput) {
                throw new AnalysisException("Local file system does not support delete existing files");
            }
            copiedProps.remove(PROP_DELETE_EXISTING_FILES);
        }

        if (copiedProps.containsKey(PROP_FILE_SUFFIX)) {
            fileSuffix = copiedProps.get(PROP_FILE_SUFFIX);
            copiedProps.remove(PROP_FILE_SUFFIX);
        }

        if (copiedProps.containsKey(PROP_WITH_BOM)) {
            withBom = Boolean.valueOf(copiedProps.get(PROP_WITH_BOM)).booleanValue();
            copiedProps.remove(PROP_WITH_BOM);
        }

        if (copiedProps.containsKey(PROP_FILE_NAME_PADDING)) {
            try {
                fileNamePadding = Integer.parseInt(copiedProps.get(PROP_FILE_NAME_PADDING));
            } catch (NumberFormatException e) {
                throw new AnalysisException(PROP_FILE_NAME_PADDING + " must be an integer. Given: "
                        + copiedProps.get(PROP_FILE_NAME_PADDING));
            }
            if (fileNamePadding < 0 || fileNamePadding > MAX_FILE_NAME_PADDING) {
                throw new AnalysisException(PROP_FILE_NAME_PADDING + " must be between 0 and "
                        + MAX_FILE_NAME_PADDING + ". Given: " + fileNamePadding);
            }
            copiedProps.remove(PROP_FILE_NAME_PADDING);
        }

        if (copiedProps.containsKey(PROP_SUCCESS_FILE_NAME)) {
            successFileName = copiedProps.get(PROP_SUCCESS_FILE_NAME);
            FeNameFormat.checkOutfileSuccessFileName("file name", successFileName);
            copiedProps.remove(PROP_SUCCESS_FILE_NAME);
        }

        if (fileFormatProperties.getFileFormatType() == TFileFormatType.FORMAT_PARQUET) {
            getParquetProperties(copiedProps);
        }

        if (fileFormatProperties.getFileFormatType() == TFileFormatType.FORMAT_ORC) {
            getOrcProperties(copiedProps);
        }

        if (useResource) {
            // Format and OUTFILE options have been consumed. Never merge arbitrary SQL properties
            // into a resource, even through legacy aliases for endpoints and credentials.
            String name = copiedProps.remove(PROP_S3_RESOURCE);
            if (isParquetFormat()) {
                copiedProps.remove(ParquetFileFormatProperties.ENABLE_INT96_TIMESTAMPS);
            }
            if (!copiedProps.isEmpty()) {
                throw new AnalysisException(copiedProps.keySet() + " cannot be combined with s3.resource");
            }
            analyzeS3Resource(name);
        }
    }

    private void analyzeS3Resource(String name) throws UserException {
        if (StringUtils.isBlank(name)) {
            throw new AnalysisException("s3.resource requires a non-empty resource name");
        }
        Env env = Env.getCurrentEnv();
        ConnectContext ctx = ConnectContext.get();
        if (ctx == null || !env.getAccessManager().checkResourcePriv(ctx, name, PrivPredicate.USAGE)) {
            throw new AnalysisException(ErrorCode.ERR_RESOURCE_ACCESS_DENIED_ERROR.formatErrorMsg(
                    PrivPredicate.USAGE.getPrivs().toString(), name));
        }
        Resource resource = env.getResourceMgr().getResource(name);
        if (resource == null) {
            throw new AnalysisException("Resource '" + name + "' does not exist");
        }
        if (!(resource instanceof S3Resource)) {
            throw new AnalysisException("Resource '" + name + "' must be an S3 resource");
        }

        Map<String, String> storage;
        resource.readLock();
        try {
            storage = resource.getCopiedProperties();
        } finally {
            resource.readUnlock();
        }
        normalizeS3Resource(storage);
        brokerDesc = new BrokerDesc(null, storage);
        if (brokerDesc.getStorageType() != StorageBackend.StorageType.S3) {
            throw new AnalysisException("Invalid S3 storage configuration for resource '" + name + "'");
        }
        StorageProperties binding = brokerDesc.getStorageProperties();
        validateS3ResourceBinding(storage, binding);
        // Cleanup must interpret the same literal bucket and key as the OUTFILE writer.
        if (deleteExistingFiles && binding instanceof ObjectStorageProperties
                && Boolean.parseBoolean(((ObjectStorageProperties) binding).getForceParsingByStandardUrl())) {
            throw new AnalysisException("s3.resource cannot combine delete_existing_files"
                    + " with force_parsing_by_standard_uri");
        }
        if (!filePath.startsWith("s3://")) {
            throw new AnalysisException("s3.resource requires an s3:// destination");
        }
        // The BE appends the suffix after FE cleanup. Reject path and URI delimiters before any files are deleted.
        if (!Strings.isNullOrEmpty(fileSuffix) && !S3_RESOURCE_FILE_SUFFIX.matcher(fileSuffix).matches()) {
            throw new AnalysisException("Invalid file_suffix for s3.resource. Use non-empty parts separated by dots, "
                    + "each containing only letters, numbers, underscores or hyphens (for example, csv.gz)");
        }
        String originalPath = filePath;
        filePath = brokerDesc.getFileLocationForExport(filePath);
        String bucket = storage.get(S3Properties.BUCKET);
        String prefix = "s3://" + bucket + "/";
        String root = StringUtils.stripStart(storage.get(S3Properties.ROOT_PATH), "/");
        if (StringUtils.isNotEmpty(root)) {
            root = StringUtils.appendIfMissing(root, "/");
        }
        String outside = "OUTFILE destination is outside the S3 resource '" + name + "'";
        if (StringUtils.isBlank(bucket) || !filePath.startsWith(prefix)
                || StringUtils.containsAny(filePath, '?', '#') || filePath.indexOf("://", prefix.length()) >= 0) {
            throw new AnalysisException(outside);
        }
        String key = filePath.substring(prefix.length());
        // OSS may shorten bucket.endpoint to bucket. Decoding %2F in the key would delete another prefix.
        int separator = originalPath.indexOf('/', "s3://".length());
        if (separator < 0 || !key.equals(originalPath.substring(separator + 1))) {
            throw new AnalysisException("s3.resource normalization changed the object key");
        }
        // The BE AWS SDK drops empty path segments while FE cleanup uses a literal prefix.
        if (key.startsWith("/") || key.contains("//") || StringUtils.contains(root, "//")) {
            throw new AnalysisException("s3.resource does not support repeated slashes in S3 keys");
        }
        // Keep spaces and literal percent escapes distinct. Reject traversal without rewriting the key.
        if ((!key.isEmpty() && Character.isWhitespace(key.charAt(0)))
                || StringUtils.containsAny("/" + key + "/", "/./", "/../")
                || (StringUtils.isNotEmpty(root) && !key.startsWith(root))) {
            throw new AnalysisException(outside);
        }
        validateS3Output(key);
    }

    private void validateS3Output(String key) throws AnalysisException {
        // The shared format parser also accepts input-only formats. Check the BE writer before cleanup.
        String extension;
        switch (getFileFormatType()) {
            case FORMAT_CSV_PLAIN:
                extension = csvWriterExtension();
                break;
            case FORMAT_PARQUET:
                extension = "parquet";
                break;
            case FORMAT_ORC:
                extension = "orc";
                break;
            default:
                throw new AnalysisException("Unsupported s3.resource OUTFILE format: " + getFileFormatType());
        }
        if (!Strings.isNullOrEmpty(fileSuffix)) {
            extension = fileSuffix;
        }
        int remaining = S3_KEY_MAX_BYTES - Utf8.encodedLength(key);
        if (remaining < S3_GENERATED_NAME_BYTES + Utf8.encodedLength(extension)) {
            throw new AnalysisException("Generated OUTFILE object key can exceed 1024 UTF-8 bytes");
        }
        // The success marker uses the same prefix but has no generated instance ID or extension.
        if (!Strings.isNullOrEmpty(successFileName) && remaining < Utf8.encodedLength(successFileName)) {
            throw new AnalysisException("OUTFILE success marker key exceeds 1024 UTF-8 bytes");
        }
    }

    private String csvWriterExtension() {
        switch (fileFormatProperties.getCompressionType()) {
            case GZ:
                return "csv.gz";
            case BZ2:
                return "csv.bz2";
            case SNAPPYBLOCK:
                return "csv.snappy";
            case LZ4BLOCK:
                return "csv.lz4";
            case ZSTD:
                return "csv.zstd";
            default:
                return "csv";
        }
    }

    private static void normalizeS3Resource(Map<String, String> storage) throws AnalysisException {
        S3Properties.convertToStdProperties(storage);
        // Pin the scheme used by FE cleanup so a different BE default cannot redirect writes or the marker.
        String configured = storage.get(S3Properties.ENDPOINT);
        if (StringUtils.isBlank(configured)) {
            throw new AnalysisException("s3.resource requires a non-empty endpoint");
        }
        String endpoint = S3Util.buildEndpointUrl(configured);
        if (configured.contains("://") && !configured.equals(endpoint)) {
            throw new AnalysisException("s3.resource endpoint must use HTTP or HTTPS");
        }
        storage.put(S3Properties.ENDPOINT, endpoint);
        storage.put(S3Properties.Env.ENDPOINT, endpoint);
        // ALTER can leave old AWS_* aliases behind. MinIO gives the two aliases different precedence.
        if (storage.containsKey(S3Properties.ACCESS_KEY) && storage.containsKey(S3Properties.SECRET_KEY)) {
            storage.remove(S3Properties.Env.ACCESS_KEY);
            storage.remove(S3Properties.Env.SECRET_KEY);
        }
        // Resolve the aliases accepted by S3Properties before a compatible connector can discard them.
        String role = StringUtils.firstNonBlank(storage.get(S3Properties.ROLE_ARN), storage.get("glue.role_arn"));
        if (role != null) {
            storage.put(S3Properties.ROLE_ARN, role);
        }
        String provider = StringUtils.trim(StringUtils.firstNonBlank(
                storage.get(S3Properties.CREDENTIALS_PROVIDER_TYPE), storage.get("glue.credentials_provider_type"),
                storage.get("iceberg.rest.credentials_provider_type")));
        if ("ENVIRONMENT".equalsIgnoreCase(provider)) {
            provider = "ENV";
        } else if ("WEB_IDENTITY_TOKEN_FILE".equalsIgnoreCase(StringUtils.replace(provider, "-", "_"))) {
            provider = "WEB_IDENTITY";
        }
        // The v1 BE treats DEFAULT without keys as anonymous, even with an explicit role.
        if ("v1".equalsIgnoreCase(Config.aws_credentials_provider_version) && role != null
                && (provider == null || "DEFAULT".equalsIgnoreCase(provider))
                && StringUtils.isBlank(storage.get(S3Properties.ACCESS_KEY))
                && StringUtils.isBlank(storage.get(S3Properties.SECRET_KEY))) {
            provider = AwsCredentialsProviderMode.INSTANCE_PROFILE.getMode();
        }
        if (provider != null) {
            storage.put(S3Properties.CREDENTIALS_PROVIDER_TYPE, provider);
        }
    }

    private void validateS3ResourceBinding(Map<String, String> storage, StorageProperties binding)
            throws AnalysisException {
        if (!(binding instanceof S3Properties)
                && (StringUtils.isNotBlank(storage.get(S3Properties.CREDENTIALS_PROVIDER_TYPE))
                        || StringUtils.isNotBlank(storage.get(S3Properties.ROLE_ARN)))) {
            throw new AnalysisException("s3.resource cannot preserve the configured AWS credentials for this endpoint");
        }
        Map<String, String> writer = binding.getBackendConfigProperties();
        // The Glue endpoint conversion can also match a private hostname containing "glue".
        if (!StringUtils.equals(storage.get(S3Properties.ENDPOINT), writer.get(S3Properties.Env.ENDPOINT))) {
            throw new AnalysisException("s3.resource binding changed the configured endpoint");
        }
        // Match the BE's ASCII boolean syntax. Boolean.parseBoolean silently treats invalid values as false.
        String pathStyle = writer.get(S3Properties.USE_PATH_STYLE);
        if (pathStyle != null && !S3_PATH_STYLE.matcher(pathStyle).matches()) {
            throw new AnalysisException("Invalid use_path_style for s3.resource, expected true or false");
        }
        // The FE ping uses fixed timeouts. Validate the actual writer values before deleting any objects.
        for (String key : Lists.newArrayList(S3Properties.Env.MAX_CONNECTIONS, S3Properties.Env.REQUEST_TIMEOUT_MS,
                S3Properties.Env.CONNECTION_TIMEOUT_MS)) {
            String value = writer.get(key);
            if (value != null) {
                Integer number = Ints.tryParse(value);
                if (number == null || number < -1) {
                    throw new AnalysisException("Invalid " + key + " for s3.resource, expected an integer >= -1");
                }
            }
        }
        if (binding instanceof S3Properties && "v1".equalsIgnoreCase(Config.aws_credentials_provider_version)
                && StringUtils.isBlank(writer.get(S3Properties.Env.ACCESS_KEY))) {
            S3Properties s3 = (S3Properties) binding;
            AwsCredentialsProviderMode mode = s3.getAwsCredentialsProviderMode();
            boolean profile = mode == AwsCredentialsProviderMode.INSTANCE_PROFILE;
            // Without keys, v1 FE uses the instance profile only to assume a role. Otherwise it is anonymous.
            if (StringUtils.isNotBlank(s3.getS3IAMRole()) && !profile) {
                throw new AnalysisException("s3.resource requires INSTANCE_PROFILE for a role without keys in v1");
            }
            // The v1 BE replaces every non-profile mode with anonymous access when there are no keys.
            if (!profile && mode != AwsCredentialsProviderMode.DEFAULT
                    && mode != AwsCredentialsProviderMode.ANONYMOUS) {
                throw new AnalysisException("s3.resource without keys would use anonymous access instead of "
                        + mode.getMode() + " in v1");
            }
            if (deleteExistingFiles && profile && StringUtils.isBlank(s3.getS3IAMRole())) {
                throw new AnalysisException("s3.resource cannot use INSTANCE_PROFILE without a role"
                        + " for delete_existing_files in v1");
            }
        }
    }

    /**
     * The following two situations will generate the corresponding @brokerDesc:
     * 1. broker: with broker name
     * 2. s3: with s3 pattern path, without broker name
     */
    private void analyzeBrokerDesc(Map<String, String> copiedProps) throws UserException {
        /**
         * If the output is intended to be written to the local file system, skip BrokerDesc analysis.
         * This is because Broker properties are not required when writing files locally,
         * and the upper layer logic ensures that brokerDesc must be null in this case.
         */
        if (isLocalOutput) {
            return;
        }
        String brokerName = copiedProps.get(PROP_BROKER_NAME);
        brokerDesc = new BrokerDesc(brokerName, copiedProps);
        try {
            filePath = brokerDesc.getFileLocationForExport(filePath);
        } catch (RuntimeException e) {
            throw new AnalysisException("Invalid outfile path: " + filePath + ", " + e.getMessage(), e);
        }
        /*
         * Note on HDFS export behavior and URI handling:
         *
         * 1. Currently, URI extraction from user input supports case-insensitive key matching
         *    (e.g., "URI", "Uri", "uRI", etc.), to tolerate non-standard input from users.
         *
         * 2. In OUTFILE scenarios, if FE  fails to pass 'fs.defaultFS' to the BE ,
         *    it may lead to data export failure *without* triggering an actual error (appears as success),
         *    which is misleading and can cause silent data loss or inconsistencies.
         *
         * 3. As a temporary safeguard, the following logic forcibly extracts the default FS from the provided
         *    file path and injects it into the broker descriptor config:
         *
         *      if (brokerDesc.getStorageType() == HDFS) {
         *          extract default FS from file path
         *          and put into BE config as 'fs.defaultFS'
         *      }
         *
         * 4. Long-term solution: We should define and enforce a consistent parameter specification
         *    across all user-facing entry points (including FE input validation, broker desc normalization, etc.),
         *    to prevent missing critical configs like 'fs.defaultFS'.
         *
         * 5. Suggested improvements:
         *    - Normalize all parameter keys (e.g., to lowercase)
         *    - Centralize HDFS URI parsing logic
         *    - Add validation in FE to reject incomplete or malformed configs
         */
        if (null != brokerDesc.getStorageType() && (brokerDesc.getStorageType()
                .equals(StorageBackend.StorageType.HDFS)
                || brokerDesc.getStorageType().equals(StorageBackend.StorageType.JFS))) {
            String defaultFs = HdfsPropertiesUtils.extractDefaultFsFromPath(filePath);
            if (!Strings.isNullOrEmpty(defaultFs)) {
                // getBackendConfigProperties() returns a defensive copy, so inject fs.defaultFS
                // into the source properties and rebuild the descriptor.
                copiedProps.put(HdfsProperties.HDFS_DEFAULT_FS_NAME, defaultFs);
                brokerDesc = new BrokerDesc(brokerName, copiedProps);
            }
        }
    }

    /**
     * example:
     * SELECT citycode FROM table1 INTO OUTFILE "file:///root/doris/"
     * FORMAT AS PARQUET PROPERTIES ("schema"="required,int32,siteid;", "parquet.compression"="snappy");
     * <p>
     * schema: it defined the schema of parquet file, it consists of 3 field: competition type, data type, column name
     * multiple columns is split by `;`
     * <p>
     * prefix with 'parquet.' defines the properties of parquet file,
     * currently only supports: compression, disable_dictionary, version
     */
    private void getParquetProperties(Map<String, String> copiedProps) throws AnalysisException {
        // check schema. if schema is not set, Doris will gen schema by select items
        // Note: These codes are useless and outdated.
        String schema = copiedProps.get(SCHEMA);
        if (schema == null) {
            return;
        }
        if (schema.isEmpty()) {
            throw new AnalysisException("Parquet schema property should not be empty");
        }
        schema = schema.replace(" ", "");
        schema = schema.toLowerCase();
        String[] schemas = schema.split(";");
        for (String item : schemas) {
            String[] fields = item.split(",");
            if (fields.length != 3) {
                throw new AnalysisException("must only contains repetition type/column type/column name");
            }
            if (!PARQUET_REPETITION_TYPE_MAP.containsKey(fields[0])) {
                throw new AnalysisException("unknown repetition type");
            }
            if (!fields[0].equalsIgnoreCase("required")) {
                throw new AnalysisException("currently only support required type");
            }
            if (!PARQUET_DATA_TYPE_MAP.containsKey(fields[1])) {
                throw new AnalysisException("data type is not supported:" + fields[1]);
            }
            TParquetSchema parquetSchema = new TParquetSchema();
            parquetSchema.schema_repetition_type = PARQUET_REPETITION_TYPE_MAP.get(fields[0]);
            parquetSchema.schema_data_type = PARQUET_DATA_TYPE_MAP.get(fields[1]);
            parquetSchema.schema_column_name = fields[2];
            parquetSchemas.add(parquetSchema);
        }
        copiedProps.remove(SCHEMA);
    }

    private void getOrcProperties(Map<String, String> copiedProps) throws AnalysisException {
        // check schema. if schema is not set, Doris will gen schema by select items
        String schema = copiedProps.get(SCHEMA);
        if (schema == null) {
            return;
        }
        if (schema.isEmpty()) {
            throw new AnalysisException("Orc schema property should not be empty");
        }
        schema = schema.replace(" ", "");
        schema = schema.toLowerCase();
        String[] schemas = schema.split(";");
        for (String item : schemas) {
            String[] fields = item.split(",");
            if (fields.length != 2) {
                throw new AnalysisException("must only contains type and column name");
            }
            if (!ORC_DATA_TYPE.contains(fields[1]) && !fields[1].startsWith("decimal")) {
                throw new AnalysisException("data type is not supported:" + fields[1]);
            } else if (!ORC_DATA_TYPE.contains(fields[1]) && fields[1].startsWith("decimal")) {
                String errorMsg = "Format of decimal type must be decimal(%d,%d)";
                String precisionAndScale = fields[1].substring(0, "decimal".length()).trim();
                if (!precisionAndScale.startsWith("(") || !precisionAndScale.endsWith(")")) {
                    throw new AnalysisException(errorMsg);
                }
                String[] str = precisionAndScale.substring(1, precisionAndScale.length() - 1).split(",");
                if (str.length != 2) {
                    throw new AnalysisException(errorMsg);
                }
            }
            orcSchemas.add(Pair.of(fields[0], fields[1]));
        }
        copiedProps.remove(SCHEMA);
    }

    private boolean isParquetFormat() {
        return fileFormatProperties.getFileFormatType() == TFileFormatType.FORMAT_PARQUET;
    }

    private boolean isOrcFormat() {
        return fileFormatProperties.getFileFormatType() == TFileFormatType.FORMAT_ORC;
    }

    public String getFilePath() {
        return filePath;
    }

    public String getSuccessFileName() {
        return successFileName;
    }

    @Override
    public OutFileClause clone() {
        return new OutFileClause(this);
    }

    public String toSql() {
        StringBuilder sb = new StringBuilder();
        sb.append(" INTO OUTFILE '").append(filePath).append(" FORMAT AS ")
                .append(fileFormatProperties.getFormatName());
        if (properties != null && !properties.isEmpty()) {
            sb.append(" PROPERTIES(");
            sb.append(new PrintableMap<>(properties, " = ", true, false));
            sb.append(")");
        }
        return sb.toString();
    }

    public String toDigest() {
        StringBuilder sb = new StringBuilder();
        sb.append(" INTO OUTFILE '").append(" ? ").append(" FORMAT AS ").append(" ? ");
        if (properties != null && !properties.isEmpty()) {
            sb.append(" PROPERTIES(").append(" ? ").append(")");
        }
        return sb.toString();
    }

    public TResultFileSinkOptions toSinkOptions() {
        TResultFileSinkOptions sinkOptions = new TResultFileSinkOptions(filePath,
                fileFormatProperties.getFileFormatType());
        fileFormatProperties.fullTResultFileSinkOptions(sinkOptions);

        sinkOptions.setMaxFileSizeBytes(maxFileSizeBytes);
        sinkOptions.setDeleteExistingFiles(deleteExistingFiles);
        sinkOptions.setFileSuffix(fileSuffix);
        sinkOptions.setWithBom(withBom);
        sinkOptions.setFileNamePadding(fileNamePadding);

        if (brokerDesc != null) {
            sinkOptions.setBrokerProperties(brokerDesc.getBackendConfigProperties());
            // broker_addresses of sinkOptions will be set in Coordinator.
            // Because we need to choose the nearest broker with the result sink node.
        }
        if (!Strings.isNullOrEmpty(successFileName)) {
            sinkOptions.setSuccessFileName(successFileName);
        }
        if (isParquetFormat()) {
            sinkOptions.setParquetSchemas(parquetSchemas);
        }
        if (isOrcFormat()) {
            sinkOptions.setOrcSchema(serializeOrcSchema());
        }
        return sinkOptions;
    }
}
