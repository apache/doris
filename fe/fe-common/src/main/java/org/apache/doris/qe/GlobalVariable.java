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

package org.apache.doris.qe;

import org.apache.doris.common.Config;
import org.apache.doris.common.Version;

import com.google.common.collect.Lists;

import java.lang.reflect.Field;
import java.util.List;

// You can place your global variable in this class with public and VarAttrDef.VarAttr annotation.
// You can get this variable from MySQL client with statement `SELECT @@variable_name`,
// and change its value through `SET variable_name = xxx`
// NOTE: If you want access your variable safe, please hold VariableMgr's lock before access.
public final class GlobalVariable {

    // JDBC uses this version to check which protocol the server support
    // Set the patch version to 99 to prevent the vulnerability scanning tool from
    // falsely reporting MySQL vulnerabilities
    public static final String DEFAULT_SERVER_VERSION = "5.7.99";

    public static final int VARIABLE_VERSION_0 = 0;
    public static final int VARIABLE_VERSION_100 = 100;
    public static final int VARIABLE_VERSION_101 = 101;
    public static final int VARIABLE_VERSION_200 = 200;
    public static final int VARIABLE_VERSION_300 = 300;
    public static final int VARIABLE_VERSION_400 = 400;
    public static final int VARIABLE_VERSION_401 = 401;
    public static final int CURRENT_VARIABLE_VERSION = VARIABLE_VERSION_401;
    public static final String VARIABLE_VERSION = "variable_version";

    public static final String VERSION_COMMENT = "version_comment";
    public static final String VERSION = "version";
    public static final String LOWER_CASE_TABLE_NAMES = "lower_case_table_names";
    public static final String LICENSE = "license";
    public static final String AUTHENTICATION_POLICY = "authentication_policy";
    public static final String LANGUAGE = "language";
    public static final String INIT_CONNECT = "init_connect";
    public static final String SYSTEM_TIME_ZONE = "system_time_zone";
    public static final String QUERY_CACHE_SIZE = "query_cache_size";
    public static final String DEFAULT_ROWSET_TYPE = "default_rowset_type";
    public static final String PERFORMANCE_SCHEMA = "performance_schema";
    public static final String DEFAULT_PASSWORD_LIFETIME = "default_password_lifetime";
    public static final String PASSWORD_HISTORY = "password_history";
    public static final String VALIDATE_PASSWORD_POLICY = "validate_password_policy";
    public static final String SHOW_FULL_DBNAME_IN_INFO_SCHEMA_DB = "show_full_dbname_in_info_schema_db";

    public static final long VALIDATE_PASSWORD_POLICY_DISABLED = 0;
    public static final long VALIDATE_PASSWORD_POLICY_STRONG = 2;

    public static final String VALIDATE_PASSWORD_DICTIONARY_FILE = "validate_password_dictionary_file";

    public static final String SQL_CONVERTER_SERVICE_URL = "sql_converter_service_url";
    public static final String ENABLE_AUDIT_PLUGIN = "enable_audit_plugin";
    public static final String AUDIT_PLUGIN_MAX_BATCH_BYTES = "audit_plugin_max_batch_bytes";
    public static final String AUDIT_PLUGIN_MAX_BATCH_INTERVAL_SEC = "audit_plugin_max_batch_interval_sec";
    public static final String AUDIT_PLUGIN_MAX_SQL_LENGTH = "audit_plugin_max_sql_length";
    public static final String AUDIT_PLUGIN_MAX_INSERT_STMT_LENGTH = "audit_plugin_max_insert_stmt_length";
    public static final String AUDIT_PLUGIN_LOAD_TIMEOUT = "audit_plugin_load_timeout";

    public static final String ENABLE_GET_ROW_COUNT_FROM_FILE_LIST = "enable_get_row_count_from_file_list";
    public static final String READ_ONLY = "read_only";
    public static final String SUPER_READ_ONLY = "super_read_only";
    public static final String DEFAULT_USING_META_CACHE_FOR_EXTERNAL_CATALOG
            = "default_using_meta_cache_for_external_catalog";

    public static final String PARTITION_ANALYZE_BATCH_SIZE = "partition_analyze_batch_size";
    public static final String HUGE_PARTITION_LOWER_BOUND_ROWS = "huge_partition_lower_bound_rows";

    public static final String ENABLE_FETCH_ICEBERG_STATS = "enable_fetch_iceberg_stats";

    public static final String ENABLE_NESTED_NAMESPACE = "enable_nested_namespace";

    public static final String ENABLE_ANSI_QUERY_ORGANIZATION_BEHAVIOR
            = "enable_ansi_query_organization_behavior";
    public static final String ENABLE_NEW_TYPE_COERCION_BEHAVIOR
            = "enable_new_type_coercion_behavior";

    @VarAttrDef.VarAttr(name = VARIABLE_VERSION, flag = VarAttrDef.INVISIBLE
            | VarAttrDef.READ_ONLY | VarAttrDef.GLOBAL)
    public static int variableVersion = CURRENT_VARIABLE_VERSION;

    @VarAttrDef.VarAttr(name = VERSION_COMMENT, flag = VarAttrDef.READ_ONLY)
    public static String versionComment = Version.DORIS_BUILD_VERSION_PREFIX + " version "
            + Version.DORIS_BUILD_VERSION + "-" + Version.DORIS_BUILD_SHORT_HASH
            + (Config.isCloudMode() ? " (Cloud Mode)" : "");

    @VarAttrDef.VarAttr(name = VERSION)
    public static String version = DEFAULT_SERVER_VERSION;

    // 0: table names are stored as specified and comparisons are case sensitive.
    // 1: table names are stored in lowercase on disk and comparisons are not case sensitive.
    // 2: table names are stored as given but compared in lowercase.
    @VarAttrDef.VarAttr(name = LOWER_CASE_TABLE_NAMES, flag = VarAttrDef.READ_ONLY | VarAttrDef.GLOBAL)
    public static int lowerCaseTableNames = 0;

    @VarAttrDef.VarAttr(name = LICENSE, flag = VarAttrDef.READ_ONLY)
    public static String license = "Apache License, Version 2.0";

    // MySQL 8.0.27+ reports the multi-factor authentication policy here and tools built for
    // MySQL 8.4+ read it. Doris authenticates with a single factor, which is the MySQL default.
    @VarAttrDef.VarAttr(name = AUTHENTICATION_POLICY, flag = VarAttrDef.READ_ONLY)
    public static String authenticationPolicy = "*,,";

    @VarAttrDef.VarAttr(name = LANGUAGE, flag = VarAttrDef.READ_ONLY)
    public static String language = "/palo/share/english/";

    // A string to be executed by the server for each client that connects
    @VarAttrDef.VarAttr(name = INIT_CONNECT, flag = VarAttrDef.GLOBAL)
    public static volatile String initConnect = "";

    // Timezone alias map — must be initialized before systemTimeZone field below
    private static final java.util.Map<String, String> TIMEZONE_ALIAS_MAP = buildTimezoneAliasMap();

    private static java.util.Map<String, String> buildTimezoneAliasMap() {
        java.util.Map<String, String> map = new java.util.TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        map.putAll(java.time.ZoneId.SHORT_IDS);
        map.put("CST", "Asia/Shanghai");
        map.put("PRC", "Asia/Shanghai");
        map.put("UTC", "UTC");
        map.put("GMT", "UTC");
        return java.util.Collections.unmodifiableMap(map);
    }

    // A string to be executed by the server for each client that connects
    @VarAttrDef.VarAttr(name = SYSTEM_TIME_ZONE, flag = VarAttrDef.READ_ONLY)
    public static String systemTimeZone = resolveSystemTimeZone();

    private static String resolveSystemTimeZone() {
        // Replicate TimeUtils.getSystemTimeZone().getID() exactly:
        // resolve through alias map, then normalize via TimeZone to get canonical ID
        String id = java.util.TimeZone.getDefault().getID();
        return java.util.TimeZone.getTimeZone(java.time.ZoneId.of(id, TIMEZONE_ALIAS_MAP)).getID();
    }

    // The amount of memory allocated for caching query results
    @VarAttrDef.VarAttr(name = QUERY_CACHE_SIZE, flag = VarAttrDef.GLOBAL)
    public static volatile long queryCacheSize = 1048576;

    @VarAttrDef.VarAttr(name = DEFAULT_ROWSET_TYPE, flag = VarAttrDef.GLOBAL)
    public static volatile String defaultRowsetType = "beta";

    // add performance schema to support MYSQL JDBC 8.0.16 or later versions.
    @VarAttrDef.VarAttr(name = PERFORMANCE_SCHEMA, flag = VarAttrDef.READ_ONLY)
    public static String performanceSchema = "OFF";

    @VarAttrDef.VarAttr(name = DEFAULT_PASSWORD_LIFETIME, flag = VarAttrDef.GLOBAL)
    public static int defaultPasswordLifetime = 0;

    @VarAttrDef.VarAttr(name = PASSWORD_HISTORY, flag = VarAttrDef.GLOBAL)
    public static int passwordHistory = 0;
    // 0: DISABLED
    // 2: STRONG
    @VarAttrDef.VarAttr(name = VALIDATE_PASSWORD_POLICY, flag = VarAttrDef.GLOBAL)
    public static long validatePasswordPolicy = 0;

    @VarAttrDef.VarAttr(name = VALIDATE_PASSWORD_DICTIONARY_FILE, flag = VarAttrDef.GLOBAL,
            description = "Path to the password validation dictionary file. "
                    + "The file should be plain text with one word per line. "
                    + "When validate_password_policy is STRONG(2), "
                    + "the password cannot contain any word from the dictionary "
                    + "(case-insensitive). If empty, a built-in dictionary will be used.")
    public static volatile String validatePasswordDictionaryFile = "";

    // If set to true, the db name of TABLE_SCHEMA column in tables in information_schema
    // database will be shown as `ctl.db`. Otherwise, show only `db`.
    // This is used to compatible with some MySQL tools.
    @VarAttrDef.VarAttr(name = SHOW_FULL_DBNAME_IN_INFO_SCHEMA_DB, flag = VarAttrDef.GLOBAL)
    public static boolean showFullDbNameInInfoSchemaDb = false;

    @VarAttrDef.VarAttr(name = SQL_CONVERTER_SERVICE_URL, flag = VarAttrDef.GLOBAL)
    public static String sqlConverterServiceUrl = "";

    // While query_audit_always_on is on, the audit variables below stay on or keep at least the strength of their
    // defaults; see QueryAuditPolicy.
    @VarAttrDef.VarAttr(name = ENABLE_AUDIT_PLUGIN, flag = VarAttrDef.GLOBAL)
    public static boolean enableAuditLoader = true;

    // A negative batch threshold forces a flush for every record.
    @VarAttrDef.VarAttr(minValue = "0", name = AUDIT_PLUGIN_MAX_BATCH_BYTES, flag = VarAttrDef.GLOBAL)
    public static long auditPluginMaxBatchBytes = QueryAuditPolicy.DEFAULT_AUDIT_PLUGIN_MAX_BATCH_BYTES;

    // AuditLoader multiplies seconds by 1000. Long.MAX_VALUE would become -1000 ms
    // and flush every pending batch. Zero keeps its immediate-flush meaning.
    @VarAttrDef.VarAttr(minValue = "0", maxValue = "9223372036854775",
            name = AUDIT_PLUGIN_MAX_BATCH_INTERVAL_SEC, flag = VarAttrDef.GLOBAL)
    public static long auditPluginMaxBatchInternalSec = QueryAuditPolicy.DEFAULT_AUDIT_PLUGIN_MAX_BATCH_INTERVAL_SEC;

    // For example, -1 is an invalid ByteBuffer length and loses the audit record.
    @VarAttrDef.VarAttr(minValue = "0", name = AUDIT_PLUGIN_MAX_SQL_LENGTH, flag = VarAttrDef.GLOBAL)
    public static int auditPluginMaxSqlLength = QueryAuditPolicy.DEFAULT_AUDIT_PLUGIN_MAX_SQL_LENGTH;

    // Zero retains no SQL bytes; do not silently turn negative lengths into zero.
    @VarAttrDef.VarAttr(minValue = "0", name = AUDIT_PLUGIN_MAX_INSERT_STMT_LENGTH, flag = VarAttrDef.GLOBAL,
            description = "This is specifically used to limit the length of INSERT statements. "
                    + "If this value is greater than AUDIT_PLUGIN_MAX_SQL_LENGTH, "
                    + "it will use the value of AUDIT_PLUGIN_MAX_SQL_LENGTH. "
                    + "If an INSERT statement exceeds this length, it will be truncated.")
    public static int auditPluginMaxInsertStmtLength = QueryAuditPolicy.DEFAULT_AUDIT_PLUGIN_MAX_INSERT_STMT_LENGTH;

    @VarAttrDef.VarAttr(name = AUDIT_PLUGIN_LOAD_TIMEOUT, flag = VarAttrDef.GLOBAL,
            checker = "checkAuditPluginLoadTimeout", checkerOnSetOnly = true)
    public static int auditPluginLoadTimeoutS = QueryAuditPolicy.DEFAULT_AUDIT_PLUGIN_LOAD_TIMEOUT_S;

    public static void checkAuditPluginLoadTimeout(String value) {
        int timeout = Integer.parseInt(value);
        // -1 selects the stream-load default. Other values must pass its timeout contract.
        if (timeout != -1 && (timeout < Config.min_load_timeout_second
                || timeout > Config.max_stream_load_timeout_second)) {
            throw new IllegalArgumentException(AUDIT_PLUGIN_LOAD_TIMEOUT + " must be -1 or between "
                    + Config.min_load_timeout_second + " and " + Config.max_stream_load_timeout_second);
        }
    }

    @VarAttrDef.VarAttr(name = ENABLE_GET_ROW_COUNT_FROM_FILE_LIST, flag = VarAttrDef.GLOBAL,
            description = "For external tables, whether to enable getting row count from file list. "
                    + "Getting file list may be a time-consuming operation. "
                    + "If you don't need to estimate the number of rows in the table "
                    + "or it affects performance, you can disable this feature.")
    public static boolean enable_get_row_count_from_file_list = true;

    @VarAttrDef.VarAttr(name = READ_ONLY, flag = VarAttrDef.GLOBAL,
            description = "Only for compatibility with MySQL ecosystem, no practical meaning")
    public static boolean read_only = true;

    @VarAttrDef.VarAttr(name = SUPER_READ_ONLY, flag = VarAttrDef.GLOBAL,
            description = "Only for compatibility with MySQL ecosystem, no practical meaning")
    public static boolean super_read_only = true;

    // The partition counter cannot reach a zero or negative batch size.
    @VarAttrDef.VarAttr(minValue = "1", name = PARTITION_ANALYZE_BATCH_SIZE, flag = VarAttrDef.GLOBAL,
            description = "Number of partitions to collect in one batch.")
    public static int partitionAnalyzeBatchSize = 10;

    // A negative threshold marks even empty partitions as huge.
    @VarAttrDef.VarAttr(minValue = "0", name = HUGE_PARTITION_LOWER_BOUND_ROWS, flag = VarAttrDef.GLOBAL,
            description = "This defines the lower size bound for large partitions, "
                    + "which will skip auto partition analyze.")
    public static long hugePartitionLowerBoundRows = 100000000L;

    @VarAttrDef.VarAttr(name = ENABLE_FETCH_ICEBERG_STATS, flag = VarAttrDef.GLOBAL,
            description = "Enable fetch stats for HMS Iceberg table when it's not analyzed.")
    public static boolean enableFetchIcebergStats = false;


    @VarAttrDef.VarAttr(name = ENABLE_ANSI_QUERY_ORGANIZATION_BEHAVIOR, flag = VarAttrDef.GLOBAL,
            description = "Controls the behavior of query organization. When set to true, uses the ANSI query"
                    + " organization behavior, which applies to the entire statement. When set to false,"
                    + " uses the behavior of Doris's historical versions, where order by by default only"
                    + " applies to the last operand of the set operation.")
    public static boolean enable_ansi_query_organization_behavior = true;

    // Read this with VariableMgr.isNewTypeCoercionEnabled(), because a checkpoint needs a value of its own.
    @VarAttrDef.VarAttr(name = ENABLE_NEW_TYPE_COERCION_BEHAVIOR, flag = VarAttrDef.GLOBAL,
            description = "Controls the behavior of implicit type conversion. When set to true, "
                    + "the new behavior is used,"
                    + " which is more reasonable. The type priority, from highest to lowest, is: time-related"
                    + " types > numeric types > complex types / JSON types / IP types > string types"
                    + " > VARIANT types. When comparing two or more expressions of different types, "
                    + "type coercion preferentially converts values toward the type with higher priority. "
                    + "Precision is preserved as much as possible during conversion. For example, "
                    + "when converting to a time-related type and precision cannot be determined, "
                    + "the DATETIME type with 6-digit precision is preferred. When converting to"
                    + " a numeric type and precision cannot be determined, the DECIMAL type is preferred.")
    public static boolean enableNewTypeCoercionBehavior = true;

    @VarAttrDef.VarAttr(name = ENABLE_NESTED_NAMESPACE, flag = VarAttrDef.GLOBAL,
            description = "Whether to allow accessing databases of the form `ns1.ns2`. "
                    + "Currently, this only applies to mapping databases in "
                    + "External Catalogs and accessing them. "
                    + "Creation is not supported.")
    public static boolean enableNestedNamespace = false;

    // Don't allow creating instance.
    private GlobalVariable() {
    }

    public static List<String> getPersistentGlobalVarNames() {
        List<String> varNames = Lists.newArrayList();
        for (Field field : GlobalVariable.class.getDeclaredFields()) {
            VarAttrDef.VarAttr attr = field.getAnnotation(VarAttrDef.VarAttr.class);
            if (attr != null && (attr.flag() & VarAttrDef.GLOBAL) != 0) {
                varNames.add(attr.name());
            }
        }
        return varNames;
    }

    public static boolean isStoredTableNamesLowerCase() {
        return lowerCaseTableNames == 1;
    }

    public static boolean isTableNamesCaseInsensitive() {
        return lowerCaseTableNames == 2;
    }

    public static boolean isTableNamesCaseSensitive() {
        return lowerCaseTableNames == 0;
    }
}
