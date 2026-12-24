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

import org.apache.doris.regression.suite.client.FrontendClientImpl
import org.apache.doris.thrift.TFetchSchemaTableDataRequest
import org.apache.doris.thrift.TMetadataTableRequestParams
import org.apache.doris.thrift.TMetadataType
import org.apache.doris.thrift.TPartitionValuesMetadataParams
import org.apache.doris.thrift.TPartitionValuesSnapshot
import org.apache.doris.thrift.TPrimitiveType
import org.apache.doris.thrift.TScalarType
import org.apache.doris.thrift.TSchemaTableName
import org.apache.doris.thrift.TStatusCode
import org.apache.doris.thrift.TTypeDesc
import org.apache.doris.thrift.TTypeNode
import org.apache.doris.thrift.TTypeNodeType

suite("test_paimon_partition_values", "p0,external,paimon") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enablePaimonTest"))
            || !"true".equalsIgnoreCase(context.config.otherConfigs.get("enableHiveTest"))) {
        return
    }

    String host = context.config.otherConfigs.get("externalEnvIp")
    String hms = context.config.otherConfigs.get("hive3HmsPort")
    String hdfs = context.config.otherConfigs.get("hive3HdfsPort")
    String common = """
        'hive.metastore.uris' = 'thrift://${host}:${hms}',
        'fs.defaultFS' = 'hdfs://${host}:${hdfs}'
    """
    sql "DROP CATALOG IF EXISTS pv_paimon"
    sql "DROP CATALOG IF EXISTS pv_hive"
    String reader = """
        ${common}, 'meta.cache.paimon.table.ttl-second'='3600',
        'meta.cache.paimon.partition_view.enable'='false'
    """
    sql """CREATE CATALOG pv_paimon PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='hms', ${reader},
            'warehouse'='hdfs://${host}:${hdfs}/user/hive/warehouse')"""
    sql """CREATE CATALOG pv_hive PROPERTIES ('type'='hms', ${reader})"""
    sql "SWITCH pv_paimon"
    sql "CREATE DATABASE IF NOT EXISTS paimon_partition_values_db"
    sql "USE paimon_partition_values_db"
    sql "DROP TABLE IF EXISTS amounts"
    sql """CREATE TABLE amounts (id INT, region STRING, amount DECIMAL(10,2))
           ENGINE=paimon PARTITION BY (region, amount) () PROPERTIES ('file.format'='parquet')"""
    sql "INSERT INTO amounts VALUES (1, 'east', 1.25), (2, 'west', 2.50)"

    ["pv_paimon", "pv_hive"].each { catalog ->
        String tvf = """partition_values('catalog'='${catalog}',
                         'database'='paimon_partition_values_db', 'table'='amounts')"""
        // An unsupported column must not prevent reading its supported sibling.
        order_qt_regions "SELECT region FROM ${tvf}"
        test {
            sql "EXPLAIN SELECT amount FROM ${tvf}"
            exception "partition_values() does not support partition column '${catalog}.paimon_partition_values_db.amounts.amount'"
        }
        test {
            sql "SELECT * FROM ${tvf}"
            exception "partition_values() does not support partition column"
        }
        test {
            sql "EXPLAIN SELECT region FROM ${tvf} WHERE amount = 1.25"
            exception "partition_values() does not support partition column"
        }
    }

    // A third catalog writes after both readers have pinned p=7. Disable only the derived
    // partition-list cache so it cannot hide a fetch accidentally bound to the latest table.
    sql "DROP CATALOG IF EXISTS pv_writer"
    sql """CREATE CATALOG pv_writer PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='hms', ${common},
            'warehouse'='hdfs://${host}:${hdfs}/user/hive/warehouse')"""
    sql "DROP TABLE IF EXISTS pinned_values"
    sql "CREATE TABLE pinned_values (id INT, p INT) ENGINE=paimon PARTITION BY (p) ()"
    sql "INSERT INTO pinned_values VALUES (1, 7)"
    def scanAndList = { catalog ->
        """SELECT 'scan', p FROM ${catalog}.paimon_partition_values_db.pinned_values
           UNION ALL
           SELECT 'tvf', p FROM partition_values('catalog'='${catalog}',
                    'database'='paimon_partition_values_db', 'table'='pinned_values')"""
    }
    ["pv_paimon", "pv_hive"].each { catalog ->
        order_qt_baseline scanAndList(catalog)
    }
    sql "INSERT INTO pv_writer.paimon_partition_values_db.pinned_values VALUES (2, 9)"
    ["pv_paimon", "pv_hive"].each { catalog ->
        order_qt_pinned scanAndList(catalog)
        sql "REFRESH TABLE ${catalog}.paimon_partition_values_db.pinned_values"
        order_qt_refreshed scanAndList(catalog)
    }

    // Older requests without a snapshot still have to reject incompatible projected schemas.
    sql "DROP TABLE IF EXISTS changing_key"
    sql "CREATE TABLE changing_key (id INT, p INT) ENGINE=paimon PARTITION BY (p) ()"
    sql "INSERT INTO changing_key VALUES (1, 7)"
    def plannedType = new TTypeDesc().setIsNullable(true).setTypes([
        new TTypeNode(TTypeNodeType.SCALAR).setScalarType(new TScalarType(TPrimitiveType.INT))
    ])
    def requests = ["pv_paimon", "pv_hive"].collectEntries { catalog ->
        def target = new TPartitionValuesMetadataParams().setCatalog(catalog)
                .setDatabase("paimon_partition_values_db").setTable("changing_key")
                .setProjectedTypes([plannedType])
        def params = new TMetadataTableRequestParams().setMetadataType(TMetadataType.PARTITION_VALUES)
                .setColumnsName(["p"]).setPartitionValuesMetadataParams(target)
        [(catalog): new TFetchSchemaTableDataRequest().setSchemaTableName(TSchemaTableName.METADATA_TABLE)
                .setMetadaTableParams(params)]
    }
    def fetch = { request ->
        def frontend = new FrontendClientImpl(context.config.feSourceThriftNetworkAddress)
        try {
            return frontend.client.fetchSchemaTableData(request)
        } finally {
            frontend.close()
        }
    }
    requests.each { catalog, request ->
        def result = fetch(request)
        assertEquals(TStatusCode.OK, result.getStatus().getStatusCode())
        assertEquals(7, result.getDataBatch()[0].getColumnValue()[0].getIntVal())

        // The presence of a pin requires successful restoration, even with matching projected types.
        def invalid = request.deepCopy()
        invalid.getMetadaTableParams().getPartitionValuesMetadataParams().setSnapshot(
                new TPartitionValuesSnapshot().setSnapshotId(1L).setSchemaId(0L).setFingerprint("wrong-generation"))
        def rejected = fetch(invalid)
        assertEquals(TStatusCode.INTERNAL_ERROR, rejected.getStatus().getStatusCode())
        assertTrue(rejected.getStatus().getErrorMsgs()[0].contains("partition_values() snapshot changed"))
        assertFalse(rejected.isSetDataBatch())
    }
    sql "DROP TABLE changing_key"
    sql "CREATE TABLE changing_key (id INT, p STRING) ENGINE=paimon PARTITION BY (p) ()"
    sql "INSERT INTO changing_key VALUES (2, 'east')"
    requests.each { catalog, request ->
        sql "REFRESH TABLE ${catalog}.paimon_partition_values_db.changing_key"
        def result = fetch(request)
        assertEquals(TStatusCode.INTERNAL_ERROR, result.getStatus().getStatusCode())
        assertTrue(result.getStatus().getErrorMsgs()[0].contains("Partition column 'p' changed"))
        assertFalse(result.isSetDataBatch())
        order_qt_replanned """SELECT p FROM partition_values('catalog'='${catalog}',
                             'database'='paimon_partition_values_db', 'table'='changing_key')"""
    }
}
