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

package org.apache.doris.regression.stateful

/** Bind the framework to a suite's existing catalog fixture, with fresh names on every retry. */
class LakeSuite {
    static void run(String connector, def context, Closure execute, Closure log, Closure externalWrite = null,
                    Closure equalityWriter = null) {
        Map config = context.config.otherConfigs
        def source = config[connector + 'HistoryFile']
        File file = source ? new File(source) : new File(context.file.parentFile, 'stateful/smoke.json')
        HistoryJournal.capture(connector, config, file, log) { journal ->
            String catalog = 'history_' + connector + '_' + UUID.randomUUID().toString().replace('-', '')
            boolean lance = connector == 'lance'
            String db = lance ? '`default`' : catalog + '_db'
            int attempt = 0
            def sql = journal.statements('doris', execute)
            def open = { table ->
                String name = "$catalog.$db.${catalog}_${++attempt}"
                def other = lance || !externalWrite ? externalWrite :
                        journal.statements(connector == 'hive' ? 'hive' : 'spark', externalWrite)
                if (table.containsKey('types')) {
                    return new TypedTarget(new TypedHistory(connector, table), name, null, sql, other, journal)
                }
                new LakeTarget(new LakeHistory(connector, table), name, table.format, journal, sql, other, equalityWriter)
            }
            def runner = new HistoryRunner({
                it.containsKey('types') ? new TypedHistory(connector, it) : new LakeHistory(connector, it)
            }, open, log, journal)
            def plans = runner.load(new File(journal.directory, 'source.json'))
            String prefix = connector == 'hive' ? config.getOrDefault('hiveHistoryVersion','hive2') : 'hive2'
            HistoryRunner.require(prefix in ['hive2','hive3'], 'Expected hive2 or hive3')
            if (plans.any { it.table.equalityDeletes }) {
                HistoryRunner.require(config.icebergHistoryClasspath as boolean, 'Set icebergHistoryClasspath for equality deletes')
            }
            if (connector == 'iceberg' && plans.any { it.table.spark }) {
                // Point Spark at the same HMS as Doris. The default Spark catalog uses a different warehouse.
                externalWrite("SET spark.sql.catalog.history_hms=org.apache.iceberg.spark.SparkCatalog")
                externalWrite("SET spark.sql.catalog.history_hms.type=hive")
                externalWrite("SET spark.sql.catalog.history_hms.uri=thrift://${config.externalEnvIp}:${config.hive2HmsPort}")
            }
            journal.event([session: execute('SELECT @@version_comment, @@time_zone')[0]])
            int budget = (config[connector + 'ReduceAttempts'] ?: '4') as int
            HistoryRunner.require(budget in 0..50, 'Expected 0..50 reduction attempts')
            def formats = connector == 'iceberg' ? LakeHistory.FORMATS.iceberg : plans*.table*.format.unique()
            def settings = (formats - 'text').collect { "enable_${it}_lazy_materialization".toString() }
            def saved = settings.collectEntries { [(it): execute("SELECT @@$it")[0][0]] }
            String properties
            if (lance) {
                properties = """'type'='lance','lance.catalog.type'='filesystem','warehouse'='s3://warehouse/lance',
                    's3.endpoint'='http://${config.externalEnvIp}:${config.iceberg_minio_port}',
                    's3.access_key'='admin','s3.secret_key'='password','s3.region'='us-east-1','use_path_style'='true'"""
            } else {
                String type = connector == 'hive' ? "'type'='hms'" : "'type'='iceberg','iceberg.catalog.type'='hms'"
                properties = """$type,'hive.metastore.uris'='thrift://${config.externalEnvIp}:${config[prefix + 'HmsPort']}',
                    'fs.defaultFS'='hdfs://${config.externalEnvIp}:${config[prefix + 'HdfsPort']}'"""
            }
            execute("CREATE CATALOG $catalog PROPERTIES ($properties)")
            def cleanup = {
                try {
                    saved.each { key, value -> sql("SET $key=$value") }
                } finally {
                    try {
                        if (!lance) { sql("DROP DATABASE IF EXISTS $catalog.$db FORCE") }
                    } finally {
                        sql("DROP CATALOG IF EXISTS $catalog")
                    }
                }
            }
            HistoryJournal.withCleanup(cleanup) {
                if (!lance) { sql("CREATE DATABASE $catalog.$db") }
                runner.run(plans, budget)
            }
        }
    }
}
