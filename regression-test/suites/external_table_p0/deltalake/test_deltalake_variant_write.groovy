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

import groovy.json.JsonSlurper
import org.apache.doris.regression.action.ProfileAction
import org.apache.doris.regression.util.JdbcUtils
import org.apache.parquet.format.FieldRepetitionType
import org.apache.parquet.format.FileMetaData
import org.apache.thrift.protocol.TCompactProtocol
import org.apache.thrift.transport.TIOStreamTransport

import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager

suite("test_deltalake_variant_write", "p0,external,deltalake,external_docker") {
    def cfg = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(cfg.get("enableDeltaLakeTest"))) {
        return
    }
    String warehouse = cfg.get("deltalakeWarehouse")
    if (!warehouse?.startsWith("file:") || !cfg.get("deltalakeSparkPort")) {
        return
    }
    Path root = Files.createTempDirectory(Files.createDirectories(Path.of(URI.create(warehouse))), "variant-write-")
    String catalog = "test_deltalake_variant_write"
    String db = "write_variant"
    String sparkHost = cfg.get("externalEnvIp")
    String sparkPort = cfg.get("deltalakeSparkPort")
    def parser = new JsonSlurper()
    def profiles = new ProfileAction(context)

    def footer = { String location ->
        new RandomAccessFile(Path.of(URI.create(location)).toFile(), "r").withCloseable { file ->
            file.seek(file.length() - 8)
            byte[] trailer = new byte[8]
            file.readFully(trailer)
            assertEquals("PAR1", new String(trailer, 4, 4, "US-ASCII"))
            int length = ByteBuffer.wrap(trailer).order(ByteOrder.LITTLE_ENDIAN).getInt()
            file.seek(file.length() - 8 - length)
            byte[] bytes = new byte[length]
            file.readFully(bytes)
            def metadata = new FileMetaData()
            metadata.read(new TCompactProtocol(new TIOStreamTransport(new ByteArrayInputStream(bytes))))
            metadata
        }
    }
    def readBound = { byte[] value ->
        ByteBuffer field = ByteBuffer.wrap(value).order(ByteOrder.LITTLE_ENDIAN)
        value.length == 4 ? (long) field.getInt() : field.getLong()
    }
    def paths = { String table ->
        sql('select path from ' + table + '$files`').collect { it[0].toString() }
    }
    def counter = { String profile, String key ->
        def matches = profile =~ /- ${key}:\s+([^\n]+)/
        long total = 0
        while (matches.find()) {
            def value = matches.group(1)
            def exact = value =~ /\(([0-9,]+)\)/
            total += (exact.find() ? exact.group(1) : (value =~ /([0-9,]+)/)[0][1]).replace(",", "").toLong()
        }
        total
    }
    def rows = { dbRows ->
        dbRows.collect { row ->
            [row[0] as long, row[1] == null ? null : parser.parseText(row[1].toString()), row[2]]
        }
    }
    long needle = 20123
    sql "drop catalog if exists ${catalog}"
    sql "create catalog ${catalog} properties ('type'='deltalake', 'warehouse'='${root.toUri()}')"
    try {
        sql "create database ${catalog}.${db}"
        sql "set time_zone='UTC'"
        sql "set enable_sql_cache=false"
        sql "set parallel_pipeline_task_num=1"

        Class.forName("org.apache.hive.jdbc.HiveDriver")
        DriverManager.getConnection("jdbc:hive2://${sparkHost}:${sparkPort}/default",
                "hadoop", "hadoop").withCloseable { spark ->
            def sparkSql = { String statement -> JdbcUtils.executeToList(spark, statement)[0] }
            assertTrue(sparkSql("select version()")[0][0].toString().startsWith("4.0.1"))
            sparkSql("set spark.sql.session.timeZone=UTC")
            sparkSql("set spark.sql.parquet.enableVectorizedReader=false")
            sparkSql("set spark.sql.variant.allowReadingShredded=true")

            // Spark must also decode ordinary two-field Variant groups, including the
            // distinction between a JSON null and a SQL NULL.
            String plain = "${catalog}.${db}.unshredded"
            String sparkPlain = "delta.`${root.resolve(db).resolve('unshredded').toUri()}`"
            sql "create table ${plain} (id int not null, v variant)"
            sql """insert into ${plain} values (1,parse_to_variant('{"a":1}')),
                    (2,parse_to_variant('null')), (3,cast(null as variant))"""
            String projection = "select id,to_json(v),cast(v is null as int) from "
            def sparkRows = rows(sparkSql("${projection}${sparkPlain} order by id"))
            assertEquals(3, sparkRows.size())
            assertEquals(sparkRows, rows(sql("${projection}${plain} order by id")))

            for (String mode : ["none", "name"]) {
                String shortName = "shredded_${mode}"
                String target = "${catalog}.${db}.${shortName}"
                String files = "${catalog}.${db}.`" + shortName
                String sparkTarget = "delta.`${root.resolve(db).resolve(shortName).toUri()}`"
                sql """create table ${target} (id int not null, v variant)
                       properties ('delta.columnMapping.mode'='${mode}', 'delta.enableVariantShredding'='true')"""
                sql """insert into ${target} values
                       (-9,cast(cast('{"stable":1,"k":7,"o":{"n":42}}' as json) as variant)),
                       (-8,cast(cast('{"stable":2,"o":{"n":43}}' as json) as variant)),
                       (-7,cast(cast('{"stable":3,"k":null,"o":{"n":44}}' as json) as variant)),
                       (-6,cast(cast('{"stable":4,"k":"conflict","o":{"n":45,"other":1}}' as json) as variant)),
                       (-5,cast(cast('{"stable":5,"k":11,"extra":{"z":1}}' as json) as variant)),
                       (-4,cast(cast('{}' as json) as variant)),
                       (-3,cast(cast('null' as json) as variant)),
                       (-2,cast(null as variant)),
                       (-1,cast(cast('[{"x":6},7]' as json) as variant))"""
                for (long offset : [0L, 20000L]) {
                    sql """insert into ${target}
                           select cast(number+${offset} as int),
                                  cast(cast(concat('{"k":',cast(number+${offset} as string),'}') as json) as variant)
                           from numbers("number"="8192")"""
                }

                def dorisPaths = paths(files)
                assertTrue(dorisPaths.size() >= 3)
                int eligibleGroups = 0
                int disjointGroups = 0
                int physicallyShredded = 0
                dorisPaths.each { location ->
                    def metadata = footer(location)
                    // The root's first child is the primitive id. The second is the Variant
                    // group, whose physical name depends on column mapping. Spark 4.0 reads
                    // the logical type from Delta and rejects Parquet's VARIANT annotation.
                    def schema = metadata.getSchema()
                    assertEquals(2, schema[0].getNumChildren())
                    assertTrue(schema[1].isSetType())
                    def rootVariant = schema[2]
                    assertFalse(rootVariant.isSetType())
                    assertFalse(rootVariant.isSetLogicalType())
                    assertTrue(rootVariant.getNumChildren() in [2, 3])
                    assertEquals(["metadata", "value"], schema[3..4]*.name)
                    assertEquals(FieldRepetitionType.REQUIRED, schema[3].getRepetitionType())
                    if (rootVariant.getNumChildren() == 3) {
                        assertEquals("typed_value", schema[5].name)
                    }
                    assertEquals(mode == "name", rootVariant.isSetFieldId())
                    def internal = metadata.getSchema().findAll {
                        ["metadata", "value", "typed_value", "stable", "k", "o", "n"].contains(it.name)
                    }
                    assertTrue(internal.every { !it.isSetFieldId() })
                    if (rootVariant.getNumChildren() == 3) {
                        ++physicallyShredded
                        def requiredKey = metadata.getSchema().find {
                            ["stable", "k"].contains(it.name) && it.getNumChildren() == 2
                        }
                        assertNotNull(requiredKey)
                        assertEquals(FieldRepetitionType.REQUIRED, requiredKey.getRepetitionType())
                    }
                    metadata.getRowGroups().each { group ->
                        def columns = group.getColumns().collectEntries { [it.getMetaData().getPathInSchema(), it.getMetaData()] }
                        def rootFallback = columns[[rootVariant.getName(), "value"]]?.statistics
                        def keyFallback = columns[[rootVariant.getName(), "typed_value", "k", "value"]]?.statistics
                        def typed = columns[[rootVariant.getName(), "typed_value", "k", "typed_value"]]?.statistics
                        if (typed?.isSetMinValue() && typed.isSetMaxValue()
                                && rootFallback?.isSetNullCount() && keyFallback?.isSetNullCount()
                                && rootFallback.getNullCount() == group.getNumRows() && keyFallback.getNullCount() == group.getNumRows()) {
                            ++eligibleGroups
                            long lo = readBound(typed.getMinValue())
                            long hi = readBound(typed.getMaxValue())
                            assertTrue(lo <= hi)
                            if (needle < lo || needle > hi) {
                                ++disjointGroups
                            }
                        }
                    }
                }
                assertTrue(physicallyShredded >= 2)
                assertTrue(disjointGroups > 0)
                assertEquals(1, eligibleGroups - disjointGroups)
                logger.info("Variant ${mode}: ${disjointGroups}/${eligibleGroups} typed-only groups exclude ${needle}")

                String token = "variant_leaf_" + UUID.randomUUID().toString().replace("-", "")
                sql "set enable_profile=true"
                sql "set profile_level=2"
                String filter = "select id from ${target} where cast(v['k'] as bigint)=${needle} /* ${token} */"
                assertEquals([[needle]], sql(filter).collect { [it[0] as long] })
                def counters = ["VariantLeafProjectionRowGroupColumns", "RowGroupsFilteredByMinMax",
                                "FilteredRowsByLazyRead"]
                String profile = profiles.getProfileBySql(token, counters)
                assertTrue(counter(profile, counters[0]) > 0)
                assertTrue(counter(profile, counters[1]) > 0 || counter(profile, counters[2]) > 0)
                sql "set enable_profile=false"

                String dorisRead = "select id,to_json(v),cast(v is null as int) from ${target}"
                String sparkRead = "select id,to_json(v),cast(v is null as int) from ${sparkTarget}"
                assertEquals(rows(sparkSql("${sparkRead} order by id")), rows(sql("${dorisRead} order by id")))
                quickTest("doris_${mode}", "${dorisRead} where id < 0 order by id")

                sparkSql("set spark.sql.variant.writeShredding.enabled=true")
                sparkSql("set spark.sql.variant.forceShreddingSchemaForTest=struct<k:bigint>")
                sparkSql("""insert into ${sparkTarget}
                            select 50000,parse_json('{"k":81,"other":{"x":1}}')""")
                sql "refresh table ${target}"
                def sparkPaths = paths(files) - dorisPaths
                assertEquals(1, sparkPaths.size())
                assertTrue(footer(sparkPaths[0]).getSchema().any { it.name == "typed_value" })
                assertEquals(rows(sparkSql("${sparkRead} order by id")), rows(sql("${dorisRead} order by id")))
                quickTest("spark_append_${mode}", "${dorisRead} where id = 50000 order by id")
            }
        }
    } finally {
        sql "drop catalog if exists ${catalog}"
    }
}
