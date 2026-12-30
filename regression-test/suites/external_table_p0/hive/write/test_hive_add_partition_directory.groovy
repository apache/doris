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

import org.apache.doris.regression.util.Hdfs
import org.apache.hadoop.fs.Path

suite("test_hive_add_partition_directory", "p0,external,hive,external_docker,external_docker_hive") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableHiveTest"))) {
        return
    }

    for (String hivePrefix : ["hive2", "hive3"]) {
        setHivePrefix(hivePrefix)
        String host = context.config.otherConfigs.get("externalEnvIp")
        String hmsPort = context.config.otherConfigs.get(hivePrefix + "HmsPort")
        String hdfsPort = context.config.otherConfigs.get(hivePrefix + "HdfsPort")
        String hdfsUser = context.config.otherConfigs.get("hdfsUser")
        if (hdfsUser == null || hdfsUser.isEmpty()) {
            hdfsUser = "root"
        }
        String catalog = "test_${hivePrefix}_add_partition_directory"
        sql """drop catalog if exists ${catalog}"""
        sql """create catalog ${catalog} properties (
            'type'='hms',
            'hive.metastore.uris'='thrift://${host}:${hmsPort}',
            'fs.defaultFS'='hdfs://${host}:${hdfsPort}'
        )"""
        sql """use ${catalog}.write_test"""
        hive_docker """use write_test"""
        hive_docker """drop table if exists hive_add_partition_directory"""
        hive_docker """create table hive_add_partition_directory (k string)
                       partitioned by (dt string) stored as parquet"""
        // HMS has no partition b, but its default directory already belongs to another partition.
        // Create the occupied directory explicitly so the test does not depend on Hive creating it.
        String reservedLocation = '/user/hive/warehouse/write_test.db/hive_add_partition_directory/dt=b'
        Hdfs hdfs = new Hdfs("hdfs://${host}:${hdfsPort}", hdfsUser, context.config.dataPath + "/")
        Path reservedPath = new Path(reservedLocation)
        hdfs.fs.withCloseable { fs ->
            if (!fs.exists(reservedPath)) {
                fs.mkdirs(reservedPath)
            }
            assertTrue(fs.exists(reservedPath))
        }
        hive_docker """alter table hive_add_partition_directory add partition (dt='reserved')
                       location '${reservedLocation}'"""
        sql """refresh catalog ${catalog}"""
        sql """insert into hive_add_partition_directory values ('original', 'reserved'), ('keep', 'a')"""
        sql """refresh catalog ${catalog}"""
        test {
            sql """insert into hive_add_partition_directory partition(dt='b') select 'new'"""
            exception "Partition destination already exists"
        }
        test {
            sql """insert overwrite table hive_add_partition_directory
                   values ('replace', 'a'), ('conflict', 'b'), ('add', 'c')"""
            exception "Partition destination already exists"
        }
        sql """refresh catalog ${catalog}"""
        qt_preserved """select k, dt from hive_add_partition_directory order by dt, k"""
        // Verify the failed batch did not register partitions in HMS, including empty partitions.
        def partitions = hive_docker("show partitions hive_add_partition_directory")
        assertEquals(["dt=a", "dt=reserved"] as Set, partitions.collect { it[0] } as Set)
        // A successful retry also proves that no unregistered dt=c directory was left on HDFS.
        sql """insert into hive_add_partition_directory partition(dt='c') select 'retry'"""
        // The CTAS fallback must drop only metadata, even after its Hive source scan finishes.
        hive_docker """drop table if exists hive_add_partition_directory_ctas"""
        Path ctasRoot = new Path("/tmp/${catalog}_${UUID.randomUUID()}")
        new Hdfs("hdfs://${host}:${hdfsPort}", hdfsUser, context.config.dataPath + "/").fs.withCloseable { fs ->
            def markers = ["dt=a/old", "dt=b/keep"]
            markers.each { name ->
                fs.create(new Path(ctasRoot, name), false).withCloseable { it.writeUTF(name) }
            }
            test {
                sql """create table ${catalog}.write_test.hive_add_partition_directory_ctas (k, dt) engine=hive
                       partition by list (dt) ()
                       properties ("location"="${ctasRoot}", "file_format"="parquet")
                       as select k, dt from hive_add_partition_directory where dt='a'"""
                exception "Partition destination already exists"
            }
            assertTrue(hive_docker("show tables like 'hive_add_partition_directory_ctas'").isEmpty())
            markers.each { name ->
                fs.open(new Path(ctasRoot, name)).withCloseable { assertEquals(name, it.readUTF()) }
            }
            fs.delete(ctasRoot, true)
        }
        sql """drop catalog ${catalog}"""
    }
}
