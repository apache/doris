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

suite("test_hive_add_partition_directory", "p0,external,hive,external_docker,external_docker_hive") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableHiveTest"))) {
        return
    }

    for (String hivePrefix : ["hive2", "hive3"]) {
        setHivePrefix(hivePrefix)
        String host = context.config.otherConfigs.get("externalEnvIp")
        String hmsPort = context.config.otherConfigs.get(hivePrefix + "HmsPort")
        String hdfsPort = context.config.otherConfigs.get(hivePrefix + "HdfsPort")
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
        hive_docker """alter table hive_add_partition_directory add partition (dt='reserved')
                       location '/user/hive/warehouse/write_test.db/hive_add_partition_directory/dt=b'"""
        sql """refresh catalog ${catalog}"""
        sql """insert into hive_add_partition_directory values ('original', 'reserved'), ('keep', 'a')"""
        sql """refresh catalog ${catalog}"""
        test {
            sql """insert into hive_add_partition_directory partition(dt='b') select 'new'"""
            exception "Partition destination already exists:"
        }
        test {
            sql """insert overwrite table hive_add_partition_directory
                   values ('replace', 'a'), ('conflict', 'b'), ('add', 'c')"""
            exception "Partition destination already exists:"
        }
        sql """refresh catalog ${catalog}"""
        qt_preserved """select k, dt from hive_add_partition_directory order by dt, k"""
        sql """drop catalog ${catalog}"""
    }
}
