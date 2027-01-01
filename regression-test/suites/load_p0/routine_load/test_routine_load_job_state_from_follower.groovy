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

import org.apache.doris.regression.Config
import org.apache.doris.regression.suite.ClusterOptions
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.ProducerConfig

// SHOW ROUTINE LOAD forwards to the master, so a follower reports the master's job state.
// information_schema.routine_load_jobs is a normal SELECT and does not forward: its schema scan
// calls back into the FE named in the plan. With RUNNING deliberately not journaled, the follower's
// local state stays NEED_SCHEDULE unless the plan points the scan at the master FE. This test needs
// multiple FEs, so it can only run in a docker cluster.
suite("test_routine_load_job_state_from_follower", "docker") {
    def options = new ClusterOptions()
    options.setFeNum(2)
    options.setBeNum(1)
    docker(options) {
        String enabled = context.config.otherConfigs.get("enableKafkaTest")
        String kafkaPort = context.config.otherConfigs.get("kafka_port")
        String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
        if (enabled == null || !enabled.equalsIgnoreCase("true")) {
            return
        }

        def kafkaBroker = "${externalEnvIp}:${kafkaPort}"
        def topic = "test_routine_load_job_state_from_follower"
        def dbName = "test_routine_load_job_state_from_follower"
        def tableName = "test_routine_load_job_state_from_follower"
        def jobName = "test_routine_load_job_state_from_follower"

        def props = new Properties()
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBroker.toString())
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000")
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000")
        def producer = new KafkaProducer<>(props)
        try {
            for (int i = 0; i < 5; i++) {
                producer.send(new ProducerRecord<>(topic, null, "${i},data_${i}".toString()))
            }
        } finally {
            producer.close()
        }

        def masterFe = cluster.getMasterFe()
        def followerFe = cluster.getAllFrontends().find { fe -> fe.index != masterFe.index }
        assertNotNull(followerFe, "a follower FE is required")
        // Schema-less URLs: the fresh docker cluster has no database yet, and the framework
        // creates one only when the first SQL connection is opened.
        def masterUrl = Config.buildUrlWithDb(masterFe.host, masterFe.queryPort, "")
        def followerUrl = Config.buildUrlWithDb(followerFe.host, followerFe.queryPort, "")
        context.connectTo(masterUrl, context.config.jdbcUser, context.config.jdbcPassword)

        try {
            sql "DROP DATABASE IF EXISTS ${dbName}"
            sql "CREATE DATABASE ${dbName}"
            sql "USE ${dbName}"
            sql """
                CREATE TABLE ${tableName} (
                    k1 INT NULL,
                    k2 STRING NULL
                )
                DUPLICATE KEY(k1)
                DISTRIBUTED BY HASH(k1) BUCKETS 3
                PROPERTIES ("replication_allocation" = "tag.location.default: 1")
            """
            sql """
                CREATE ROUTINE LOAD ${jobName} ON ${tableName}
                COLUMNS TERMINATED BY ","
                PROPERTIES ("max_batch_interval" = "5", "max_batch_rows" = "300000")
                FROM KAFKA (
                    "kafka_broker_list" = "${kafkaBroker}",
                    "kafka_topic" = "${topic}",
                    "property.group.id" = "test-job-state-from-follower",
                    "property.kafka_default_offsets" = "OFFSET_BEGINNING"
                )
            """

            def state = ""
            for (int i = 0; i < 60; i++) {
                state = sql("SHOW ROUTINE LOAD FOR ${jobName}")[0][8].toString()
                if (state == "RUNNING") {
                    break
                }
                sleep(1000)
            }
            assertEquals("RUNNING", state, "routine load job should reach RUNNING")

            // Master is the source of truth. Record what information_schema reports there.
            def masterTableState = sql_return_maparray(
                    "SELECT STATE FROM information_schema.routine_load_jobs WHERE JOB_NAME = '${jobName}'")[0].STATE
            assertEquals(state, masterTableState,
                    "information_schema.routine_load_jobs on master must match SHOW ROUTINE LOAD")

            // On the follower, SHOW forwards to master, but information_schema is a normal SELECT.
            // The schema scan must call back into master for both to report the same state.
            context.connectTo(followerUrl, context.config.jdbcUser, context.config.jdbcPassword)
            // SYNC waits for master journal replay so USE cannot race database creation.
            sql "SYNC"
            sql "USE ${dbName}"
            def followerShowState = sql("SHOW ROUTINE LOAD FOR ${jobName}")[0][8].toString()
            def followerTableState = sql_return_maparray(
                    "SELECT STATE FROM information_schema.routine_load_jobs WHERE JOB_NAME = '${jobName}'")[0].STATE
            assertEquals(state, followerShowState,
                    "SHOW ROUTINE LOAD on follower must match master state")
            assertEquals(masterTableState, followerTableState,
                    "information_schema.routine_load_jobs on follower must match master")
        } finally {
            context.connectTo(masterUrl, context.config.jdbcUser, context.config.jdbcPassword)
            try {
                sql "STOP ROUTINE LOAD FOR ${jobName}"
            } catch (Exception ignored) {
            }
            sql "DROP DATABASE IF EXISTS ${dbName}"
        }
    }
}
