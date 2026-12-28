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

import org.apache.doris.regression.suite.ClusterOptions

suite("test_s3_rate_limiter_cpu_resize", "docker") {
    long getQpsPerCore = 11
    long putQpsPerCore = 13
    long getBytesPerCore = 1024 * 1024
    long putBytesPerCore = 2 * 1024 * 1024

    def options = new ClusterOptions()
    options.cloudMode = false
    options.feNum = 1
    options.beNum = 1
    options.msNum = 0
    options.recyclerNum = 0
    options.beConfigs += [
            "enable_s3_rate_limiter=true",
            "s3_rate_limiter_cpu_cores_override=2",
            "s3_get_requests_per_second_per_core=${getQpsPerCore}",
            "s3_put_requests_per_second_per_core=${putQpsPerCore}",
            "s3_get_requests_per_second_max=0",
            "s3_put_requests_per_second_max=0",
            "s3_get_bytes_per_second_per_core=${getBytesPerCore}",
            "s3_put_bytes_per_second_per_core=${putBytesPerCore}",
            "s3_get_bytes_per_second_max=0",
            "s3_put_bytes_per_second_max=0"
    ]

    docker(options) {
        // Use the core override to exercise the daemon independently of host CPU quotas.
        // Internal-vault request mapping and throttling are covered by test_s3_rate_limiter.
        def be = cluster.getBeByIndex(1)
        assertNotNull(be)

        File beLog = new File(be.getLogFilePath())
        assertTrue(beLog.exists(), "BE log does not exist: ${beLog}")

        def expectedResetLogs = { int cores ->
            long getQps = getQpsPerCore * cores
            long putQps = putQpsPerCore * cores
            long getBytes = getBytesPerCore * cores
            long putBytes = putBytesPerCore * cores
            return [
                    "reset S3 get QPS rate limiter, qps=${getQps}, burst=${getQps}, " +
                            "count_limit=0, cores=${cores}",
                    "reset S3 put QPS rate limiter, qps=${putQps}, burst=${putQps}, " +
                            "count_limit=0, cores=${cores}",
                    "reset S3 get bytes rate limiter, bytes_per_second=${getBytes}, cores=${cores}",
                    "reset S3 put bytes rate limiter, bytes_per_second=${putBytes}, cores=${cores}"
            ]
        }

        def updateCoreOverrideAndWaitForLimiter = { int cores ->
            int logOffset = beLog.getText("UTF-8").length()
            def (code, out, err) = curl("POST", "http://${be.host}:${be.httpPort}/api/update_config?" +
                    "s3_rate_limiter_cpu_cores_override=${cores}&persist=false")
            assertEquals(0, code, "Failed to set CPU override to ${cores}: ${err}")
            assertEquals("OK", parseJson(out)[0].status, "Failed to set CPU override to ${cores}: ${out}")

            List<String> expectedLogs = expectedResetLogs(cores)
            awaitUntil(35, 1) {
                String currentLog = beLog.getText("UTF-8")
                String newLog = currentLog.substring(Math.min(logOffset, currentLog.length()))
                return expectedLogs.every { newLog.contains(it) }
            }
        }

        // Let the first 10-second refresh initialize the limiters at two cores before resizing.
        sleep(12000)
        updateCoreOverrideAndWaitForLimiter(1)
        updateCoreOverrideAndWaitForLimiter(2)
    }
}
