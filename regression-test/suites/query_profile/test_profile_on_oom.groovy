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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import org.apache.doris.regression.action.ProfileAction

suite('test_profile_on_oom') {
    sql 'set enable_profile = false'
    sql 'set enable_spill = false'
    sql 'set enable_reserve_memory = false'
    sql 'set exec_mem_limit = 16777216'
    sql 'set profile_level = 2'
    def profiles = new ProfileAction(context)
    def token = "oom_profile_" + UUID.randomUUID().toString().replace("-", "")
    def findProfile = { String suffix ->
        profiles.getProfileList().find { it["Sql Statement"].toString().contains(token + suffix) }
    }
    def query = { String suffix ->
        """select count(distinct number) as ${token}${suffix} from numbers("number"="2000000")"""
    }

    sql """select sum(number) as ${token}_success from numbers("number"="100")"""
    assertNull(findProfile('_success'))

    def checkOom = { String suffix, String prefix = '' ->
        test {
            sql(prefix + query(suffix))
            exception 'requested_bytes='
        }
        // Some fragments may have finished before cancellation reached their BE.
        awaitUntil(30) {
            def entry = findProfile(suffix)
            if (entry == null) {
                return false
            }
            def text = profiles.getProfile(entry["Profile ID"].toString())
            def failure = text =~ /requested_bytes=(\d+), (?:previous_bytes=\d+, )?operator=([^,]+), node_id=(\d+), instance_id=([0-9a-f]+-[0-9a-f]+)/
            text.contains("MemoryFailure") && failure.find() && text.contains("OOM:") &&
                    text.contains("Instance ID: " + failure.group(4)) &&
                    text.contains("Plan Node ID: " + failure.group(3)) &&
                    text.contains("Operator: " + failure.group(2)) &&
                    text.contains("Requested Bytes: " + failure.group(1)) && text.contains("MemoryUsagePeak") &&
                    text.contains("TaskCpuTime")
        }
    }
    checkOom('_automatic')

    sql 'drop table if exists profile_on_oom_target'
    sql '''create table profile_on_oom_target (n bigint) duplicate key(n)
           distributed by hash(n) buckets 1 properties("replication_num"="1")'''
    checkOom('_insert', 'insert into profile_on_oom_target ')

    // A short OOM query must survive the duration filter for explicit profiles.
    sql 'set enable_profile = true'
    sql 'set auto_profile_threshold_ms = 3600000'
    checkOom('_explicit')
}
