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

suite("test_deltalake_execute", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_exec", "m6_exec")
    sql "drop table if exists maintenance"
    sql "create table maintenance (id int)"
    [
        'bad()': 'Unknown Delta Lake procedure',
        'vacuum("bad"="1")': 'Unknown Delta VACUUM argument',
        'vacuum("retain_hours"="24")': '168-hour safety threshold',
        'vacuum("mode"="invalid")': 'Unsupported Delta VACUUM mode',
        'vacuum() partition (p)': 'does not support PARTITION',
        'vacuum() where id=1': 'WHERE condition is not supported',
        'optimize("invalid"="1")': 'Unknown Delta OPTIMIZE argument',
        'optimize("zorder_by"="id")': 'Unknown Delta OPTIMIZE argument',
        'optimize("full"="false")': 'Unknown Delta OPTIMIZE argument',
        'optimize("min-cube-size-bytes"="1024")': 'Unknown Delta OPTIMIZE argument',
        'optimize() partition (p)': 'does not support PARTITION',
        'optimize() where id=1': 'partition',
        'restore()': 'exactly one',
        'restore("version"="0","timestamp"="1")': 'exactly one',
        'restore("version"="-1")': 'non-negative integer',
        'restore("bad"="0")': 'Unknown Delta RESTORE argument',
        'restore("version"="0") partition (p)': 'does not support PARTITION',
        'restore("version"="0") partition (*)': 'does not support partition specification',
        'restore("version"="0") where id=1': 'WHERE condition is not supported'
    ].each { action, reason ->
        test {
            sql "alter table maintenance execute ${action}"
            exception reason
        }
    }
}
