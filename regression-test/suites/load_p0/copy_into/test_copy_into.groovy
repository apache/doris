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

suite("test_copy_into", "p0") {
    test {
        sql "COPY INTO t FROM @stage"
        exception "mismatched input 'COPY'"
    }
    test {
        sql "SHOW COPY"
        exception "no viable alternative at input 'SHOW COPY'"
    }
    test {
        sql "CREATE STAGE s"
        exception "no viable alternative at input 'CREATE STAGE'"
    }
    test {
        sql "DROP STAGE s"
        exception "no viable alternative at input 'DROP STAGE'"
    }
    test {
        sql "SHOW STAGES"
        exception "no viable alternative at input 'SHOW STAGES'"
    }
    test {
        sql "GRANT USAGE_PRIV ON STAGE s TO ROLE r"
        exception "extraneous input 's' expecting 'TO'"
    }
    test {
        sql "REVOKE USAGE_PRIV ON STAGE s FROM ROLE r"
        exception "extraneous input 's' expecting 'FROM'"
    }
}
