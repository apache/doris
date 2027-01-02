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

suite("test_plain_decimal_expressions") {
    qt_operators """
        SELECT 1.25+2.50, 3.0-0.25, 0.12*0.50, 1.25<=1.250, 2.5 IN (0.0, 2.50, 3.1)
    """
    qt_values """
        SELECT t.id, t.v FROM (VALUES (1 AS id, 001.230 AS v), (2, -0.125), (3, 4.50e1), (4, .75)) t
        WHERE t.v BETWEEN -0.25 AND 45.0 ORDER BY t.id
    """
}
