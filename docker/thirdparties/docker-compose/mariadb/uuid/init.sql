-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- Run before test_mariadb_uuid against MariaDB >= 10.7.
CREATE DATABASE IF NOT EXISTS uuid_transport;
USE uuid_transport;
DROP TABLE IF EXISTS uuid_values;
CREATE TABLE uuid_values(id INT PRIMARY KEY, u UUID NULL);
INSERT INTO uuid_values VALUES
(1,'00112233-4455-6677-8899-aabbccddeeff'),
(2,'fedcba98-7654-3210-8123-456789abcdef'),(3,NULL),
(4,'00000000-0000-0000-0000-000000000000');
DROP TABLE IF EXISTS uuid_ordering;
CREATE TABLE uuid_ordering(id INT PRIMARY KEY, u UUID NOT NULL);
INSERT INTO uuid_ordering VALUES
(1,'ffffffff-0000-1000-8000-000000000000'),
(2,'00000000-ffff-1fff-8000-ffffffffffff');
CREATE OR REPLACE VIEW uuid_case_ordering AS
SELECT x.id, x.u, y.u AS v, 10 AS a, 20 AS b, 30 AS c, 10 AS d
FROM uuid_ordering x JOIN uuid_ordering y ON x.id <> y.id;
