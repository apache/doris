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

SET hive.metastore.warehouse.dir=${hivevar:paimon_warehouse_PROVIDER};
CREATE DATABASE IF NOT EXISTS ${hivevar:paimon_database_PROVIDER};
USE ${hivevar:paimon_database_PROVIDER};
DROP TABLE IF EXISTS external_test_table;
CREATE EXTERNAL TABLE external_test_table
STORED BY 'org.apache.paimon.hive.PaimonStorageHandler'
LOCATION '${hivevar:paimon_warehouse_PROVIDER}/${hivevar:paimon_database_PROVIDER}.db/hive_test_table';
