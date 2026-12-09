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


use paimon;
-- Isolate new PK/collection fixtures from run15's table-list expectations.
create database if not exists test_paimon_spark_blob_pk;
use test_paimon_spark_blob_pk;

create or replace temporary view blob_pk_initial as
select * from values
    (1, 'initial', unhex('68656C6C6F')),
    (2, 'empty', unhex('')),
    (3, 'null', cast(null as binary)),
    (4, 'binary', unhex('00FF80')),
    (5, 'deleted', unhex('FF'))
as seed(id, note, image);

-- Independent ordinary columns describe the final rows after update/delete.
drop table if exists blob_expected_scalar;
create table blob_expected_scalar (id int, note string, image binary) using paimon;
insert into blob_expected_scalar values
    (1, 'updated', unhex('6E6577')), (2, 'empty', unhex('')),
    (3, 'null', cast(null as binary)), (4, 'binary', unhex('00FF80'));

drop table if exists blob_pk_scalar;
create table blob_pk_scalar (id int, note string, image binary) using paimon tblproperties (
    'primary-key' = 'id', 'bucket' = '1', 'file.format' = 'parquet',
    'merge-engine' = 'deduplicate', 'changelog-producer' = 'none',
    'deletion-vectors.enabled' = 'true',
    'blob-field' = 'image', 'write-only' = 'true'
);
insert into blob_pk_scalar select * from blob_pk_initial;
insert into blob_pk_scalar values (1, 'updated', unhex('6E6577'));
-- Materialize write-only DV inputs before DELETE reads its target rows.
-- Otherwise id=5 is not visible to the DELETE scan and no deletion is committed.
alter table blob_pk_scalar set tblproperties ('write-only' = 'false');
call sys.compact(table => 'blob_pk_scalar');
delete from blob_pk_scalar where id = 5;
call sys.compact(table => 'blob_pk_scalar');

drop table if exists blob_pk_merge;
create table blob_pk_merge (id int, note string, image binary) using paimon tblproperties (
    'primary-key' = 'id', 'bucket' = '1', 'file.format' = 'parquet',
    'merge-engine' = 'deduplicate', 'changelog-producer' = 'none',
    'deletion-vectors.enabled' = 'false',
    'blob-field' = 'image', 'write-only' = 'true'
);
insert into blob_pk_merge select * from blob_pk_initial;
insert into blob_pk_merge values (1, 'updated', unhex('6E6577'));
delete from blob_pk_merge where id = 5;

create or replace temporary view blob_collection_initial as
select * from values
    (1, 'null_containers', cast(null as array<binary>), cast(null as map<string,binary>)),
    (2, 'empty_containers', cast(array() as array<binary>), cast(map() as map<string,binary>)),
    (3, 'mixed', array(unhex(''), cast(null as binary), unhex('00FF80')),
         map('empty', unhex(''), 'nil', cast(null as binary), 'raw', unhex('00FF80'))),
    (4, 'null_elements', array(cast(null as binary)), map('nil', cast(null as binary))),
    (5, 'deleted', array(unhex('FF')), map('raw', unhex('FF')))
as seed(id, note, gallery, assets);

create or replace temporary view blob_collection_updated as
select * from values
    (3, 'updated', array(unhex('FF0080'), cast(null as binary), unhex('')),
         map('empty', unhex(''), 'nil', cast(null as binary), 'raw', unhex('00FF80'))),
    (4, 'cleared', cast(array() as array<binary>), cast(map() as map<string,binary>))
as seed(id, note, gallery, assets);

drop table if exists blob_expected_collections;
create table blob_expected_collections (
    id int, note string, gallery array<binary>, assets map<string,binary>
) using paimon;
insert into blob_expected_collections
select * from blob_collection_initial where id in (1, 2);
insert into blob_expected_collections select * from blob_collection_updated;

drop table if exists blob_pk_collections;
create table blob_pk_collections (
    id int, note string, gallery array<binary>, assets map<string,binary>
) using paimon tblproperties (
    'primary-key' = 'id', 'bucket' = '1', 'file.format' = 'parquet',
    'merge-engine' = 'deduplicate', 'changelog-producer' = 'none',
    'deletion-vectors.enabled' = 'true',
    'blob-field' = 'gallery,assets', 'write-only' = 'true'
);
insert into blob_pk_collections select * from blob_collection_initial;
insert into blob_pk_collections select * from blob_collection_updated;
-- Materialize write-only DV inputs before DELETE reads its target rows.
-- Otherwise id=5 is not visible to the DELETE scan and no deletion is committed.
alter table blob_pk_collections set tblproperties ('write-only' = 'false');
call sys.compact(table => 'blob_pk_collections');
delete from blob_pk_collections where id = 5;
call sys.compact(table => 'blob_pk_collections');

-- Append collection storage is routed to JNI. Projecting only these columns must
-- still request SDK descriptors before Doris checks each element's payload limit.
drop table if exists blob_expected_append_collections;
create table blob_expected_append_collections (
    id int, note string, gallery array<binary>, assets map<string,binary>
) using paimon;
insert into blob_expected_append_collections select * from blob_collection_initial;

drop table if exists blob_append_collections;
create table blob_append_collections (
    id int, note string, gallery array<binary>, assets map<string,binary>
) using paimon tblproperties (
    'file.format' = 'parquet', 'row-tracking.enabled' = 'true',
    'data-evolution.enabled' = 'true', 'blob-field' = 'gallery,assets', 'write-only' = 'true'
);
insert into blob_append_collections select * from blob_collection_initial;
