CREATE DATABASE IF NOT EXISTS hdfs_db;
USE hdfs_db;
drop table if exists external_test_table;
create table external_test_table(
    a INT COMMENT 'The a field',
    b STRING COMMENT 'The b field'
)
STORED BY 'org.apache.paimon.hive.PaimonStorageHandler';
INSERT INTO external_test_table VALUES(11111111, "hdfs_db_test");
