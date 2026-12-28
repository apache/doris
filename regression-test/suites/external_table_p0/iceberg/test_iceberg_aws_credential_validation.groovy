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

suite("test_iceberg_aws_credential_validation", "p0,external") {
    sql "DROP CATALOG IF EXISTS test_iceberg_aws_credentials"
    sql "DROP CATALOG IF EXISTS test_iceberg_aws_credentials_invalid"
    sql """CREATE CATALOG test_iceberg_aws_credentials PROPERTIES (
        'type' = 'iceberg', 'iceberg.catalog.type' = 'glue',
        'warehouse' = 's3://fixture-bucket/warehouse',
        'glue.endpoint' = 'https://glue.us-west-2.amazonaws.com',
        'glue.access_key' = 'glue-test-ak', 'glue.secret_key' = 'glue-test-sk',
        'glue.session_token' = 'glue-test-token')"""
    ['s3.access_key', 's3.secret_key', 's3.session_token',
            's3.access-key-id', 's3.secret-access-key', 's3.session-token'].each { key ->
        String error = key.contains('token')
                ? 's3.session_token requires s3.access_key and s3.secret_key'
                : 's3.access_key and s3.secret_key must be set together'
        // Neither DDL may publish a tuple that only fails when the catalog is rebuilt.
        test {
            sql """CREATE CATALOG test_iceberg_aws_credentials_invalid PROPERTIES (
                'type' = 'iceberg', 'iceberg.catalog.type' = 'glue',
                'glue.endpoint' = 'https://glue.us-west-2.amazonaws.com',
                'glue.access_key' = 'glue-test-ak', 'glue.secret_key' = 'glue-test-sk',
                '${key}' = 'partial-test-value')"""
            exception error
        }
        test {
            sql """ALTER CATALOG test_iceberg_aws_credentials SET PROPERTIES (
                '${key}' = 'partial-test-value')"""
            exception error
        }
    }
    // A rejected update must leave both aliases unmodified, so this complete update remains valid.
    sql """ALTER CATALOG test_iceberg_aws_credentials SET PROPERTIES (
        's3.access_key' = 'storage-test-ak', 's3.secret_key' = 'storage-test-sk')"""
    sql """ALTER CATALOG test_iceberg_aws_credentials SET PROPERTIES (
        's3.access_key' = 'rotated-test-ak')"""
}
