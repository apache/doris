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

suite("test_external_catalog_ssrf", "p0,external,nonConcurrent") {
    def point = "CatalogEndpointSecurity.reject_host"
    // This fail-only policy injection exercises admission without the optional security SDK.
    // It never disables the real policy or permits an endpoint the real checker rejects.
    def googleCredentials = { kind, endpoint ->
        def credential = [type: kind, client_id: "fixture-client", client_secret: "fixture-secret",
                          refresh_token: "fixture-refresh"]
        credential[kind == "external_account_authorized_user" ? "token_url" : "token_uri"] = endpoint
        groovy.json.JsonOutput.toJson(credential)
    }
    // Legacy aliases and declared node lists must retain every active socket peer.
    def cases = [
        ["fluss_rest_storage_projection_create", [
                "type": "fluss",
                "fluss.bootstrap.servers": "catalog.example.com:9123",
                "fluss.lake.paimon.metastore": "rest",
                "fluss.lake.paimon.warehouse": "file:///fixtures/lake",
                "fluss.lake.paimon.uri": "http://storage.example.com/bucket/key",
                "fs.oss.support": "true",
                "oss.region": "test-region",
                "oss.use_path_style": "true",
                "oss.force_parsing_by_standard_uri": "true",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret"],
                [host: "storage.example.com", port: 80]],
        ["hive_raw_flavor", [
                "type": "hms",
                "hive.metastore.type": " dlf ",
                "dlf.catalog.proxyMode": "DLF_ONLY",
                "dlf.endpoint": "https://catalog.example.com",
                "fs.hdfs.support": "true",
                "hive.metastore.uris": "thrift://127.0.0.1:9083"],
                [host: "127.0.0.1", port: 9083]],
        ["co_oss_selected_create_minio", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "oss.region": "test-region",
                "s3.region": "test-region",
                "s3.endpoint": "http://127.0.0.1:9000",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "fs.minio.support": "true"],
                [host: "127.0.0.1", port: 9000]],
        ["co_oss_selected_create_ozone", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "oss.region": "test-region",
                "s3.region": "test-region",
                "s3.endpoint": "http://127.0.0.1:9000",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "fs.ozone.support": "true"],
                [host: "127.0.0.1", port: 9000]],
        ["co_oss_selected_create_cos", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "oss.region": "test-region",
                "s3.region": "test-region",
                "s3.endpoint": "http://127.0.0.1:9000",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "fs.cos.support": "true"],
                [host: "127.0.0.1", port: 9000]],
        ["co_oss_selected_create_obs", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "oss.region": "test-region",
                "s3.region": "test-region",
                "s3.endpoint": "http://127.0.0.1:9000",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "fs.obs.support": "true"],
                [host: "127.0.0.1", port: 9000]],
        ["bound_uri_hms_hms_create", [
                "type": "hms",
                "fs.hdfs.support": "true",
                "warehouse": "file:///fixtures/lake",
                "hive.metastore.type": "hms",
                "uri": "thrift://127.0.0.1:9083",
                "hive.metastore.uris": "\u001f"],
                [host: "127.0.0.1", port: 9083]],
        ["bound_uri_iceberg_hms_create", [
                "type": "iceberg",
                "fs.hdfs.support": "true",
                "warehouse": "file:///fixtures/lake",
                "hive.metastore.type": "hms",
                "uri": "thrift://127.0.0.1:9083",
                "hive.metastore.uris": "\u001f",
                "iceberg.catalog.type": "hms"],
                [host: "127.0.0.1", port: 9083]],
        ["bound_uri_paimon_hms_create", [
                "type": "paimon",
                "fs.hdfs.support": "true",
                "warehouse": "file:///fixtures/lake",
                "hive.metastore.type": "hms",
                "uri": "thrift://127.0.0.1:9083",
                "hive.metastore.uris": "\u001f",
                "paimon.catalog.type": "hms"],
                [host: "127.0.0.1", port: 9083]],
        ["bound_uri_iceberg_rest_create", [
                "type": "iceberg",
                "fs.hdfs.support": "true",
                "warehouse": "file:///fixtures/lake",
                "hive.metastore.type": "hms",
                "uri": "http://127.0.0.1/catalog",
                "iceberg.rest.uri": "\u001f",
                "iceberg.catalog.type": "rest"],
                [host: "127.0.0.1", port: 80]],
        ["bound_uri_paimon_rest_create", [
                "type": "paimon",
                "fs.hdfs.support": "true",
                "warehouse": "file:///fixtures/lake",
                "hive.metastore.type": "hms",
                "uri": "http://127.0.0.1/catalog",
                "paimon.rest.uri": "\u001f",
                "paimon.catalog.type": "rest"],
                [host: "127.0.0.1", port: 80]],
        ["bound_fluss_hms_uri_create", [
                "type": "fluss",
                "fluss.bootstrap.servers": "catalog.example.com:9123",
                "fluss.lake.paimon.metastore": "hive",
                "fluss.lake.paimon.uri": "thrift://127.0.0.1:9083",
                "fluss.lake.paimon.warehouse": "file:///fixtures/lake"],
                [host: "127.0.0.1", port: 9083]],
        ["azure_bare_alias_create_0", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.azure.support": "true",
                "azure.account_name": "fixtureaccount",
                "azure.account_key": "fixture-key",
                "azure.endpoint": "127.0.0.1"],
                [host: "127.0.0.1", port: 443]],
        ["azure_bare_alias_create_1", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.azure.support": "true",
                "azure.account_name": "fixtureaccount",
                "azure.account_key": "fixture-key",
                "s3.endpoint": "127.0.0.1"],
                [host: "127.0.0.1", port: 443]],
        ["azure_bare_alias_create_2", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.azure.support": "true",
                "azure.account_name": "fixtureaccount",
                "azure.account_key": "fixture-key",
                "AWS_ENDPOINT": "127.0.0.1"],
                [host: "127.0.0.1", port: 443]],
        ["azure_bare_alias_create_3", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.azure.support": "true",
                "azure.account_name": "fixtureaccount",
                "azure.account_key": "fixture-key",
                "endpoint": "127.0.0.1"],
                [host: "127.0.0.1", port: 443]],
        ["azure_bare_alias_create_4", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.azure.support": "true",
                "azure.account_name": "fixtureaccount",
                "azure.account_key": "fixture-key",
                "ENDPOINT": "127.0.0.1"],
                [host: "127.0.0.1", port: 443]],
        ["azure_bare_alias_create_5", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.azure.support": "true",
                "azure.account_name": "fixtureaccount",
                "azure.account_key": "fixture-key",
                "AZURE_ENDPOINT": "127.0.0.1"],
                [host: "127.0.0.1", port: 443]],
        ["co_selected_storage_create_azure", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.gcs.support": "true",
                "gs.endpoint": "https://storage.example.com",
                "s3.endpoint": "http://127.0.0.1:9000",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "s3.region": "test-region",
                "azure.account_name": "fixtureaccount",
                "azure.account_key": "fixture-key",
                "fs.azure.support": "true"],
                [host: "127.0.0.1", port: 9000]],
        ["co_selected_storage_create_cos", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.gcs.support": "true",
                "gs.endpoint": "https://storage.example.com",
                "s3.endpoint": "http://127.0.0.1:9000",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "s3.region": "test-region",
                "azure.account_name": "fixtureaccount",
                "azure.account_key": "fixture-key",
                "fs.cos.support": "true"],
                [host: "127.0.0.1", port: 9000]],
        ["co_selected_storage_create_obs", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.gcs.support": "true",
                "gs.endpoint": "https://storage.example.com",
                "s3.endpoint": "http://127.0.0.1:9000",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "s3.region": "test-region",
                "azure.account_name": "fixtureaccount",
                "azure.account_key": "fixture-key",
                "fs.obs.support": "true"],
                [host: "127.0.0.1", port: 9000]],
        ["co_selected_storage_create_minio", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.gcs.support": "true",
                "gs.endpoint": "https://storage.example.com",
                "s3.endpoint": "http://127.0.0.1:9000",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "s3.region": "test-region",
                "azure.account_name": "fixtureaccount",
                "azure.account_key": "fixture-key",
                "fs.minio.support": "true"],
                [host: "127.0.0.1", port: 9000]],
        ["co_selected_storage_create_ozone", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.gcs.support": "true",
                "gs.endpoint": "https://storage.example.com",
                "s3.endpoint": "http://127.0.0.1:9000",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "s3.region": "test-region",
                "azure.account_name": "fixtureaccount",
                "azure.account_key": "fixture-key",
                "fs.ozone.support": "true"],
                [host: "127.0.0.1", port: 9000]],
        ["raw_hadoop_oss_negative_0", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "oss.region": "test-region",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "fs.oss.endpoint": "http://127.0.0.1:9000"],
                [host: "127.0.0.1", port: 9000]],
        ["raw_hadoop_oss_negative_1", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "oss.region": "test-region",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "fs.oss.endpoint": "https://127.0.0.1:9443"],
                [host: "127.0.0.1", port: 9443]],
        ["cobound_s3_alias_0", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "fs.s3.support": "true",
                "oss.region": "test-region",
                "s3.region": "us-west-2",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "s3.endpoint": "storage.example.com",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret"],
                [host: "storage.example.com", port: 443]],
        ["cobound_s3_alias_1", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "fs.s3.support": "true",
                "oss.region": "test-region",
                "s3.region": "us-west-2",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "AWS_ENDPOINT": "storage.example.com",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret"],
                [host: "storage.example.com", port: 443]],
        ["cobound_s3_alias_2", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "fs.s3.support": "true",
                "oss.region": "test-region",
                "s3.region": "us-west-2",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "endpoint": "storage.example.com",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret"],
                [host: "storage.example.com", port: 443]],
        ["cobound_s3_alias_3", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "fs.s3.support": "true",
                "oss.region": "test-region",
                "s3.region": "us-west-2",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "ENDPOINT": "storage.example.com",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret"],
                [host: "storage.example.com", port: 443]],
        ["cobound_s3_oss_peer", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "fs.s3.support": "true",
                "oss.region": "test-region",
                "s3.region": "us-west-2",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "s3.endpoint": "https://storage.example.com",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret"],
                [host: "oss-test-region-internal.aliyuncs.com", port: 80]],
        ["cobound_gcs_alias_0", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "fs.gcs.support": "true",
                "oss.region": "test-region",
                "s3.region": "us-west-2",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "s3.endpoint": "storage.example.com",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret"],
                [host: "storage.example.com", port: 443]],
        ["cobound_gcs_alias_1", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "fs.gcs.support": "true",
                "oss.region": "test-region",
                "s3.region": "us-west-2",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "AWS_ENDPOINT": "storage.example.com",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret"],
                [host: "storage.example.com", port: 443]],
        ["cobound_gcs_alias_2", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "fs.gcs.support": "true",
                "oss.region": "test-region",
                "s3.region": "us-west-2",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "endpoint": "storage.example.com",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret"],
                [host: "storage.example.com", port: 443]],
        ["cobound_gcs_alias_3", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "fs.gcs.support": "true",
                "oss.region": "test-region",
                "s3.region": "us-west-2",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "ENDPOINT": "storage.example.com",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret"],
                [host: "storage.example.com", port: 443]],
        ["cobound_gcs_oss_peer", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "fs.gcs.support": "true",
                "oss.region": "test-region",
                "s3.region": "us-west-2",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "s3.endpoint": "https://storage.example.com",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret"],
                [host: "oss-test-region-internal.aliyuncs.com", port: 80]],
        ["fluss_translated_bare_nested", [
                "type": "fluss",
                "fluss.bootstrap.servers": "catalog.example.com:9123",
                "fluss.lake.paimon.warehouse": "file:///fixtures/lake",
                "fluss.lake.paimon.fs.s3.support": "true",
                "fluss.lake.paimon.fs.s3a.endpoint": "storage.example.com",
                "fluss.lake.paimon.fs.s3a.endpoint.region": "us-west-2",
                "fluss.lake.paimon.fs.s3a.access.key": "fixture-access",
                "fluss.lake.paimon.fs.s3a.secret.key": "fixture-secret"],
                [host: "storage.example.com", port: 443]],
        ["fluss_translated_bare_direct", [
                "type": "fluss",
                "fluss.bootstrap.servers": "catalog.example.com:9123",
                "fluss.lake.paimon.warehouse": "file:///fixtures/lake",
                "fs.s3.support": "true",
                "fluss.lake.paimon.fs.s3a.endpoint": "storage.example.com",
                "fluss.lake.paimon.fs.s3a.endpoint.region": "us-west-2",
                "fluss.lake.paimon.fs.s3a.access.key": "fixture-access",
                "fluss.lake.paimon.fs.s3a.secret.key": "fixture-secret"],
                [host: "storage.example.com", port: 443]],
        ["iceberg_storage_glue_alias_hadoop_0", [
                "type": "iceberg",
                "iceberg.catalog.type": "hadoop",
                "warehouse": "file:///fixtures/lake",
                "hive.metastore.uris": "thrift://catalog.example.com:9083",
                "fs.s3.support": "true",
                "s3.region": "us-west-2",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "glue.endpoint": "storage.example.com"],
                [host: "storage.example.com", port: 443]],
        ["iceberg_storage_glue_alias_hadoop_1", [
                "type": "iceberg",
                "iceberg.catalog.type": "hadoop",
                "warehouse": "file:///fixtures/lake",
                "hive.metastore.uris": "thrift://catalog.example.com:9083",
                "fs.s3.support": "true",
                "s3.region": "us-west-2",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "aws.endpoint": "storage.example.com"],
                [host: "storage.example.com", port: 443]],
        ["iceberg_storage_glue_alias_hadoop_2", [
                "type": "iceberg",
                "iceberg.catalog.type": "hadoop",
                "warehouse": "file:///fixtures/lake",
                "hive.metastore.uris": "thrift://catalog.example.com:9083",
                "fs.s3.support": "true",
                "s3.region": "us-west-2",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "aws.glue.endpoint": "storage.example.com"],
                [host: "storage.example.com", port: 443]],
        ["iceberg_storage_glue_alias_hms_0", [
                "type": "iceberg",
                "iceberg.catalog.type": "hms",
                "warehouse": "file:///fixtures/lake",
                "hive.metastore.uris": "thrift://catalog.example.com:9083",
                "fs.s3.support": "true",
                "s3.region": "us-west-2",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "glue.endpoint": "storage.example.com"],
                [host: "storage.example.com", port: 443]],
        ["iceberg_storage_glue_alias_hms_1", [
                "type": "iceberg",
                "iceberg.catalog.type": "hms",
                "warehouse": "file:///fixtures/lake",
                "hive.metastore.uris": "thrift://catalog.example.com:9083",
                "fs.s3.support": "true",
                "s3.region": "us-west-2",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "aws.endpoint": "storage.example.com"],
                [host: "storage.example.com", port: 443]],
        ["iceberg_storage_glue_alias_hms_2", [
                "type": "iceberg",
                "iceberg.catalog.type": "hms",
                "warehouse": "file:///fixtures/lake",
                "hive.metastore.uris": "thrift://catalog.example.com:9083",
                "fs.s3.support": "true",
                "s3.region": "us-west-2",
                "s3.access_key": "fixture-access",
                "s3.secret_key": "fixture-secret",
                "aws.glue.endpoint": "storage.example.com"],
                [host: "storage.example.com", port: 443]],
        ["paimon_bound_driver_url", [
                "type": "paimon",
                "paimon.catalog.type": "jdbc",
                "warehouse": "file:///fixtures/lake",
                "paimon.jdbc.uri": "jdbc:mysql://database.example.com:3306/metadata",
                "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                "paimon.jdbc.driver_url": "  ",
                "jdbc.driver_url": "http://127.0.0.1:9000/driver.jar"],
                [host: "127.0.0.1", port: 9000]],
        ["paimon_bound_driver_class_0", [
                "type": "paimon",
                "paimon.catalog.type": "jdbc",
                "warehouse": "file:///fixtures/lake",
                "paimon.jdbc.uri": "jdbc:mysql://database.example.com:3306/metadata",
                "paimon.jdbc.driver_url": "fixture.jar",
                "paimon.jdbc.driver_class": "  ",
                "jdbc.driver_class": "org.mariadb.jdbc.Driver",
                "jdbc.serverSslCert": "http://127.0.0.1:9000/certificate"],
                [host: "127.0.0.1", port: 9000]],
        ["paimon_bound_driver_class_1", [
                "type": "paimon",
                "paimon.catalog.type": "jdbc",
                "warehouse": "file:///fixtures/lake",
                "paimon.jdbc.uri": "jdbc:mysql://database.example.com:3306/metadata",
                "paimon.jdbc.driver_url": "fixture.jar",
                "paimon.jdbc.driver_class": "  ",
                "jdbc.driver_class": "org.mariadb.jdbc.Driver",
                "paimon.jdbc.serverSslCert": "http://127.0.0.1:9000/certificate"],
                [host: "127.0.0.1", port: 9000]],
        ["native_oss_public_fallback", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.oss.support": "true",
                "oss.endpoint": "https://storage.example.com",
                "oss.region": "test-region",
                "oss.access_key": "fixture-access",
                "oss.secret_key": "fixture-secret",
                "dlf.access.public": "  ",
                "dlf.catalog.accessPublic": "true"],
                [host: "oss-test-region.aliyuncs.com", port: 80]],
        ["bare_gcs_alias_0", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.gcs.support": "true",
                "s3.endpoint": "storage.googleapis.com",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret"],
                [host: "storage.googleapis.com", port: 443]],
        ["bare_gcs_alias_1", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.gcs.support": "true",
                "AWS_ENDPOINT": "storage.googleapis.com",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret"],
                [host: "storage.googleapis.com", port: 443]],
        ["bare_gcs_alias_2", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.gcs.support": "true",
                "endpoint": "storage.googleapis.com",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret"],
                [host: "storage.googleapis.com", port: 443]],
        ["bare_gcs_alias_3", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.gcs.support": "true",
                "ENDPOINT": "storage.googleapis.com",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret"],
                [host: "storage.googleapis.com", port: 443]],
        ["bare_s3_alias_0", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.s3.support": "true",
                "s3.endpoint": "storage.example.com"],
                [host: "storage.example.com", port: 443]],
        ["bare_s3_alias_1", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.s3.support": "true",
                "AWS_ENDPOINT": "storage.example.com"],
                [host: "storage.example.com", port: 443]],
        ["bare_s3_alias_2", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.s3.support": "true",
                "endpoint": "storage.example.com"],
                [host: "storage.example.com", port: 443]],
        ["bare_s3_alias_3", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.s3.support": "true",
                "ENDPOINT": "storage.example.com"],
                [host: "storage.example.com", port: 443]],
        ["bare_s3_alias_4", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.s3.support": "true",
                "aws.endpoint": "storage.example.com"],
                [host: "storage.example.com", port: 443]],
        ["bare_s3_alias_5", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.s3.support": "true",
                "glue.endpoint": "storage.example.com"],
                [host: "storage.example.com", port: 443]],
        ["bare_s3_alias_6", [
                "type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.s3.support": "true",
                "aws.glue.endpoint": "storage.example.com"],
                [host: "storage.example.com", port: 443]],
        ["legacy_dlf_dlf_only_native", ["type": "iceberg",
                "iceberg.catalog.type": "dlf",
                "dlf.proxy.mode": "DLF_ONLY",
                "dlf.catalog.region": "test-region",
                "dlf.catalog.accessPublic": "true",
                "dlf.catalog.accessKeyId": "fixture-access",
                "dlf.catalog.accessKeySecret": "fixture-secret",
                "oss.region": "test-region",
                "uri": "https://fixtures.oss-test-region.aliyuncs.com/warehouse",
                "hive.metastore.uris": "thrift://catalog.example.com:9083",
                "warehouse": "file:///fixtures/lake"],
                [host: "oss-test-region.aliyuncs.com", port: 80]],
        ["legacy_dlf_dlf_only_fileio", ["type": "iceberg",
                "iceberg.catalog.type": "dlf",
                "dlf.proxy.mode": "DLF_ONLY",
                "dlf.catalog.region": "test-region",
                "dlf.catalog.accessPublic": "true",
                "dlf.catalog.accessKeyId": "fixture-access",
                "dlf.catalog.accessKeySecret": "fixture-secret",
                "oss.region": "test-region",
                "uri": "https://fixtures.oss-test-region.aliyuncs.com/warehouse",
                "hive.metastore.uris": "thrift://catalog.example.com:9083",
                "warehouse": "file:///fixtures/lake"],
                [host: "s3.oss-test-region.aliyuncs.com", port: 80]],
        ["legacy_dlf_dlf_metastore_failure_native", ["type": "iceberg",
                "iceberg.catalog.type": "dlf",
                "dlf.proxy.mode": "DLF_METASTORE_FAILURE",
                "dlf.catalog.region": "test-region",
                "dlf.catalog.accessPublic": "true",
                "dlf.catalog.accessKeyId": "fixture-access",
                "dlf.catalog.accessKeySecret": "fixture-secret",
                "oss.region": "test-region",
                "uri": "https://fixtures.oss-test-region.aliyuncs.com/warehouse",
                "hive.metastore.uris": "thrift://catalog.example.com:9083",
                "warehouse": "file:///fixtures/lake"],
                [host: "oss-test-region.aliyuncs.com", port: 80]],
        ["legacy_dlf_dlf_metastore_failure_fileio", ["type": "iceberg",
                "iceberg.catalog.type": "dlf",
                "dlf.proxy.mode": "DLF_METASTORE_FAILURE",
                "dlf.catalog.region": "test-region",
                "dlf.catalog.accessPublic": "true",
                "dlf.catalog.accessKeyId": "fixture-access",
                "dlf.catalog.accessKeySecret": "fixture-secret",
                "oss.region": "test-region",
                "uri": "https://fixtures.oss-test-region.aliyuncs.com/warehouse",
                "hive.metastore.uris": "thrift://catalog.example.com:9083",
                "warehouse": "file:///fixtures/lake"],
                [host: "s3.oss-test-region.aliyuncs.com", port: 80]],
        ["bare_native_gcs", ["type": "paimon",
                "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake",
                "fs.gcs.support": "true",
                "gs.endpoint": "storage.googleapis.com",
                "gs.access_key": "fixture-access",
                "gs.secret_key": "fixture-secret"],
                [host: "storage.googleapis.com", port: 443]],
        ["hms_uri_list_hms", ["type": "hms",
                "warehouse": "file:///fixtures/lake",
                "hive.metastore.uris": "thrift://catalog.example.com:9083,thrift://127.0.0.1:9083"],
                [host: "127.0.0.1", port: 9083]],
        ["hms_uri_list_iceberg", ["type": "iceberg",
                "warehouse": "file:///fixtures/lake",
                "iceberg.catalog.type": "hms",
                "hive.metastore.uris": "thrift://catalog.example.com:9083,thrift://127.0.0.1:9083"],
                [host: "127.0.0.1", port: 9083]],
        ["hms_uri_list_paimon", ["type": "paimon",
                "warehouse": "file:///fixtures/lake",
                "paimon.catalog.type": "hms",
                "hive.metastore.uris": "thrift://catalog.example.com:9083,thrift://127.0.0.1:9083"],
                [host: "127.0.0.1", port: 9083]],
        ["hms_uri_list_fluss", ["type": "fluss",
                "warehouse": "file:///fixtures/lake",
                "fluss.bootstrap.servers": "catalog.example.com:9123",
                "fluss.lake.paimon.metastore": "hive",
                "fluss.lake.paimon.hive.metastore.uris": "thrift://catalog.example.com:9083,thrift://127.0.0.1:9083"],
                [host: "127.0.0.1", port: 9083]],
        ["hms_uri_list_trino_connector", ["type": "trino-connector",
                "warehouse": "file:///fixtures/lake",
                "trino.connector.name": "hive",
                "trino.hive.metastore.uri": "thrift://catalog.example.com:9083,thrift://127.0.0.1:9083"],
                [host: "127.0.0.1", port: 9083]],
        ["jdbc_trim_empty_iceberg", ["type": "iceberg",
                "iceberg.catalog.type": "jdbc",
                "uri": "  ",
                "iceberg.jdbc.uri": "jdbc:mysql://127.0.0.1:3306/metadata",
                "warehouse": "file:///fixtures/lake"],
                [host: "127.0.0.1", port: 3306]],
        ["jdbc_trim_empty_paimon", ["type": "paimon",
                "paimon.catalog.type": "jdbc",
                "uri": "  ",
                "paimon.jdbc.uri": "jdbc:mysql://127.0.0.1:3306/metadata",
                "warehouse": "file:///fixtures/lake"],
                [host: "127.0.0.1", port: 3306]],
        ["dlf_derived_iceberg_public", ["type": "iceberg",
                "iceberg.catalog.type": "dlf",
                "warehouse": "file:///fixtures/lake",
                "dlf.region": "test-region",
                "dlf.access.public": "true",
                "dlf.access_key": "fixture-access",
                "dlf.secret_key": "fixture-secret",
                "oss.endpoint": "https://storage.example.com"],
                [host: "dlf.test-region.aliyuncs.com", port: 443]],
        ["dlf_derived_iceberg_vpc", ["type": "iceberg",
                "iceberg.catalog.type": "dlf",
                "warehouse": "file:///fixtures/lake",
                "dlf.region": "test-region",
                "dlf.access.public": "false",
                "dlf.access_key": "fixture-access",
                "dlf.secret_key": "fixture-secret",
                "oss.endpoint": "https://storage.example.com"],
                [host: "dlf-vpc.test-region.aliyuncs.com", port: 443]],
        ["dlf_derived_paimon_public", ["type": "paimon",
                "paimon.catalog.type": "dlf",
                "warehouse": "file:///fixtures/lake",
                "dlf.region": "test-region",
                "dlf.access.public": "true",
                "dlf.access_key": "fixture-access",
                "dlf.secret_key": "fixture-secret",
                "oss.endpoint": "https://storage.example.com"],
                [host: "dlf.test-region.aliyuncs.com", port: 443]],
        ["dlf_derived_paimon_vpc", ["type": "paimon",
                "paimon.catalog.type": "dlf",
                "warehouse": "file:///fixtures/lake",
                "dlf.region": "test-region",
                "dlf.access.public": "false",
                "dlf.access_key": "fixture-access",
                "dlf.secret_key": "fixture-secret",
                "oss.endpoint": "https://storage.example.com"],
                [host: "dlf-vpc.test-region.aliyuncs.com", port: 443]],
        ["dlf_derived_hms_public", ["type": "hms",
                "hive.metastore.type": "dlf",
                "warehouse": "file:///fixtures/lake",
                "dlf.region": "test-region",
                "dlf.access.public": "true",
                "dlf.access_key": "fixture-access",
                "dlf.secret_key": "fixture-secret",
                "oss.endpoint": "https://storage.example.com"],
                [host: "dlf.test-region.aliyuncs.com", port: 443]],
        ["dlf_derived_hms_vpc", ["type": "hms",
                "hive.metastore.type": "dlf",
                "warehouse": "file:///fixtures/lake",
                "dlf.region": "test-region",
                "dlf.access.public": "false",
                "dlf.access_key": "fixture-access",
                "dlf.secret_key": "fixture-secret",
                "oss.endpoint": "https://storage.example.com"],
                [host: "dlf-vpc.test-region.aliyuncs.com", port: 443]],
        ["single_use_hms", ["type": "hms", "hive.metastore.uris": "thrift://127.0.0.1:9083"],
                [host: "127.0.0.1", port: 9083, execute: 1]],
        ["postgresql_supplied_iceberg", ["type": "iceberg", "iceberg.catalog.type": "jdbc",
                "warehouse": "file:///fixtures/lake", "uri": "jdbc:postgresql:fixture",
                "jdbc.PGHOST": "database.example.com", "jdbc.PGPORT": "5544"],
                [host: "database.example.com", port: 5544]],
        ["postgresql_supplied_paimon", ["type": "paimon", "paimon.catalog.type": "jdbc",
                "warehouse": "file:///fixtures/lake", "uri": "jdbc:postgresql:fixture",
                "paimon.jdbc.PGHOST": "database.example.com", "paimon.jdbc.PGPORT": "5544"],
                [host: "database.example.com", port: 5544]],
        ["iceberg_s3_oss_peer", ["type": "iceberg", "iceberg.catalog.type": "dlf",
                "warehouse": "file:///fixtures/lake", "fs.oss.support": "true", "oss.region": "test-region",
                "oss.endpoint": "oss-test-region.aliyuncs.com", "dlf.catalog.accessPublic": "true",
                "oss.access_key": "fixture-access", "oss.secret_key": "fixture-secret"],
                [host: "s3.oss-test-region.aliyuncs.com", port: 80]],
        ["native_oss_bare_peer", ["type": "paimon", "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake", "fs.oss.support": "true", "oss.region": "test-region",
                "oss.endpoint": "oss-test-region.aliyuncs.com", "dlf.catalog.accessPublic": "true",
                "oss.access_key": "fixture-access", "oss.secret_key": "fixture-secret"],
                [host: "oss-test-region.aliyuncs.com", port: 80]],
        ["native_oss_prefixed_path_style", ["type": "paimon", "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake", "fs.oss.support": "true", "oss.region": "test-region",
                "uri": "https://bucket.oss-old-region.aliyuncs.com/key", "oss.use_path_style": "true",
                "use_path_style": "false", "oss.access_key": "fixture-access", "oss.secret_key": "fixture-secret"],
                [host: "oss-test-region-internal.aliyuncs.com", port: 80]],
        ["hdfs_legacy_default_inheritance", ["type": "paimon", "paimon.catalog.type": "hms",
                "warehouse": "hdfs:///warehouse", "uri": "hdfs://storage.example.com/root",
                "hive.metastore.uris": "thrift://catalog.example.com:9083"],
                [host: "storage.example.com", port: 8020]],
        ["native_oss_custom_0", ["type": "paimon", "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake", "fs.oss.support": "true", "oss.region": "test-region",
                "oss.access_key": "fixture-access", "oss.secret_key": "fixture-secret",
                "dlf.endpoint": "https://catalog.example.com:9443"],
                [host: "oss-test-region-internal.aliyuncs.com", port: 80]],
        ["native_oss_custom_1", ["type": "paimon", "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake", "fs.oss.support": "true", "oss.region": "test-region",
                "oss.access_key": "fixture-access", "oss.secret_key": "fixture-secret",
                "dlf.catalog.endpoint": "https://catalog.example.com:9443"],
                [host: "oss-test-region-internal.aliyuncs.com", port: 80]],
        ["native_oss_custom_2", ["type": "paimon", "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake", "fs.oss.support": "true", "oss.region": "test-region",
                "oss.access_key": "fixture-access", "oss.secret_key": "fixture-secret",
                "oss.endpoint": "https://catalog.example.com:9443", "dlf.endpoint": "https://dlf-vpc.old-region.aliyuncs.com"],
                [host: "oss-test-region-internal.aliyuncs.com", port: 80]],
        ["s3_legacy_resource_0", ["type": "paimon", "paimon.catalog.type": "hms",
                "hive.metastore.uris": "thrift://catalog.example.com:9083", "warehouse": "file:///fixtures/lake",
                "fs.s3.support": "true", "s3.access_key": "fixture-access", "s3.secret_key": "fixture-secret",
                "uri": "s3://s3.us-west-2.amazonaws.com/bucket/key", "use_path_style": "true",
                "force_parsing_by_standard_uri": "true"],
                [host: "s3.us-west-2.amazonaws.com", port: 443]],
        ["s3_legacy_resource_1", ["type": "paimon", "paimon.catalog.type": "hms",
                "hive.metastore.uris": "thrift://catalog.example.com:9083", "warehouse": "file:///fixtures/lake",
                "fs.s3.support": "true", "s3.access_key": "fixture-access", "s3.secret_key": "fixture-secret",
                "uri": "https://bucket.s3.us-west-2.amazonaws.com/key", "use_path_style": "false",
                "force_parsing_by_standard_uri": "false"],
                [host: "s3.us-west-2.amazonaws.com", port: 443]],
        ["s3_legacy_resource_2", ["type": "paimon", "paimon.catalog.type": "hms",
                "hive.metastore.uris": "thrift://catalog.example.com:9083", "warehouse": "file:///fixtures/lake",
                "fs.s3.support": "true", "s3.access_key": "fixture-access", "s3.secret_key": "fixture-secret",
                "URI": "https://s3.us-west-2.amazonaws.com/bucket/key", "use_path_style": "true",
                "force_parsing_by_standard_uri": "false"],
                [host: "s3.us-west-2.amazonaws.com", port: 443]],
        ["hdfs_legacy_resource_0", ["type": "paimon", "paimon.catalog.type": "hms",
                "hive.metastore.uris": "thrift://catalog.example.com:9083", "warehouse": "file:///fixtures/lake",
                "uri": "hdfs://storage.example.com/warehouse"], [host: "storage.example.com", port: 8020]],
        ["hdfs_legacy_resource_1", ["type": "paimon", "paimon.catalog.type": "hms",
                "hive.metastore.uris": "thrift://catalog.example.com:9083", "warehouse": "file:///fixtures/lake",
                "URI": "hdfs://storage.example.com/warehouse"], [host: "storage.example.com", port: 8020]],
        ["dlf_native_storage_0", ["type": "paimon", "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake", "fs.oss.support": "true",
                "oss.access_key": "fixture-access", "oss.secret_key": "fixture-secret",
                "dlf.endpoint": "https://dlf-vpc.test-region.aliyuncs.com"],
                [host: "oss-test-region-internal.aliyuncs.com", port: 80]],
        ["dlf_native_storage_1", ["type": "paimon", "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake", "fs.oss.support": "true",
                "oss.access_key": "fixture-access", "oss.secret_key": "fixture-secret",
                "dlf.catalog.endpoint": "https://dlf-vpc.test-region.aliyuncs.com"],
                [host: "oss-test-region-internal.aliyuncs.com", port: 80]],
        ["dlf_unmodeled_jindo_storage", ["type": "paimon", "paimon.catalog.type": "filesystem",
                "warehouse": "file:///fixtures/lake", "fs.oss-hdfs.support": "true",
                "dlf.endpoint": "https://dlf-vpc.test-region.aliyuncs.com"]],
        ["paimon_dlf_bare_alias_0", ["type": "paimon", "paimon.catalog.type": "dlf",
                "warehouse": "oss://bucket/warehouse", "dlf.region": "test-region",
                "dlf.access_key": "fixture-access", "dlf.secret_key": "fixture-secret",
                "dlf.endpoint": "catalog.example.com"], [host: "catalog.example.com", port: 443]],
        ["paimon_dlf_bare_alias_1", ["type": "paimon", "paimon.catalog.type": "dlf",
                "warehouse": "oss://bucket/warehouse", "dlf.region": "test-region",
                "dlf.access_key": "fixture-access", "dlf.secret_key": "fixture-secret",
                "dlf.catalog.endpoint": "catalog.example.com"], [host: "catalog.example.com", port: 443]],
        ["hms_dlf_endpoint_authority", ["type": "hms", "hive.metastore.type": "dlf",
                                  "dlf.catalog.region": "test-region",
                                  "dlf.catalog.accessKeyId": "fixture-access",
                                  "dlf.catalog.accessKeySecret": "fixture-secret",
                                  "dlf.endpoint": "user:fixture@127.0.0.1/path?ignored#ignored"],
                                  [host: "127.0.0.1", port: 443]],
        ["hms_dlf_catalog_endpoint_authority", ["type": "hms", "hive.metastore.type": "dlf",
                                  "dlf.catalog.region": "test-region",
                                  "dlf.catalog.accessKeyId": "fixture-access",
                                  "dlf.catalog.accessKeySecret": "fixture-secret",
                                  "dlf.catalog.endpoint": "user:fixture@127.0.0.1/path?ignored#ignored"],
                                  [host: "127.0.0.1", port: 443]],
        ["iceberg_dlf_endpoint_authority", ["type": "iceberg", "iceberg.catalog.type": "dlf",
                                  "dlf.catalog.region": "test-region",
                                  "dlf.catalog.accessKeyId": "fixture-access",
                                  "dlf.catalog.accessKeySecret": "fixture-secret",
                                  "dlf.endpoint": "user:fixture@127.0.0.1/path?ignored#ignored"],
                                  [host: "127.0.0.1", port: 443]],
        ["iceberg_dlf_catalog_endpoint_authority", ["type": "iceberg", "iceberg.catalog.type": "dlf",
                                  "dlf.catalog.region": "test-region",
                                  "dlf.catalog.accessKeyId": "fixture-access",
                                  "dlf.catalog.accessKeySecret": "fixture-secret",
                                  "dlf.catalog.endpoint": "user:fixture@127.0.0.1/path?ignored#ignored"],
                                  [host: "127.0.0.1", port: 443]],
        ["glue_uri_virtual", ["type": "paimon", "paimon.catalog.type": "filesystem",
                              "warehouse": "file:///fixtures/lake", "fs.s3.support": "true",
                              "s3.access_key": "fixture-access", "s3.secret_key": "fixture-secret",
                              "uri": "https://bucket.glue.us-east-1.amazonaws.com/key"],
                              [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["glue_uri_path", ["type": "paimon", "paimon.catalog.type": "filesystem",
                           "warehouse": "file:///fixtures/lake", "fs.s3.support": "true",
                           "s3.access_key": "fixture-access", "s3.secret_key": "fixture-secret",
                           "uri": "https://glue.us-east-1.amazonaws.com/bucket/key", "use_path_style": "true"],
                           [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["mongo_authority_fragment", ["type": "mongodb",
                                     "mongodb.uri": "mongodb://catalog.example.com#@127.0.0.1/db"]],
        ["glue_inferred_0", ["type": "paimon", "paimon.catalog.type": "filesystem",
                            "warehouse": "file:///fixtures/lake", "fs.s3.support": "true",
                            "s3.access_key": "fixture-access", "s3.secret_key": "fixture-secret",
                            "glue.endpoint": "https://glue.us-east-1.amazonaws.com"],
                            [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["glue_inferred_1", ["type": "paimon", "paimon.catalog.type": "filesystem",
                            "warehouse": "file:///fixtures/lake", "fs.s3.support": "true",
                            "s3.access_key": "fixture-access", "s3.secret_key": "fixture-secret",
                            "glue.endpoint": "https://glue-fips.us-east-1.amazonaws.com"],
                            [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["glue_inferred_2", ["type": "paimon", "paimon.catalog.type": "filesystem",
                            "warehouse": "file:///fixtures/lake", "fs.s3.support": "true",
                            "s3.access_key": "fixture-access", "s3.secret_key": "fixture-secret",
                            "glue.endpoint": "https://glue.us-east-1.amazonaws.com.cn"],
                            [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["glue_inferred_3", ["type": "paimon", "paimon.catalog.type": "filesystem",
                            "warehouse": "file:///fixtures/lake", "fs.s3.support": "true",
                            "s3.access_key": "fixture-access", "s3.secret_key": "fixture-secret",
                            "glue.endpoint": "https://glue.us-east-1.api.aws"],
                            [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["fluss_hadoop_region", ["type": "fluss", "fluss.bootstrap.servers": "catalog.example.com:9123",
                                  "fluss.lake.paimon.fs.s3.support": "true",
                                  "fluss.lake.paimon.fs.s3a.endpoint.region": "us-east-1"],
                                  [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["mongo_srv", ["type": "mongodb", "mongodb.uri": "mongodb+srv://seed.example.com/db"]],
        ["mongo_proxy", ["type": "mongodb",
                         "mongodb.uri": "mongodb://catalog.example.com/db?proxyHost=127.0.0.1&proxyPort=1544"]],
        ["mongo_proxy_default", ["type": "mongodb",
                                 "mongodb.uri": "mongodb://catalog.example.com/db?PROXYHOST=127.0.0.1"]],
        ["mongo_proxy_encoded", ["type": "mongodb",
                                 "mongodb.uri": "mongodb://catalog.example.com/db?proxyHost=%31%32%37.0.0.1;proxyPort=1544"]],
        ["trino_metastore_socks", ["type": "trino-connector", "trino.connector.name": "hive",
                                   "trino.hive.metastore.uri": "thrift://catalog.example.com:9083",
                                   "trino.hive.metastore.thrift.client.socks-proxy": "127.0.0.1:1544"]],
        ["mysql_supplied_port_0", ["type": "iceberg",
                           "iceberg.catalog.type": "jdbc",
                           "warehouse": "file:///fixtures/lake",
                           "iceberg.jdbc.uri": "jdbc:mysql://catalog.example.com/db?port=2544",
                           "jdbc.port": "1544"],
                           [host: "catalog.example.com", port: 1544]],
        ["mysql_supplied_port_1", ["type": "iceberg",
                           "iceberg.catalog.type": "jdbc",
                           "warehouse": "file:///fixtures/lake",
                           "iceberg.jdbc.uri": "jdbc:mysql://catalog.example.com/db?port=2544",
                           "jdbc.PORT": "1544"],
                           [host: "catalog.example.com", port: 1544]],
        ["mysql_supplied_port_2", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "warehouse": "file:///fixtures/lake",
                           "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db?port=2544",
                           "jdbc.port": "1544"],
                           [host: "catalog.example.com", port: 1544]],
        ["mysql_supplied_port_3", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "warehouse": "file:///fixtures/lake",
                           "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db?port=2544",
                           "paimon.jdbc.port": "1544"],
                           [host: "catalog.example.com", port: 1544]],
        ["mysql_supplied_port_4", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "warehouse": "file:///fixtures/lake",
                           "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db?port=2544",
                           "PAIMON.jdbc.PORT": "1544"],
                           [host: "catalog.example.com", port: 1544]],
        ["s3_region_0", ["type": "paimon",
                           "paimon.catalog.type": "filesystem",
                           "warehouse": "file:///fixtures/lake",
                           "fs.s3.support": "true",
                           "s3.access_key": "fixture-access",
                           "s3.secret_key": "fixture-secret",
                           "use_path_style": "true",
                           "s3.region": "us-east-1"],
                           [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["s3_region_1", ["type": "paimon",
                           "paimon.catalog.type": "filesystem",
                           "warehouse": "file:///fixtures/lake",
                           "fs.s3.support": "true",
                           "s3.access_key": "fixture-access",
                           "s3.secret_key": "fixture-secret",
                           "use_path_style": "true",
                           "AWS_REGION": "us-east-1"],
                           [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["s3_region_2", ["type": "paimon",
                           "paimon.catalog.type": "filesystem",
                           "warehouse": "file:///fixtures/lake",
                           "fs.s3.support": "true",
                           "s3.access_key": "fixture-access",
                           "s3.secret_key": "fixture-secret",
                           "use_path_style": "true",
                           "region": "us-east-1"],
                           [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["s3_region_3", ["type": "paimon",
                           "paimon.catalog.type": "filesystem",
                           "warehouse": "file:///fixtures/lake",
                           "fs.s3.support": "true",
                           "s3.access_key": "fixture-access",
                           "s3.secret_key": "fixture-secret",
                           "use_path_style": "true",
                           "REGION": "us-east-1"],
                           [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["s3_region_4", ["type": "paimon",
                           "paimon.catalog.type": "filesystem",
                           "warehouse": "file:///fixtures/lake",
                           "fs.s3.support": "true",
                           "s3.access_key": "fixture-access",
                           "s3.secret_key": "fixture-secret",
                           "use_path_style": "true",
                           "aws.region": "us-east-1"],
                           [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["s3_region_5", ["type": "paimon",
                           "paimon.catalog.type": "filesystem",
                           "warehouse": "file:///fixtures/lake",
                           "fs.s3.support": "true",
                           "s3.access_key": "fixture-access",
                           "s3.secret_key": "fixture-secret",
                           "use_path_style": "true",
                           "glue.region": "us-east-1"],
                           [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["s3_region_6", ["type": "paimon",
                           "paimon.catalog.type": "filesystem",
                           "warehouse": "file:///fixtures/lake",
                           "fs.s3.support": "true",
                           "s3.access_key": "fixture-access",
                           "s3.secret_key": "fixture-secret",
                           "use_path_style": "true",
                           "aws.glue.region": "us-east-1"],
                           [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["s3_region_7", ["type": "paimon",
                           "paimon.catalog.type": "filesystem",
                           "warehouse": "file:///fixtures/lake",
                           "fs.s3.support": "true",
                           "s3.access_key": "fixture-access",
                           "s3.secret_key": "fixture-secret",
                           "use_path_style": "true",
                           "iceberg.rest.signing-region": "us-east-1"],
                           [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["s3_region_8", ["type": "paimon",
                           "paimon.catalog.type": "filesystem",
                           "warehouse": "file:///fixtures/lake",
                           "fs.s3.support": "true",
                           "s3.access_key": "fixture-access",
                           "s3.secret_key": "fixture-secret",
                           "use_path_style": "true",
                           "rest.signing-region": "us-east-1"],
                           [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["s3_region_9", ["type": "paimon",
                           "paimon.catalog.type": "filesystem",
                           "warehouse": "file:///fixtures/lake",
                           "fs.s3.support": "true",
                           "s3.access_key": "fixture-access",
                           "s3.secret_key": "fixture-secret",
                           "use_path_style": "true",
                           "client.region": "us-east-1"],
                           [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["fluss_s3_region", ["type": "fluss",
                           "fluss.bootstrap.servers": "catalog.example.com:9123",
                           "fluss.lake.paimon.fs.s3.support": "true",
                           "fluss.lake.paimon.s3.region": "us-east-1"],
                           [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["s3_glue_region", ["type": "paimon",
                           "paimon.catalog.type": "filesystem",
                           "warehouse": "file:///fixtures/lake",
                           "fs.s3.support": "true",
                           "s3.access_key": "fixture-access",
                           "s3.secret_key": "fixture-secret",
                           "s3.region": "us-east-1",
                           "glue.endpoint": "https://glue.us-east-1.amazonaws.com"],
                           [host: "s3.us-east-1.amazonaws.com", port: 443]],
        ["iceberg", ["type": "iceberg", "iceberg.catalog.type": "rest",
                     "iceberg.rest.uri": "http://127.0.0.1"]],
        ["iceberg_alias", ["type": "iceberg", "iceberg.catalog.type": "rest", "uri": "http://127.0.0.1"]],
        ["iceberg_oauth", ["type": "iceberg", "iceberg.catalog.type": "rest",
                           "iceberg.rest.uri": "https://catalog.example.com",
                           "iceberg.rest.security.type": "oauth2", "iceberg.rest.oauth2.credential": "test:test",
                           "iceberg.rest.oauth2.server-uri": "http://127.0.0.1/token"]],
        ["iceberg_oauth_padded", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                  "iceberg.rest.uri": "https://catalog.example.com",
                                  "iceberg.rest.security.type": "oauth2", "iceberg.rest.oauth2.credential": "test:test",
                                  "iceberg.rest.oauth2.server-uri": " http://127.0.0.1:9000/token "]],
        ["iceberg_google_service", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                    "iceberg.rest.uri": "https://catalog.example.com",
                                    "iceberg.rest.security.type": "google",
                                    "gcp.auth.credentials-json": googleCredentials("service_account", "http://127.0.0.1:9000/token")]],
        ["iceberg_google_user", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                 "iceberg.rest.uri": "https://catalog.example.com", "rest.auth.type": "google",
                                 "gcp.auth.credentials-json": googleCredentials("authorized_user", "http://127.0.0.1:9000/token")]],
        ["iceberg_google_provider_service", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                             "iceberg.rest.uri": "https://catalog.example.com",
                                             "client.refresh-credentials-endpoint": "https://catalog.example.com/credentials",
                                             "client.credentials-provider.rest.auth.type": "google",
                                             "client.credentials-provider.gcp.auth.credentials-json":
                                                     googleCredentials("service_account", "http://127.0.0.1:9000/token")]],
        ["iceberg_google_provider_user", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                          "iceberg.rest.uri": "https://catalog.example.com",
                                          "iceberg.rest.security.type": "google",
                                          "gcp.auth.credentials-json": googleCredentials("authorized_user", "https://token.example.com/token"),
                                          "client.credentials-provider.rest.auth.type": "google",
                                          "client.credentials-provider.gcp.auth.credentials-json":
                                                  googleCredentials("authorized_user", "http://127.0.0.1:9000/token")]],
        ["iceberg_google_external", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                     "iceberg.rest.uri": "https://catalog.example.com", "iceberg.rest.security.type": "google",
                                     "gcp.auth.credentials-json": googleCredentials("external_account", "https://token.example.com/token")]],
        ["iceberg_google_external_user", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                          "iceberg.rest.uri": "https://catalog.example.com", "iceberg.rest.security.type": "google",
                                          "gcp.auth.credentials-json": googleCredentials("external_account_authorized_user", "http://127.0.0.1:9000/token")]],
        ["iceberg_google_impersonated", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                         "iceberg.rest.uri": "https://catalog.example.com", "iceberg.rest.security.type": "google",
                                         "gcp.auth.credentials-json": googleCredentials("impersonated_service_account", "https://token.example.com/token")]],
        ["iceberg_google_gdch", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                 "iceberg.rest.uri": "https://catalog.example.com", "iceberg.rest.security.type": "google",
                                 "gcp.auth.credentials-json": googleCredentials("gdch_service_account", "http://127.0.0.1:9000/token")]],
        ["iceberg_raw_oauth", ["type": "iceberg", "iceberg.catalog.type": "rest",
                              "iceberg.rest.uri": "https://catalog.example.com",
                              "oauth2-server-uri": "http://127.0.0.1/token"]],
        ["iceberg_http_proxy", ["type": "iceberg", "iceberg.catalog.type": "rest",
                               "iceberg.rest.uri": "https://catalog.example.com",
                               "http-client.proxy-endpoint": "http://127.0.0.1:9000"]],
        ["iceberg_signer_uri", ["type": "iceberg", "iceberg.catalog.type": "rest",
                               "iceberg.rest.uri": "https://catalog.example.com", "s3.remote-signing-enabled": "true",
                               "signer.uri": "http://127.0.0.1:9000", "signer.endpoint": "/v1/sign"]],
        ["iceberg_signer_endpoint", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                    "iceberg.rest.uri": "https://catalog.example.com",
                                    "s3.remote-signing-enabled": "true", "signer.uri": "https://catalog.example.com",
                                    "signer.endpoint": "http://127.0.0.1:9000/sign"]],
        ["iceberg_signer_alias", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                 "iceberg.rest.uri": "https://catalog.example.com", "s3.remote-signing-enabled": "true",
                                 "rest.remote-signing.endpoint": "http://127.0.0.1:9000/sign"]],
        ["iceberg_rest_proxy", ["type": "iceberg", "iceberg.catalog.type": "rest",
                               "iceberg.rest.uri": "https://catalog.example.com",
                               "rest.client.proxy.hostname": "127.0.0.1", "rest.client.proxy.port": "9000"]],
        ["iceberg_refresh_absolute", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                     "iceberg.rest.uri": "https://catalog.example.com",
                                     "client.refresh-credentials-endpoint": "http://127.0.0.1:9000/credentials"]],
        ["iceberg_provider_oauth", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                   "iceberg.rest.uri": "https://catalog.example.com",
                                   "client.refresh-credentials-endpoint": "/v1/credentials",
                                   "client.credentials-provider.oauth2-server-uri": "http://127.0.0.1:9000/token"]],
        ["iceberg_provider_proxy", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                   "iceberg.rest.uri": "https://catalog.example.com",
                                   "client.credentials-provider.rest.client.proxy.hostname": "127.0.0.1",
                                   "client.credentials-provider.rest.client.proxy.port": "9000"]],
        ["iceberg_provider_proxy_host", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                        "iceberg.rest.uri": "https://catalog.example.com",
                                        "rest.client.proxy.port": "9000",
                                        "client.credentials-provider.rest.client.proxy.hostname": "127.0.0.1"]],
        ["iceberg_provider_proxy_port", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                        "iceberg.rest.uri": "https://catalog.example.com",
                                        "rest.client.proxy.hostname": "127.0.0.1",
                                        "client.credentials-provider.rest.client.proxy.port": "9000"]],
        ["iceberg_gcs_host", ["type": "iceberg", "iceberg.catalog.type": "rest",
                              "iceberg.rest.uri": "https://catalog.example.com",
                              "gcs.service.host": "http://127.0.0.1:9000"]],
        ["iceberg_gcs_refresh", ["type": "iceberg", "iceberg.catalog.type": "rest",
                                 "iceberg.rest.uri": "https://catalog.example.com",
                                 "gcs.oauth2.refresh-credentials-endpoint": "http://127.0.0.1:9000/credentials"]],
        ["iceberg_jdbc", ["type": "iceberg", "iceberg.catalog.type": "jdbc",
                         "iceberg.jdbc.uri": "jdbc:mysql://127.0.0.1:3306/test",
                         "iceberg.jdbc.driver_url": "test.jar", "iceberg.jdbc.driver_class": "com.mysql.cj.jdbc.Driver"]],
        ["paimon_jdbc", ["type": "paimon", "paimon.catalog.type": "jdbc", "warehouse": "test",
                        "paimon.jdbc.uri": "jdbc:mysql://127.0.0.1:3306/test",
                        "paimon.jdbc.driver_url": "test.jar", "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver"]],
        ["jdbc", ["type": "jdbc", "jdbc_url": "jdbc:mysql://127.0.0.1:3306/test",
                  "driver_url": "test.jar", "driver_class": "com.mysql.cj.jdbc.Driver", "user": "test"]],
        ["jdbc_oceanbase_proxy", ["type": "jdbc",
                                  "jdbc_url": "jdbc:oceanbase://catalog.example.com:2881/test"
                                          + "?socksProxyHost=127.0.0.1&socksProxyPort=1544",
                                  "driver_url": "test.jar", "driver_class": "com.oceanbase.jdbc.Driver", "user": "test"]],
        ["jdbc_oceanbase_quote", ["type": "jdbc",
                                  "jdbc_url": "jdbc:oceanbase://catalog.example.com:2881/test?\"ignored=x&socksProxyHost=127.0.0.1",
                                  "driver_url": "test.jar", "driver_class": "com.oceanbase.jdbc.Driver", "user": "test"]],
        ["jdbc_alias", ["type": "jdbc", "jdbc.jdbc_url": "jdbc:mysql://127.0.0.1:3306/test",
                        "driver_url": "test.jar", "driver_class": "com.mysql.cj.jdbc.Driver", "user": "test"]],
        ["jdbc_sqlserver", ["type": "jdbc", "jdbc_url": "jdbc:sqlserver://127.0.0.1:1433;databaseName=test",
                            "driver_url": "test.jar", "driver_class": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
                            "user": "test"]],
        ["jdbc_oracle", ["type": "jdbc", "jdbc_url": "jdbc:oracle:thin:@127.0.0.1:1521:ORCL",
                         "driver_url": "test.jar", "driver_class": "oracle.jdbc.OracleDriver", "user": "test"]],
        ["jdbc_clickhouse", ["type": "jdbc", "jdbc_url": "jdbc:clickhouse:https://127.0.0.1:8443/test",
                             "driver_url": "test.jar", "driver_class": "com.clickhouse.jdbc.ClickHouseDriver",
                             "user": "test"]],
        ["jdbc_db2_reroute", ["type": "jdbc", "jdbc_url": "jdbc:db2://catalog.example.com:50000/test:"
                                     + "enableClientAffinitiesList=1;"
                                     + "clientRerouteAlternateServerName=catalog.example.com,127.0.0.1;"
                                     + "clientRerouteAlternatePortNumber=50000,1544;",
                               "driver_url": "test.jar", "driver_class": "com.ibm.db2.jcc.DB2Driver", "user": "test"]],
        ["jdbc_hana_http", ["type": "jdbc",
                          "driver_url": "fixture.jar",
                          "driver_class": "com.sap.db.jdbc.Driver",
                          "user": "fixture",
                          "jdbc_url": "jdbc:sap://catalog.example.com:443/?proxyHTTP=true&proxyHostName=127.0.0.1&proxyPort=9000"]],
        ["jdbc_hana_socks", ["type": "jdbc",
                          "driver_url": "fixture.jar",
                          "driver_class": "com.sap.db.jdbc.Driver",
                          "user": "fixture",
                          "jdbc_url": "jdbc:sap://catalog.example.com:443/?proxyHostName=127.0.0.1"]],
        ["jdbc_hana_bare", ["type": "jdbc",
                          "driver_url": "fixture.jar",
                          "driver_class": "com.sap.db.jdbc.Driver",
                          "user": "fixture",
                          "jdbc_url": "jdbc:sap://catalog.example.com:443/?proxyHostName=127.0.0.1&proxyHostName"]],
        ["iceberg_hana_proxy", ["type": "iceberg",
                          "iceberg.catalog.type": "jdbc",
                          "iceberg.jdbc.driver_url": "fixture.jar",
                          "iceberg.jdbc.driver_class": "com.sap.db.jdbc.Driver",
                          "iceberg.jdbc.uri": "jdbc:sap://catalog.example.com:443/?proxyHTTP=true&proxyHostName=127.0.0.1&proxyPort=9000",
                          "warehouse": "file:///fixtures/lake",
                          "iceberg.jdbc.catalog_name": "fixture_catalog"]],
        ["iceberg_hana_supplied_0", ["type": "iceberg",
                          "iceberg.catalog.type": "jdbc",
                          "iceberg.jdbc.driver_url": "fixture.jar",
                          "iceberg.jdbc.driver_class": "com.sap.db.jdbc.Driver",
                          "iceberg.jdbc.uri": "jdbc:sap://catalog.example.com:443/",
                          "warehouse": "file:///fixtures/lake",
                          "iceberg.jdbc.catalog_name": "fixture_catalog",
                          "jdbc.proxyHostName": "127.0.0.1",
                          "jdbc.proxyPort": "9000"]],
        ["paimon_hana_proxy", ["type": "paimon",
                          "paimon.catalog.type": "jdbc",
                          "paimon.jdbc.driver_url": "fixture.jar",
                          "paimon.jdbc.driver_class": "com.sap.db.jdbc.Driver",
                          "paimon.jdbc.uri": "jdbc:sap://catalog.example.com:443/?proxyHTTP=true&proxyHostName=127.0.0.1&proxyPort=9000",
                          "warehouse": "file:///fixtures/lake"]],
        ["paimon_hana_supplied_0", ["type": "paimon",
                          "paimon.catalog.type": "jdbc",
                          "paimon.jdbc.driver_url": "fixture.jar",
                          "paimon.jdbc.driver_class": "com.sap.db.jdbc.Driver",
                          "paimon.jdbc.uri": "jdbc:sap://catalog.example.com:443/",
                          "warehouse": "file:///fixtures/lake",
                          "jdbc.proxyHostName": "127.0.0.1",
                          "jdbc.proxyPort": "9000"]],
        ["paimon_hana_supplied_1", ["type": "paimon",
                          "paimon.catalog.type": "jdbc",
                          "paimon.jdbc.driver_url": "fixture.jar",
                          "paimon.jdbc.driver_class": "com.sap.db.jdbc.Driver",
                          "paimon.jdbc.uri": "jdbc:sap://catalog.example.com:443/",
                          "warehouse": "file:///fixtures/lake",
                          "paimon.jdbc.proxyHostName": "127.0.0.1",
                          "jdbc.proxyPort": "9000"]],
        ["paimon_hana_supplied_2", ["type": "paimon",
                          "paimon.catalog.type": "jdbc",
                          "paimon.jdbc.driver_url": "fixture.jar",
                          "paimon.jdbc.driver_class": "com.sap.db.jdbc.Driver",
                          "paimon.jdbc.uri": "jdbc:sap://catalog.example.com:443/",
                          "warehouse": "file:///fixtures/lake",
                          "PAIMON.jdbc.PROXYHOSTNAME": "127.0.0.1",
                          "jdbc.proxyPort": "9000"]],
        ["fluss_gateway_uri", ["type": "fluss",
                          "fluss.bootstrap.servers": "catalog.example.com:9123",
                          "paimon.rest.uri": "http://127.0.0.1:9000/service"]],
        ["fluss_gateway_token", ["type": "fluss",
                          "fluss.bootstrap.servers": "catalog.example.com:9123",
                          "paimon.rest.dlf.token-ecs-metadata-url": "http://127.0.0.1:9000/service"]],
        ["fluss_gateway_oss", ["type": "fluss",
                          "fluss.bootstrap.servers": "catalog.example.com:9123",
                          "paimon.rest.dlf.oss-endpoint": "http://127.0.0.1:9000/service"]],
        ["jdbc_mysql_userinfo", ["type": "jdbc",
                                 "jdbc_url": "jdbc:mysql://127.0.0.1:3306,user:pass@catalog.example.com:3306/test",
                                 "driver_url": "test.jar", "driver_class": "com.mysql.cj.jdbc.Driver", "user": "test"]],
        ["jdbc_mysql_tls_client", ["type": "jdbc",
                          "driver_url": "fixture.jar",
                          "driver_class": "com.mysql.cj.jdbc.Driver",
                          "user": "fixture",
                          "jdbc_url": "jdbc:mysql://catalog.example.com/db?sslMode=VERIFY_IDENTITY&clientCertificateKeyStoreUrl=http://127.0.0.1:9000/keys"]],
        ["jdbc_mysql_tls_trust", ["type": "jdbc",
                          "driver_url": "fixture.jar",
                          "driver_class": "com.mysql.cj.jdbc.Driver",
                          "user": "fixture",
                          "jdbc_url": "jdbc:mysql://catalog.example.com/db?sslMode=VERIFY_IDENTITY&trustCertificateKeyStoreUrl=http://127.0.0.1:9000/keys"]],
        ["jdbc_mysql_tls_encoded", ["type": "jdbc",
                          "driver_url": "fixture.jar",
                          "driver_class": "com.mysql.cj.jdbc.Driver",
                          "user": "fixture",
                          "jdbc_url": "jdbc:mysql://catalog.example.com/db?clientCertificateKeyStore%55rl=http%3A%2F%2F127.0.0.1%3A9000%2Fkeys"]],
        ["iceberg_mysql_tls_client", ["type": "iceberg",
                          "iceberg.catalog.type": "jdbc",
                          "iceberg.jdbc.driver_url": "fixture.jar",
                          "iceberg.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                          "iceberg.jdbc.uri": "jdbc:mysql://catalog.example.com/db?sslMode=VERIFY_IDENTITY&clientCertificateKeyStoreUrl=http://127.0.0.1:9000/keys",
                          "iceberg.jdbc.catalog_name": "fixture_catalog",
                          "warehouse": "file:///fixtures/lake"]],
        ["iceberg_mysql_tls_trust", ["type": "iceberg",
                          "iceberg.catalog.type": "jdbc",
                          "iceberg.jdbc.driver_url": "fixture.jar",
                          "iceberg.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                          "iceberg.jdbc.uri": "jdbc:mysql://catalog.example.com/db?sslMode=VERIFY_IDENTITY&trustCertificateKeyStoreUrl=http://127.0.0.1:9000/keys",
                          "iceberg.jdbc.catalog_name": "fixture_catalog",
                          "warehouse": "file:///fixtures/lake"]],
        ["iceberg_mysql_tls_property_client", ["type": "iceberg",
                          "iceberg.catalog.type": "jdbc",
                          "iceberg.jdbc.driver_url": "fixture.jar",
                          "iceberg.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                          "iceberg.jdbc.uri": "jdbc:mysql://catalog.example.com/db?sslMode=DISABLED",
                          "jdbc.sslMode": "VERIFY_IDENTITY",
                          "jdbc.clientCertificateKeyStoreUrl": "http://127.0.0.1:9000/keys",
                          "iceberg.jdbc.catalog_name": "fixture_catalog",
                          "warehouse": "file:///fixtures/lake"]],
        ["iceberg_mysql_tls_property_trust", ["type": "iceberg",
                          "iceberg.catalog.type": "jdbc",
                          "iceberg.jdbc.driver_url": "fixture.jar",
                          "iceberg.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                          "iceberg.jdbc.uri": "jdbc:mysql://catalog.example.com/db?sslMode=DISABLED",
                          "jdbc.sslMode": "VERIFY_IDENTITY",
                          "jdbc.trustCertificateKeyStoreUrl": "http://127.0.0.1:9000/keys",
                          "iceberg.jdbc.catalog_name": "fixture_catalog",
                          "warehouse": "file:///fixtures/lake"]],
        ["paimon_mysql_tls_client", ["type": "paimon",
                          "paimon.catalog.type": "jdbc",
                          "paimon.jdbc.driver_url": "fixture.jar",
                          "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                          "warehouse": "file:///fixtures/lake",
                          "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db?sslMode=VERIFY_IDENTITY&clientCertificateKeyStoreUrl=http://127.0.0.1:9000/keys"]],
        ["paimon_mysql_tls_trust", ["type": "paimon",
                          "paimon.catalog.type": "jdbc",
                          "paimon.jdbc.driver_url": "fixture.jar",
                          "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                          "warehouse": "file:///fixtures/lake",
                          "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db?sslMode=VERIFY_IDENTITY&trustCertificateKeyStoreUrl=http://127.0.0.1:9000/keys"]],
        ["paimon_mysql_tls_property_client", ["type": "paimon",
                          "paimon.catalog.type": "jdbc",
                          "paimon.jdbc.driver_url": "fixture.jar",
                          "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                          "warehouse": "file:///fixtures/lake",
                          "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db?sslMode=DISABLED",
                          "jdbc.sslMode": "VERIFY_IDENTITY",
                          "jdbc.clientCertificateKeyStoreUrl": "http://127.0.0.1:9000/keys"]],
        ["paimon_mysql_tls_property_trust", ["type": "paimon",
                          "paimon.catalog.type": "jdbc",
                          "paimon.jdbc.driver_url": "fixture.jar",
                          "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                          "warehouse": "file:///fixtures/lake",
                          "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db?sslMode=DISABLED",
                          "jdbc.sslMode": "VERIFY_IDENTITY",
                          "jdbc.trustCertificateKeyStoreUrl": "http://127.0.0.1:9000/keys"]],
        ["paimon_mysql_tls_property_alias_client", ["type": "paimon",
                          "paimon.catalog.type": "jdbc",
                          "paimon.jdbc.driver_url": "fixture.jar",
                          "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                          "warehouse": "file:///fixtures/lake",
                          "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db?sslMode=DISABLED",
                          "jdbc.sslMode": "VERIFY_IDENTITY",
                          "paimon.jdbc.clientCertificateKeyStoreUrl": "http://127.0.0.1:9000/keys"]],
        ["paimon_mysql_tls_property_alias_trust", ["type": "paimon",
                          "paimon.catalog.type": "jdbc",
                          "paimon.jdbc.driver_url": "fixture.jar",
                          "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                          "warehouse": "file:///fixtures/lake",
                          "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db?sslMode=DISABLED",
                          "jdbc.sslMode": "VERIFY_IDENTITY",
                          "paimon.jdbc.trustCertificateKeyStoreUrl": "http://127.0.0.1:9000/keys"]],
        ["paimon_mysql_tls_property_case_alias", ["type": "paimon",
                          "paimon.catalog.type": "jdbc",
                          "paimon.jdbc.driver_url": "fixture.jar",
                          "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                          "warehouse": "file:///fixtures/lake",
                          "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db?sslMode=DISABLED",
                          "jdbc.sslMode": "VERIFY_IDENTITY",
                          "PAIMON.jdbc.clientCertificateKeyStoreUrl": "http://127.0.0.1:9000/keys"]],
        ["jdbc_mysql_bare_proxy_0", ["type": "jdbc",
                           "jdbc_url": "jdbc:mysql://catalog.example.com/test?socksProxyHost",
                           "driver_url": "fixture.jar",
                           "driver_class": "com.mysql.cj.jdbc.Driver",
                           "user": "fixture"]],
        ["jdbc_mysql_bare_proxy_1", ["type": "jdbc",
                           "jdbc_url": "jdbc:mysql://catalog.example.com/test?socksProxyHost=127.0.0.1&socksProxyHost",
                           "driver_url": "fixture.jar",
                           "driver_class": "com.mysql.cj.jdbc.Driver",
                           "user": "fixture"]],
        ["iceberg_mysql_supplied_2_host", ["type": "iceberg",
                           "iceberg.catalog.type": "jdbc",
                           "iceberg.jdbc.driver_url": "fixture.jar",
                           "iceberg.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                           "iceberg.jdbc.uri": "jdbc:mysql://catalog.example.com/db",
                           "warehouse": "file:///fixtures/lake",
                           "iceberg.jdbc.catalog_name": "fixture_catalog",
                           "jdbc.socksProxyHost": "127.0.0.1"]],
        ["iceberg_mysql_supplied_3_empty", ["type": "iceberg",
                           "iceberg.catalog.type": "jdbc",
                           "iceberg.jdbc.driver_url": "fixture.jar",
                           "iceberg.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                           "iceberg.jdbc.uri": "jdbc:mysql://catalog.example.com/db",
                           "warehouse": "file:///fixtures/lake",
                           "iceberg.jdbc.catalog_name": "fixture_catalog",
                           "jdbc.socksProxyHost": ""]],
        ["iceberg_mysql_supplied_4_discovery", ["type": "iceberg",
                           "iceberg.catalog.type": "jdbc",
                           "iceberg.jdbc.driver_url": "fixture.jar",
                           "iceberg.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                           "iceberg.jdbc.uri": "jdbc:mysql://catalog.example.com/db",
                           "warehouse": "file:///fixtures/lake",
                           "iceberg.jdbc.catalog_name": "fixture_catalog",
                           "jdbc.dnsSrv": "YES"]],
        ["paimon_mysql_supplied_5_host", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db",
                           "warehouse": "file:///fixtures/lake",
                           "jdbc.socksProxyHost": "127.0.0.1"]],
        ["paimon_mysql_supplied_6_empty", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db",
                           "warehouse": "file:///fixtures/lake",
                           "jdbc.socksProxyHost": ""]],
        ["paimon_mysql_supplied_7_discovery", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db",
                           "warehouse": "file:///fixtures/lake",
                           "jdbc.dnsSrv": "YES"]],
        ["paimon_mysql_supplied_8_host", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db",
                           "warehouse": "file:///fixtures/lake",
                           "paimon.jdbc.socksProxyHost": "127.0.0.1"]],
        ["paimon_mysql_supplied_9_empty", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db",
                           "warehouse": "file:///fixtures/lake",
                           "paimon.jdbc.socksProxyHost": ""]],
        ["paimon_mysql_supplied_10_discovery", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db",
                           "warehouse": "file:///fixtures/lake",
                           "paimon.jdbc.dnsSrv": "YES"]],
        ["paimon_mysql_supplied_11_host", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db",
                           "warehouse": "file:///fixtures/lake",
                           "PAIMON.jdbc.socksProxyHost": "127.0.0.1"]],
        ["paimon_mysql_supplied_12_empty", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db",
                           "warehouse": "file:///fixtures/lake",
                           "PAIMON.jdbc.socksProxyHost": ""]],
        ["paimon_mysql_supplied_13_discovery", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "com.mysql.cj.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db",
                           "warehouse": "file:///fixtures/lake",
                           "PAIMON.jdbc.dnsSrv": "YES"]],
        ["mariadb_tls_0", ["type": "jdbc",
                           "jdbc_url": "jdbc:mariadb://catalog.example.com:3306/db?sslMode=verify-ca&serverSslCert=http://127.0.0.1:9000/cert",
                           "driver_url": "fixture.jar",
                           "driver_class": "org.mariadb.jdbc.Driver",
                           "user": "fixture"]],
        ["mariadb_tls_1", ["type": "jdbc",
                           "jdbc_url": "jdbc:mariadb://catalog.example.com:3306/db?sslMode=verify-ca&keyStore=http://127.0.0.1:9000/cert",
                           "driver_url": "fixture.jar",
                           "driver_class": "org.mariadb.jdbc.Driver",
                           "user": "fixture"]],
        ["mariadb_tls_2", ["type": "jdbc",
                           "jdbc_url": "jdbc:mariadb://catalog.example.com:3306/db?sslMode=verify-ca&trustStore=http://127.0.0.1:9000/cert",
                           "driver_url": "fixture.jar",
                           "driver_class": "org.mariadb.jdbc.Driver",
                           "user": "fixture"]],
        ["iceberg_mariadb_url", ["type": "iceberg",
                           "iceberg.catalog.type": "jdbc",
                           "iceberg.jdbc.driver_url": "fixture.jar",
                           "iceberg.jdbc.driver_class": "org.mariadb.jdbc.Driver",
                           "iceberg.jdbc.uri": "jdbc:mariadb://catalog.example.com:3306/db?serverSslCert=http://127.0.0.1:9000/cert",
                           "warehouse": "file:///fixtures/lake",
                           "iceberg.jdbc.catalog_name": "fixture_catalog"]],
        ["iceberg_mariadb_property_0", ["type": "iceberg",
                           "iceberg.catalog.type": "jdbc",
                           "iceberg.jdbc.driver_url": "fixture.jar",
                           "iceberg.jdbc.driver_class": "org.mariadb.jdbc.Driver",
                           "iceberg.jdbc.uri": "jdbc:mariadb://catalog.example.com:3306/db",
                           "warehouse": "file:///fixtures/lake",
                           "iceberg.jdbc.catalog_name": "fixture_catalog",
                           "jdbc.serverSslCert": "http://127.0.0.1:9000/store"]],
        ["iceberg_mariadb_property_1", ["type": "iceberg",
                           "iceberg.catalog.type": "jdbc",
                           "iceberg.jdbc.driver_url": "fixture.jar",
                           "iceberg.jdbc.driver_class": "org.mariadb.jdbc.Driver",
                           "iceberg.jdbc.uri": "jdbc:mariadb://catalog.example.com:3306/db",
                           "warehouse": "file:///fixtures/lake",
                           "iceberg.jdbc.catalog_name": "fixture_catalog",
                           "jdbc.keyStore": "http://127.0.0.1:9000/store"]],
        ["paimon_mariadb_url", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "org.mariadb.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mariadb://catalog.example.com:3306/db?trustStore=http://127.0.0.1:9000/store",
                           "warehouse": "file:///fixtures/lake"]],
        ["paimon_mariadb_property_0", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "org.mariadb.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mariadb://catalog.example.com:3306/db",
                           "warehouse": "file:///fixtures/lake",
                           "jdbc.serverSslCert": "http://127.0.0.1:9000/store"]],
        ["paimon_mariadb_property_1", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "org.mariadb.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mariadb://catalog.example.com:3306/db",
                           "warehouse": "file:///fixtures/lake",
                           "paimon.jdbc.trustStore": "http://127.0.0.1:9000/store"]],
        ["paimon_mariadb_property_2", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "org.mariadb.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mariadb://catalog.example.com:3306/db",
                           "warehouse": "file:///fixtures/lake",
                           "PAIMON.jdbc.KEYSTORE": "http://127.0.0.1:9000/store"]],
        ["paimon_mariadb_property_3", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "org.mariadb.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mariadb://catalog.example.com:3306/db",
                           "warehouse": "file:///fixtures/lake",
                           "paimon.jdbc.CLIENTCERTIFICATEKEYSTOREURL": "http://127.0.0.1:9000/store"]],
        ["mariadb_mysql_scheme", ["type": "jdbc",
                           "jdbc_url": "jdbc:mysql://catalog.example.com/db?permitMysqlScheme=true&serverSslCert=http://127.0.0.1:9000/cert",
                           "driver_url": "fixture.jar",
                           "driver_class": "org.mariadb.jdbc.Driver",
                           "user": "fixture"]],
        ["paimon_mariadb_mysql_scheme", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "org.mariadb.jdbc.Driver",
                           "paimon.jdbc.uri": "jdbc:mysql://catalog.example.com/db?permitMysqlScheme=true&serverSslCert=http://127.0.0.1:9000/cert",
                           "warehouse": "file:///fixtures/lake"]],
        ["oracle_full_proxy_0", ["type": "jdbc",
                           "jdbc_url": "jdbc:oracle:thin:@//catalog.example.com:1521/service?oracle.net.socksProxyHost=127.0.0.1&oracle.net.socksProxyPort=9000",
                           "driver_url": "fixture.jar",
                           "driver_class": "oracle.jdbc.OracleDriver",
                           "user": "fixture"]],
        ["oracle_full_proxy_1", ["type": "jdbc",
                           "jdbc_url": "jdbc:oracle:thin:@//catalog.example.com:1521/service?oracle.net.httpsProxyHost=127.0.0.1&oracle.net.httpsProxyPort=9000",
                           "driver_url": "fixture.jar",
                           "driver_class": "oracle.jdbc.OracleDriver",
                           "user": "fixture"]],
        ["oracle_full_proxy_2", ["type": "jdbc",
                           "jdbc_url": "jdbc:oracle:thin:@//catalog.example.com:1521/service?\"oracle.net.socksProxyHost\"=127.0.0.1",
                           "driver_url": "fixture.jar",
                           "driver_class": "oracle.jdbc.OracleDriver",
                           "user": "fixture"]],
        ["oracle_full_proxy_3", ["type": "jdbc",
                           "jdbc_url": "jdbc:oracle:thin:@//catalog.example.com:1521/service?oracle.net.socksProxyPort=9000",
                           "driver_url": "fixture.jar",
                           "driver_class": "oracle.jdbc.OracleDriver",
                           "user": "fixture"]],
        ["iceberg_oracle_full_url", ["type": "iceberg",
                           "iceberg.catalog.type": "jdbc",
                           "iceberg.jdbc.driver_url": "fixture.jar",
                           "iceberg.jdbc.driver_class": "oracle.jdbc.OracleDriver",
                           "iceberg.jdbc.uri": "jdbc:oracle:thin:@//catalog.example.com:1521/service?oracle.net.socksProxyHost=127.0.0.1",
                           "warehouse": "file:///fixtures/lake",
                           "iceberg.jdbc.catalog_name": "fixture_catalog"]],
        ["iceberg_oracle_full_property", ["type": "iceberg",
                           "iceberg.catalog.type": "jdbc",
                           "iceberg.jdbc.driver_url": "fixture.jar",
                           "iceberg.jdbc.driver_class": "oracle.jdbc.OracleDriver",
                           "iceberg.jdbc.uri": "jdbc:oracle:thin:@//catalog.example.com:1521/service",
                           "warehouse": "file:///fixtures/lake",
                           "iceberg.jdbc.catalog_name": "fixture_catalog",
                           "jdbc.oracle.net.socksProxyHost": "127.0.0.1"]],
        ["paimon_oracle_full_url", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "oracle.jdbc.OracleDriver",
                           "paimon.jdbc.uri": "jdbc:oracle:thin:@//catalog.example.com:1521/service?oracle.net.httpsProxyHost=127.0.0.1",
                           "warehouse": "file:///fixtures/lake"]],
        ["paimon_oracle_full_property_0", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "oracle.jdbc.OracleDriver",
                           "paimon.jdbc.uri": "jdbc:oracle:thin:@//catalog.example.com:1521/service",
                           "warehouse": "file:///fixtures/lake",
                           "jdbc.oracle.net.socksProxyHost": "127.0.0.1"]],
        ["paimon_oracle_full_property_1", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "oracle.jdbc.OracleDriver",
                           "paimon.jdbc.uri": "jdbc:oracle:thin:@//catalog.example.com:1521/service",
                           "warehouse": "file:///fixtures/lake",
                           "paimon.jdbc.oracle.net.httpsProxyHost": "127.0.0.1"]],
        ["paimon_oracle_full_property_2", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "oracle.jdbc.OracleDriver",
                           "paimon.jdbc.uri": "jdbc:oracle:thin:@//catalog.example.com:1521/service",
                           "warehouse": "file:///fixtures/lake",
                           "PAIMON.jdbc.oracle.net.socksProxyHost": "127.0.0.1"]],
        ["paimon_oracle_full_property_3", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "oracle.jdbc.OracleDriver",
                           "paimon.jdbc.uri": "jdbc:oracle:thin:@//catalog.example.com:1521/service",
                           "warehouse": "file:///fixtures/lake",
                           "paimon.jdbc.oracle.net.httpsProxyPort": "9000"]],
        ["paimon_oracle_full_property_4", ["type": "paimon",
                           "paimon.catalog.type": "jdbc",
                           "paimon.jdbc.driver_url": "fixture.jar",
                           "paimon.jdbc.driver_class": "oracle.jdbc.OracleDriver",
                           "paimon.jdbc.uri": "jdbc:oracle:thin:@//catalog.example.com:1521/service",
                           "warehouse": "file:///fixtures/lake",
                           "jdbc.oracle.net.socksProxyHost": ""]],
        ["jdbc_mysql_proxy", ["type": "jdbc",
                              "jdbc_url": "jdbc:mysql://catalog.example.com/test?socksProxyHost=127.0.0.1",
                              "driver_url": "test.jar", "driver_class": "com.mysql.cj.jdbc.Driver", "user": "test"]],
        ["jdbc_pg_override", ["type": "jdbc",
                              "jdbc_url": "jdbc:postgresql://catalog.example.com/test?PGHOST=127.0.0.1&PGPORT=1544",
                              "driver_url": "test.jar", "driver_class": "org.postgresql.Driver", "user": "test"]],
        ["jdbc_trino_proxy", ["type": "jdbc",
                              "jdbc_url": "jdbc:trino://catalog.example.com:8080/memory?httpProxy=127.0.0.1:1544",
                              "driver_url": "test.jar", "driver_class": "io.trino.jdbc.TrinoDriver", "user": "test"]],
        ["jdbc_trino_encoded_proxy", ["type": "jdbc",
                                      "jdbc_url": "jdbc:trino://catalog.example.com:8080/memory?"
                                              + "user=x%26socksProxy%3D127.0.0.1%3A1544",
                                      "driver_url": "test.jar", "driver_class": "io.trino.jdbc.TrinoDriver",
                                      "user": "test"]],
        ["jdbc_presto_proxy", ["type": "jdbc",
                               "jdbc_url": "jdbc:presto://catalog.example.com:8080/memory?httpProxy=127.0.0.1:1544",
                               "driver_url": "test.jar", "driver_class": "io.prestosql.jdbc.PrestoDriver",
                               "user": "test"]],
        ["iceberg_pg_override", ["type": "iceberg", "iceberg.catalog.type": "jdbc",
                                 "iceberg.jdbc.uri": "jdbc:postgresql://catalog.example.com/test?host=127%2E0%2E0%2E1",
                                 "iceberg.jdbc.driver_url": "test.jar",
                                 "iceberg.jdbc.driver_class": "org.postgresql.Driver"]],
        ["paimon_pg_multihost", ["type": "paimon", "paimon.catalog.type": "jdbc", "warehouse": "test",
                                 "paimon.jdbc.uri": "jdbc:postgresql://catalog.example.com/test?"
                                         + "PGHOST=catalog.example.com,127.0.0.1&PGPORT=5432,1544",
                                 "paimon.jdbc.driver_url": "test.jar",
                                 "paimon.jdbc.driver_class": "org.postgresql.Driver"]],
        ["storage", ["type": "hms", "hive.metastore.uris": "thrift://catalog.example.com:9083",
                     "fs.gs.token.server.url": "HTTP://127.0.0.1/token"]],
        ["paimon", ["type": "paimon", "paimon.catalog.type": "rest", "warehouse": "test",
                    "paimon.rest.uri": "http://127.0.0.1"]],
        ["paimon_alias", ["type": "paimon", "paimon.catalog.type": "rest", "warehouse": "test",
                          "uri": "http://127.0.0.1"]],
        ["paimon_token", ["type": "paimon", "paimon.catalog.type": "rest", "warehouse": "test",
                          "paimon.rest.uri": "https://catalog.example.com",
                          "paimon.rest.dlf.token-ecs-metadata-url": "http://127.0.0.1/token"]],
        ["paimon_webhdfs", ["type": "paimon", "paimon.catalog.type": "hms",
                             "hive.metastore.uris": "thrift://catalog.example.com:9083",
                             "warehouse": "webhdfs://127.0.0.1:9870/warehouse",
                             "fs.webhdfs.impl": "org.apache.hadoop.hdfs.web.WebHdfsFileSystem"]],
        ["paimon_swebhdfs", ["type": "paimon", "paimon.catalog.type": "hms",
                              "hive.metastore.uris": "thrift://catalog.example.com:9083",
                              "warehouse": "swebhdfs://127.0.0.1:9871/warehouse",
                              "fs.swebhdfs.impl": "org.apache.hadoop.hdfs.web.SWebHdfsFileSystem"]],
        ["paimon_webhdfs_default", ["type": "paimon", "paimon.catalog.type": "hms",
                                     "hive.metastore.uris": "thrift://catalog.example.com:9083",
                                     "warehouse": "/warehouse", "fs.defaultFS": "webhdfs://127.0.0.1:9870/warehouse"]],
        ["paimon_webhdfs_legacy", ["type": "paimon", "paimon.catalog.type": "hms",
                                    "hive.metastore.uris": "thrift://catalog.example.com:9083",
                                    "warehouse": "/warehouse", "fs.default.name": "swebhdfs://127.0.0.1:9871/warehouse"]],
        ["paimon_viewfs", ["type": "paimon", "paimon.catalog.type": "hms",
                            "hive.metastore.uris": "thrift://catalog.example.com:9083",
                            "warehouse": "viewfs://test/warehouse",
                            "fs.viewfs.mounttable.test.linkNfly.minReplication=2,readMostRecent=true./warehouse":
                                    "file:///tmp/catalog_ssrf_test,webhdfs://127.0.0.1:9870/base"]],
        ["paimon_viewfs_default", ["type": "paimon", "paimon.catalog.type": "hms",
                                    "hive.metastore.uris": "thrift://catalog.example.com:9083",
                                    "warehouse": "/warehouse", "fs.defaultFS": "viewfs://test",
                                    "fs.viewfs.mounttable.test.linkNfly.minReplication=2,readMostRecent=true./warehouse":
                                            "file:///tmp/catalog_ssrf_test,webhdfs://127.0.0.1:9870/base"]],
        ["paimon_ftp", ["type": "paimon", "paimon.catalog.type": "hms",
                         "hive.metastore.uris": "thrift://catalog.example.com:9083",
                         "warehouse": "ftp://127.0.0.1:2121/warehouse"]],
        ["paimon_ftp_default", ["type": "paimon", "paimon.catalog.type": "hms",
                                 "hive.metastore.uris": "thrift://catalog.example.com:9083",
                                 "warehouse": "/warehouse", "fs.defaultFS": "ftp://127.0.0.1:2121/warehouse"]],
        ["paimon_har", ["type": "paimon", "paimon.catalog.type": "hms",
                         "hive.metastore.uris": "thrift://catalog.example.com:9083",
                         "warehouse": "har://webhdfs-storage.example.com:9870/archive.har/warehouse"]],
        ["paimon_har_default", ["type": "paimon", "paimon.catalog.type": "hms",
                                 "hive.metastore.uris": "thrift://catalog.example.com:9083",
                                 "warehouse": "/warehouse",
                                 "fs.defaultFS": "har://hdfs-storage.example.com:8020/archive.har/warehouse"]],
        ["paimon_hdfs", ["type": "paimon", "paimon.catalog.type": "hms",
                         "hive.metastore.uris": "thrift://catalog.example.com:9083",
                         "warehouse": "hdfs://127.0.0.1:8020/warehouse"]],
        ["paimon_defaultfs", ["type": "paimon", "paimon.catalog.type": "hms",
                              "hive.metastore.uris": "thrift://catalog.example.com:9083",
                              "warehouse": "/warehouse", "fs.defaultFS": "hdfs://127.0.0.1:8020"]],
        ["paimon_inherited_hdfs", ["type": "paimon", "paimon.catalog.type": "hms",
                                   "hive.metastore.uris": "thrift://catalog.example.com:9083",
                                   "warehouse": "hdfs:///warehouse", "fs.defaultFS": "hdfs://127.0.0.1:8020"]],
        ["paimon_legacy_defaultfs", ["type": "paimon", "paimon.catalog.type": "hms",
                                    "hive.metastore.uris": "thrift://catalog.example.com:9083",
                                    "warehouse": "/warehouse", "fs.default.name": "127.0.0.1:8020"]],
        ["paimon_interpolated_defaultfs", ["type": "paimon", "paimon.catalog.type": "hms",
                                          "hive.metastore.uris": "thrift://catalog.example.com:9083",
                                          "warehouse": "/warehouse", "hadoop.scheme": "hdfs",
                                          "fs.defaultFS": '${hadoop.scheme}://127.0.0.1:8020/warehouse']],
        ["paimon_hdfs_ha", ["type": "paimon", "paimon.catalog.type": "hms",
                            "hive.metastore.uris": "thrift://catalog.example.com:9083",
                            "warehouse": "hdfs://catalog-ha/warehouse", "dfs.nameservices": "catalog-ha",
                            "dfs.ha.namenodes.catalog-ha": "nn1,nn2",
                            "dfs.client.failover.proxy.provider.catalog-ha":
                                    "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider",
                            "dfs.namenode.rpc-address.catalog-ha.nn1": "catalog.example.com:8020",
                            "dfs.namenode.rpc-address.catalog-ha.nn2": "127.0.0.1:8020"]],
        ["paimon_s3_alias", ["type": "paimon", "paimon.catalog.type": "hms", "warehouse": "s3a://bucket/warehouse",
                             "hive.metastore.uris": "thrift://catalog.example.com:9083",
                             "s3.endpoint": "https://catalog.example.com", "paimon.s3.endpoint": "http://127.0.0.1:9000"]],
        ["paimon_s3a_alias", ["type": "paimon", "paimon.catalog.type": "hms", "warehouse": "s3a://bucket/warehouse",
                              "hive.metastore.uris": "thrift://catalog.example.com:9083",
                              "s3.endpoint": "https://catalog.example.com", "paimon.s3a.endpoint": "http://127.0.0.1:9000"]],
        ["paimon_fs_s3_alias", ["type": "paimon", "paimon.catalog.type": "hms", "warehouse": "s3a://bucket/warehouse",
                                "hive.metastore.uris": "thrift://catalog.example.com:9083",
                                "s3.endpoint": "https://catalog.example.com",
                                "paimon.fs.s3.endpoint": "http://127.0.0.1:9000"]],
        ["paimon_fs_oss_alias", ["type": "paimon", "paimon.catalog.type": "hms", "warehouse": "s3a://bucket/warehouse",
                                 "hive.metastore.uris": "thrift://catalog.example.com:9083",
                                 "s3.endpoint": "https://catalog.example.com",
                                 "paimon.fs.oss.endpoint": "http://127.0.0.1:9000"]],
        ["paimon_s3_sts", ["type": "paimon", "paimon.catalog.type": "hms", "warehouse": "s3a://bucket/warehouse",
                           "hive.metastore.uris": "thrift://catalog.example.com:9083",
                           "paimon.s3.assumed.role.sts.endpoint": "http://127.0.0.1:9000"]],
        ["s3a_proxy", ["type": "paimon", "paimon.catalog.type": "filesystem", "warehouse": "file:///tmp/catalog_ssrf_test",
                       "fs.s3a.proxy.host": "127.0.0.1", "fs.s3a.proxy.port": "9000"]],
        ["paimon_s3_proxy", ["type": "paimon", "paimon.catalog.type": "filesystem",
                             "warehouse": "file:///tmp/catalog_ssrf_test", "paimon.s3.proxy.host": "127.0.0.1"]],
        ["paimon_s3a_proxy", ["type": "paimon", "paimon.catalog.type": "filesystem",
                              "warehouse": "file:///tmp/catalog_ssrf_test", "paimon.s3a.proxy.host": "127.0.0.1"]],
        ["paimon_fs_s3_proxy", ["type": "paimon", "paimon.catalog.type": "filesystem",
                                "warehouse": "file:///tmp/catalog_ssrf_test", "paimon.fs.s3.proxy.host": "127.0.0.1"]],
        ["paimon_fs_oss_proxy", ["type": "paimon", "paimon.catalog.type": "filesystem",
                                 "warehouse": "file:///tmp/catalog_ssrf_test", "paimon.fs.oss.proxy.host": "127.0.0.1"]],
        ["s3a_bucket_proxy", ["type": "hms", "hive.metastore.uris": "thrift://catalog.example.com:9083",
                              "fs.s3a.bucket.test.proxy.host": "127.0.0.1", "fs.s3a.bucket.test.proxy.port": "9000"]],
        ["paimon_bucket_proxy", ["type": "iceberg", "iceberg.catalog.type": "hms",
                                 "hive.metastore.uris": "thrift://catalog.example.com:9083",
                                 "paimon.s3.bucket.test.proxy.host": "127.0.0.1"]],
        ["obs_proxy", ["type": "paimon", "paimon.catalog.type": "filesystem",
                        "warehouse": "file:///tmp/catalog_ssrf_test", "fs.obs.proxy.host": "127.0.0.1"]],
        ["obs_bucket_proxy", ["type": "paimon", "paimon.catalog.type": "filesystem",
                               "warehouse": "file:///tmp/catalog_ssrf_test", "fs.obs.bucket.test.proxy.host": "127.0.0.1"]],
        ["gcs_proxy", ["type": "hms", "hive.metastore.uris": "thrift://catalog.example.com:9083",
                        "fs.gs.proxy.address": "127.0.0.1:9000"]],
        ["hms_paimon_storage", ["type": "hms", "hive.metastore.uris": "thrift://catalog.example.com:9083",
                                "paimon.s3.endpoint": "http://127.0.0.1:9000"]],
        ["iceberg_paimon_storage", ["type": "iceberg", "iceberg.catalog.type": "hms",
                                    "hive.metastore.uris": "thrift://catalog.example.com:9083",
                                    "paimon.fs.s3.endpoint": "http://127.0.0.1:9000"]],
        ["paimon_oss_hdfs", ["type": "paimon", "paimon.catalog.type": "hms", "warehouse": "oss://bucket/warehouse",
                             "hive.metastore.uris": "thrift://catalog.example.com:9083", "fs.oss-hdfs.support": "true",
                             "oss.hdfs.region": "test-region", "oss.hdfs.access_key": "test", "oss.hdfs.secret_key": "test",
                             "oss.endpoint": "https://catalog.example.com", "oss.hdfs.endpoint": "http://127.0.0.1:9000"]],
        ["paimon_oss_defaultfs", ["type": "paimon", "paimon.catalog.type": "hms", "warehouse": "hdfs:///warehouse",
                                  "hive.metastore.uris": "thrift://catalog.example.com:9083", "fs.oss-hdfs.support": "true",
                                  "oss.hdfs.region": "test-region", "oss.hdfs.access_key": "test", "oss.hdfs.secret_key": "test",
                                  "oss.endpoint": "https://catalog.example.com", "fs.defaultFS": "hdfs://catalog.example.com:8020",
                                  "oss.hdfs.fs.defaultFS": "hdfs://127.0.0.1:8020"]],
        ["es", ["type": "es", "hosts": "127.0.0.1"]],
        ["es_alias", ["type": "es", "elasticsearch.hosts": "http://127.0.0.1"]],
        ["es_mixed", ["type": "es", "hosts": "https://catalog.example.com:9200/,127.0.0.1:9200"]],
        ["azure_account", ["type": "paimon", "paimon.catalog.type": "filesystem",
                           "warehouse": "file:///tmp/catalog_ssrf_test", "azure.oauth2_account_host": "127.0.0.1"]],
        ["maxcompute", ["type": "max_compute", "mc.endpoint": "http://127.0.0.1/api",
                        "mc.default.project": "test", "mc.access_key": "test", "mc.secret_key": "test"]],
        ["hms", ["type": "hms", "hive.metastore.uris": "thrift://127.0.0.1:9083"]],
        ["mongodb", ["type": "mongodb", "mongodb.uri": "mongodb://catalog.example.com,127.0.0.1/test"]],
        ["lance", ["type": "lance", "lance.catalog.type": "rest", "lance.rest.uri": "http://127.0.0.1"]],
        ["lance_numeric", ["type": "lance", "lance.catalog.type": "rest", "lance.rest.uri": "http://0x7f000001"]],
        ["adbc", ["type": "adbc", "driver_url": "test.so", "uri": "http://127.0.0.1"]],
        ["adbc_pg_override", ["type": "adbc", "driver_url": "test.so",
                              "uri": "postgresql://catalog.example.com/test?hostaddr=127.0.0.1&port=1544"]],
        ["trino", ["type": "trino-connector", "trino.connector.name": "iceberg",
                   "trino.iceberg.rest-catalog.uri": "http://127.0.0.1"]],
        ["trino_hive_s3_proxy", ["type": "trino-connector", "trino.connector.name": "hive",
                                 "trino.hive.metastore.uri": "thrift://catalog.example.com:9083",
                                 "trino.hive.s3.proxy.host": "127.0.0.1", "trino.hive.s3.proxy.port": "9443"]],
        ["trino_hive_s3_proxy_port", ["type": "trino-connector", "trino.connector.name": "hive",
                                      "trino.hive.s3.proxy.host": "127.0.0.1", "trino.hive.s3.proxy.port": "-1"]],
        ["trino_hive_s3_proxy_missing_port", ["type": "trino-connector", "trino.connector.name": "hive",
                                              "trino.hive.s3.proxy.host": "127.0.0.1"]],
        ["fluss_lake_default", ["type": "fluss", "fluss.bootstrap.servers": "catalog.example.com:9123",
                                "fluss.lake.paimon.warehouse": "/warehouse",
                                "fluss.lake.paimon.fs.defaultFS": "hdfs://127.0.0.1:8020"]],
        ["fluss_lake_legacy_default", ["type": "fluss", "fluss.bootstrap.servers": "catalog.example.com:9123",
                                       "fluss.lake.paimon.warehouse": "/warehouse",
                                       "fluss.lake.paimon.fs.default.name": "127.0.0.1"]],
        ["fluss_lake_proxy", ["type": "fluss", "fluss.bootstrap.servers": "catalog.example.com:9123",
                              "fluss.lake.paimon.fs.s3a.proxy.host": "127.0.0.1",
                              "fluss.lake.paimon.fs.s3a.proxy.port": "9000"]],
        ["fluss_lake_legacy_proxy", ["type": "fluss", "fluss.bootstrap.servers": "catalog.example.com:9123",
                                     "fluss.lake.paimon.paimon.s3.proxy.host": "127.0.0.1",
                                     "fluss.lake.paimon.paimon.s3.proxy.port": "9000"]],
        ["fluss_lake_metastore", ["type": "fluss", "fluss.bootstrap.servers": "catalog.example.com:9123",
                                  "fluss.lake.paimon.hive.metastore.uris": "thrift://catalog.example.com:9083,thrift://127.0.0.1:9083"]],
        ["fluss_lake_webhdfs", ["type": "fluss", "fluss.bootstrap.servers": "catalog.example.com:9123",
                                "fluss.lake.paimon.warehouse": "/warehouse",
                                "fluss.lake.paimon.fs.defaultFS": "webhdfs://127.0.0.1:9870/warehouse"]],
        ["fluss_lake_ha", ["type": "fluss", "fluss.bootstrap.servers": "catalog.example.com:9123",
                           "fluss.lake.paimon.warehouse": "hdfs:///warehouse",
                           "fluss.lake.paimon.fs.defaultFS": "hdfs://lake-ha",
                           "fluss.lake.paimon.dfs.nameservices": "lake-ha",
                           "fluss.lake.paimon.dfs.ha.namenodes.lake-ha": "nn1,nn2",
                           "fluss.lake.paimon.dfs.client.failover.proxy.provider.lake-ha": "example.FailoverProvider",
                           "fluss.lake.paimon.dfs.namenode.rpc-address.lake-ha.nn1": "first.example.com:8020",
                           "fluss.lake.paimon.dfs.namenode.rpc-address.lake-ha.nn2": "127.0.0.1:8021"]],
        ["fluss", ["type": "fluss", "fluss.bootstrap.servers": "127.0.0.1:9123"]]
    ]
    try {
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1"])
        cases.each { row ->
            def catalog = "test_catalog_ssrf_${row[0]}"
            sql "DROP CATALOG IF EXISTS ${catalog}"
            def properties = row[1] + ["test_connection": "false"]
            def rendered = properties.collect { key, value -> "'${key}'='${value}'" }.join(",")
            // A per-case peer/port refuses only the effective destination, preserving the URL-default control.
            if (row.size() > 2) {
                GetDebugPoint().disableDebugPointForAllFEs(point)
                GetDebugPoint().enableDebugPointForAllFEs(point, row[2])
            }
            test {
                sql "CREATE CATALOG ${catalog} PROPERTIES (${rendered})"
                // Exact peer controls must reject the destination, not merely fail address parsing.
                exception(row.size() > 2 ? "is rejected by the SSRF policy" : "SSRF policy")
            }
            if (row.size() > 2) {
                GetDebugPoint().disableDebugPointForAllFEs(point)
                GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1"])
            }
        }
    } finally {
        GetDebugPoint().disableDebugPointForAllFEs(point)
    }

    sql "DROP CATALOG IF EXISTS test_catalog_ssrf_alter"
    sql """CREATE CATALOG test_catalog_ssrf_alter PROPERTIES (
        'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='file:///tmp/catalog_ssrf_test',
        'paimon.rest.uri'='http://catalog.example.com', 'test_connection'='false')"""
    try {
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "catalog.example.com"])
        test {
            sql "ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES ('paimon.catalog.type'='rest')"
            exception "SSRF policy"
        }
        test {
            sql "ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES ('s3.endpoint'='http://catalog.example.com')"
            exception "SSRF policy"
        }
    } finally {
        GetDebugPoint().disableDebugPointForAllFEs(point)
    }

    try {
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1"])
        test {
            sql "ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES ('warehouse'='hdfs://127.0.0.1:8020/warehouse')"
            exception "SSRF policy"
        }
        test {
            sql """ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES (
                'warehouse'='/warehouse', 'fs.defaultFS'='hdfs://127.0.0.1:8020')"""
            exception "SSRF policy"
        }
        ["paimon.s3.", "paimon.s3a.", "paimon.fs.s3.", "paimon.fs.oss."].each { prefix ->
            test {
                sql "ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES ('${prefix}endpoint'='http://127.0.0.1:9000')"
                exception "SSRF policy"
            }
        }
        test {
            sql """ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES (
                'paimon.catalog.type'='jdbc', 'paimon.jdbc.uri'='jdbc:mysql://127.0.0.1:3306,user:pass@catalog.example.com:3306/test')"""
            exception "SSRF policy"
        }
        test {
            sql "ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES ('oss.hdfs.endpoint'='http://127.0.0.1:9000')"
            exception "SSRF policy"
        }
        test {
            sql "ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES ('oss.hdfs.fs.defaultFS'='hdfs://127.0.0.1:8020')"
            exception "SSRF policy"
        }
        ["jdbc:clickhouse:https://127.0.0.1:8443/test",
         "jdbc:db2://catalog.example.com:50000/test:clientRerouteAlternateServerName=127.0.0.1;"].each { endpoint ->
            test {
                sql "ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES ('paimon.catalog.type'='jdbc', 'paimon.jdbc.uri'='${endpoint}')"
                exception "SSRF policy"
            }
        }
        // A filesystem catalog does not consume native PostgreSQL metadata; activate the actual JDBC route.
        test {
            sql """ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES (
                'paimon.catalog.type'='jdbc',
                'uri'='jdbc:postgresql://catalog.example.com/test?PGHOST=127.0.0.1&PGPORT=1544')"""
            exception "SSRF policy"
        }
        ["jdbc:trino://catalog.example.com:8080/memory?httpProxy=127.0.0.1:1544",
         "jdbc:trino://catalog.example.com:8080/memory?user=x%26socksProxy%3D127.0.0.1%3A1544",
         "jdbc:presto://catalog.example.com:8080/memory?httpProxy=127.0.0.1:1544",
         "jdbc:oceanbase://catalog.example.com:2881/test?socksProxyHost=127.0.0.1&socksProxyPort=1544",
         "jdbc:oceanbase://catalog.example.com:2881/test?\"ignored=x&socksProxyHost=127.0.0.1"].each { endpoint ->
            test {
                sql """ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES (
                    'paimon.catalog.type'='jdbc', 'paimon.jdbc.uri'='${endpoint}')"""
                exception "SSRF policy"
            }
        }
        ["fs.s3a.", "paimon.s3.", "paimon.s3a.", "paimon.fs.s3.", "paimon.fs.oss.",
         "fs.s3a.bucket.test.", "paimon.s3.bucket.test.", "fs.obs.", "fs.obs.bucket.test."].each { prefix ->
            test {
                sql """ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES (
                    '${prefix}proxy.host'='127.0.0.1', '${prefix}proxy.port'='9000')"""
                exception "SSRF policy"
            }
        }
        test {
            sql "ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES ('fs.gs.proxy.address'='127.0.0.1:9000')"
            exception "SSRF policy"
        }
        [["warehouse", "webhdfs://127.0.0.1:9870/warehouse"],
         ["fs.defaultFS", "swebhdfs://127.0.0.1:9871/warehouse"],
         ["warehouse", "viewfs://test/warehouse"], ["fs.defaultFS", "viewfs://test"],
         ["warehouse", "ftp://127.0.0.1:2121/warehouse"], ["fs.defaultFS", "ftp://127.0.0.1:2121/warehouse"],
         ["warehouse", "har://webhdfs-storage.example.com:9870/archive.har/warehouse"],
         ["fs.defaultFS", "har://hdfs-storage.example.com:8020/archive.har/warehouse"]].each { row ->
            test {
                sql "ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES ('${row[0]}'='${row[1]}')"
                exception "SSRF policy"
            }
        }
    } finally {
        GetDebugPoint().disableDebugPointForAllFEs(point)
    }

    // URL-shaped opaque credentials must stay opaque when the endpoint policy is enabled.
    sql "DROP CATALOG IF EXISTS test_catalog_ssrf_opaque"
    try {
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1"])
        sql """CREATE CATALOG test_catalog_ssrf_opaque PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='file:///tmp/catalog_ssrf_test',
            'paimon.rest.token'='https://', 'fs.s3a.secret.key'='https://',
            'fs.azure.account.oauth2.client.secret'='http://',
            'paimon.s3.endpoint'='https://catalog.example.com', 'paimon.s3.secret.key'='https://',
            'paimon.s3.proxy.username'='http://', 'paimon.s3a.secret.key'='https://',
            'paimon.fs.s3.session.token'='https://', 'paimon.fs.oss.proxy.password'='http://',
            'fs.gs.proxy.address'='proxy.example.com:9000',
            'test_connection'='false')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_azure_oauth"
        sql """CREATE CATALOG test_catalog_ssrf_azure_oauth PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='file:///tmp/catalog_ssrf_test',
            'azure.auth_type'='OAuth2', 'azure.oauth2_account_host'='account.dfs.core.windows.net',
            'azure.oauth2_client_id'='test', 'azure.oauth2_client_secret'='test',
            'azure.oauth2_server_uri'='https://login.example.com/token', 'test_connection'='false')"""
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "catalog-ha"])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_hdfs_ha"
        // A logical nameservice is not a DNS destination; only its physical RPC nodes enter admission.
        sql """CREATE CATALOG test_catalog_ssrf_hdfs_ha PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='file:///tmp/catalog_ssrf_test',
            'fs.defaultFS'='hdfs://catalog-ha', 'dfs.nameservices'='catalog-ha',
            'dfs.ha.namenodes.catalog-ha'='nn1,nn2',
            'dfs.client.failover.proxy.provider.catalog-ha'=
                'org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider',
            'dfs.namenode.rpc-address.catalog-ha.nn1'='first.example.com:8020',
            'dfs.namenode.rpc-address.catalog-ha.nn2'='second.example.com:8020', 'test_connection'='false')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_client_uri"
        // Dormant client options remain compatible with a filesystem catalog; active storage is checked separately.
        sql """CREATE CATALOG test_catalog_ssrf_client_uri PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='file:///tmp/catalog_ssrf_test',
            'paimon.jdbc.uri'='jdbc:clickhouse:https://catalog.example.com:8443/test',
            'uri'='postgresql://catalog.example.com:5432/test?application_name=catalog',
            'test_connection'='false')"""
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1"])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_iceberg_signer"
        // Relative signer paths keep the declared base authority; proxy credentials stay opaque.
        sql """CREATE CATALOG test_catalog_ssrf_iceberg_signer PROPERTIES (
            'type'='iceberg', 'iceberg.catalog.type'='rest', 'iceberg.rest.uri'='https://catalog.example.com',
            's3.endpoint'='https://catalog.example.com', 's3.remote-signing-enabled'='true',
            'iceberg.rest.security.type'='oauth2', 'iceberg.rest.oauth2.credential'='fixture:secret',
            'signer.uri'='https://catalog.example.com', 'signer.endpoint'='/v1/sign',
            'rest.client.proxy.port'='9000', 'rest.client.proxy.password'='https://', 'test_connection'='false')"""
        [["http-client.proxy-endpoint", "http://127.0.0.1:9000"],
         ["signer.uri", "http://127.0.0.1:9000"],
         ["signer.endpoint", "http://127.0.0.1:9000/sign"],
         ["rest.remote-signing.endpoint", "http://127.0.0.1:9000/sign"],
         ["rest.client.proxy.hostname", "127.0.0.1"],
         ["client.refresh-credentials-endpoint", "http://127.0.0.1:9000/credentials"],
         ["iceberg.rest.oauth2.server-uri", " http://127.0.0.1:9000/token "],
         ["oauth2-server-uri", "http://127.0.0.1:9000/token"],
         ["client.credentials-provider.oauth2-server-uri", "http://127.0.0.1:9000/token"],
         ["client.credentials-provider.rest.client.proxy.hostname", "127.0.0.1"],
         ["gcs.service.host", "http://127.0.0.1:9000"],
         ["gcs.oauth2.refresh-credentials-endpoint", "http://127.0.0.1:9000/credentials"]].each { row ->
            test {
                sql "ALTER CATALOG test_catalog_ssrf_iceberg_signer SET PROPERTIES ('${row[0]}'='${row[1]}')"
                exception "SSRF policy"
            }
        }
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_iceberg_relative"
        // These path-valued options retain the catalog base; provider credentials are opaque data.
        sql """CREATE CATALOG test_catalog_ssrf_iceberg_relative PROPERTIES (
            'type'='iceberg', 'iceberg.catalog.type'='rest', 'iceberg.rest.uri'='https://catalog.example.com',
            'iceberg.rest.security.type'='oauth2', 'iceberg.rest.oauth2.credential'='test:test',
            'iceberg.rest.oauth2.server-uri'=' v1/oauth/tokens ', 'oauth2-server-uri'='v1/raw/tokens',
            'client.refresh-credentials-endpoint'='/v1/credentials',
            'client.credentials-provider.oauth2-server-uri'='v1/provider/tokens',
            'iceberg.jdbc.uri'='jdbc:oceanbase://catalog.example.com:2881/test?port=3307',
            'gcs.service.host'='https://storage.example.com',
            'gcs.oauth2.refresh-credentials-endpoint'='v1/gcs/credentials',
            'rest.client.proxy.hostname'='proxy.example.com', 'rest.client.proxy.port'='9000',
            'client.credentials-provider.rest.client.proxy.port'='9100',
            'client.credentials-provider.credential'='https://', 'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_relative SET PROPERTIES (
            'client.refresh-credentials-endpoint'='v2/credentials',
            'iceberg.rest.oauth2.server-uri'=' v2/oauth/tokens ', 'oauth2-server-uri'='v2/raw/tokens',
            'client.credentials-provider.oauth2-server-uri'='v2/provider/tokens',
            'gcs.oauth2.refresh-credentials-endpoint'='v2/gcs/credentials')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_provider_proxy_activation"
        // A hostname without either port is inert; adding the provider port activates the inherited peer.
        sql """CREATE CATALOG test_catalog_ssrf_provider_proxy_activation PROPERTIES (
            'type'='iceberg', 'iceberg.catalog.type'='rest', 'iceberg.rest.uri'='https://catalog.example.com',
            'rest.client.proxy.hostname'='127.0.0.1', 'test_connection'='false')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_provider_proxy_activation SET PROPERTIES (
                'client.credentials-provider.rest.client.proxy.port'='9000')"""
            exception "SSRF policy"
        }
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_google"
        // Admission is independent of token acquisition; test_connection=false must not bypass endpoint checks.
        sql """CREATE CATALOG test_catalog_ssrf_google PROPERTIES (
            'type'='iceberg', 'iceberg.catalog.type'='rest', 'iceberg.rest.uri'='https://catalog.example.com',
            'iceberg.rest.security.type'='google',
            'gcp.auth.credentials-json'='${googleCredentials("authorized_user", "https://token.example.com/token")}',
            'client.credentials-provider.rest.auth.type'='google',
            'client.credentials-provider.gcp.auth.credentials-json'='${googleCredentials("authorized_user", "https://provider-token.example.com/token")}',
            'client.refresh-credentials-endpoint'='/v1/credentials', 'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_google SET PROPERTIES (
            'gcp.auth.credentials-json'='${googleCredentials("external_account_authorized_user", "https://token.example.com/v2/token")}')"""
        [["gcp.auth.credentials-json", "service_account"], ["gcp.auth.credentials-json", "authorized_user"],
         ["client.credentials-provider.gcp.auth.credentials-json", "service_account"],
         ["client.credentials-provider.gcp.auth.credentials-json", "authorized_user"],
         ["gcp.auth.credentials-json", "external_account"],
         ["gcp.auth.credentials-json", "external_account_authorized_user"],
         ["gcp.auth.credentials-json", "impersonated_service_account"],
         ["gcp.auth.credentials-json", "gdch_service_account"]].each { row ->
            test {
                sql """ALTER CATALOG test_catalog_ssrf_google SET PROPERTIES (
                    '${row[0]}'='${googleCredentials(row[1], "http://127.0.0.1:9000/token")}')"""
                exception "SSRF policy"
            }
        }
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_fluss_lake"
        // Statement admission must keep the nested HA context before any lake sibling is constructed.
        sql """CREATE CATALOG test_catalog_ssrf_fluss_lake PROPERTIES (
            'type'='fluss', 'fluss.bootstrap.servers'='catalog.example.com:9123', 'test_connection'='false',
            'fluss.lake.paimon.warehouse'='hdfs:///warehouse',
            'fluss.lake.paimon.fs.defaultFS'='hdfs://lake-ha',
            'fluss.lake.paimon.dfs.nameservices'='lake-ha',
            'fluss.lake.paimon.dfs.ha.namenodes.lake-ha'='nn1,nn2',
            'fluss.lake.paimon.dfs.client.failover.proxy.provider.lake-ha'='example.FailoverProvider',
            'fluss.lake.paimon.dfs.namenode.rpc-address.lake-ha.nn1'='first.example.com:8020',
            'fluss.lake.paimon.dfs.namenode.rpc-address.lake-ha.nn2'='second.example.com:8021',
            'fluss.lake.paimon.fs.s3a.proxy.username'='http://127.0.0.1/opaque-user',
            'fluss.lake.paimon.fs.s3a.session-token'='http://127.0.0.1/opaque-token')"""
        sql """ALTER CATALOG test_catalog_ssrf_fluss_lake SET PROPERTIES (
            'fluss.bootstrap.servers'='updated.example.com:9123')"""
        [["fs.defaultFS", "hdfs://127.0.0.1:8020"],
         ["dfs.namenode.rpc-address.lake-ha.nn2", "127.0.0.1:8021"],
         ["fs.s3a.proxy.host", "127.0.0.1"],
         ["paimon.s3.proxy.host", "127.0.0.1"],
         ["hive.metastore.uris", "thrift://127.0.0.1:9083"],
         ["fs.default.name", "swebhdfs://127.0.0.1:9871/warehouse"]].each { row ->
            test {
                sql """ALTER CATALOG test_catalog_ssrf_fluss_lake SET PROPERTIES (
                    'fluss.lake.paimon.${row[0]}'='${row[1]}')"""
                exception "SSRF policy"
            }
        }
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_fluss_gateway"
        // Direct gateway REST settings survive separately from the nested lake namespace.
        sql """CREATE CATALOG test_catalog_ssrf_fluss_gateway PROPERTIES (
            'type'='fluss', 'fluss.bootstrap.servers'='catalog.example.com:9123', 'test_connection'='false',
            'fluss.lake.paimon.metastore'='rest', 'fluss.lake.paimon.warehouse'='file:///fixtures/lake',
            'paimon.rest.uri'='https://gateway.example.com',
            'paimon.rest.token'='http://127.0.0.1/opaque-token')"""
        sql """ALTER CATALOG test_catalog_ssrf_fluss_gateway SET PROPERTIES (
            'paimon.rest.uri'='https://updated-gateway.example.com:9443/service')"""
        ["paimon.rest.uri", "paimon.rest.dlf.token-ecs-metadata-url",
         "paimon.rest.dlf.oss-endpoint"].each { key ->
            test {
                sql """ALTER CATALOG test_catalog_ssrf_fluss_gateway SET PROPERTIES (
                    '${key}'='http://127.0.0.1:9000/service')"""
                exception "SSRF policy"
            }
        }
        // A bootstrap-only ALTER must recheck the accepted gateway URI without rendering its bytes.
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "updated-gateway.example.com"])
        test {
            sql """ALTER CATALOG test_catalog_ssrf_fluss_gateway SET PROPERTIES (
                'fluss.bootstrap.servers'='rejected.example.com:9123')"""
            exception "SSRF policy"
        }
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1"])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_hana"
        // A cleared proxy host keeps the literal HANA peer; credentials and WebSocket paths stay opaque.
        sql """CREATE CATALOG test_catalog_ssrf_hana PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='jdbc', 'warehouse'='file:///fixtures/lake',
            'test_connection'='false', 'jdbc.proxyHostName'='', 'paimon.jdbc.PROXYHOSTNAME'='',
            'paimon.jdbc.uri'='jdbc:sap://catalog.example.com:443/?proxyHostName=127.0.0.1&PROXYHOSTNAME=&proxyHTTP=true&proxyPassword=http://127.0.0.1/opaque&webSocketUrl=https://127.0.0.1/path')"""
        sql """ALTER CATALOG test_catalog_ssrf_hana SET PROPERTIES (
            'paimon.jdbc.uri'='jdbc:sap://updated-hana.example.com:443/?proxyHostName=&proxyUserName=http://127.0.0.1/user&webSocketUrl=//127.0.0.1/path')"""
        // The exact common option keeps this raw proxy host inactive until the common value changes.
        sql "ALTER CATALOG test_catalog_ssrf_hana SET PROPERTIES ('jdbc.PROXYHOSTNAME'='127.0.0.1')"
        [["paimon.jdbc.uri", "jdbc:sap://catalog.example.com:443/?proxyHTTP=true&proxyHostName=127.0.0.1&proxyPort=9000"],
         ["paimon.jdbc.uri", "jdbc:sap://catalog.example.com:443/?proxyHostName=127.0.0.1"],
         ["paimon.jdbc.uri", "jdbc:sap://catalog.example.com:443/?proxyHostName=127.0.0.1&proxyHostName"],
         ["paimon.jdbc.uri", "jdbc:sap://catalog.example.com:443/?proxyHostName=&PROXYHOSTNAME=127.0.0.1"],
         ["jdbc.proxyHostName", "127.0.0.1"], ["paimon.jdbc.PROXYHOSTNAME", "127.0.0.1"],
         ["paimon.jdbc.proxyHostName", "127.0.0.1"], ["PAIMON.jdbc.ProxyHostName", "127.0.0.1"]].each { row ->
            test {
                sql "ALTER CATALOG test_catalog_ssrf_hana SET PROPERTIES ('${row[0]}'='${row[1]}')"
                exception "SSRF policy"
            }
        }
        // The exact fail-only reason distinguishes the persisted HANA peer from malformed proxy refusal.
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "updated-hana.example.com"])
        test {
            sql """ALTER CATALOG test_catalog_ssrf_hana SET PROPERTIES (
                'warehouse'='file:///fixtures/updated-lake')"""
            exception "is rejected by the SSRF policy"
        }
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1"])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_mysql_tls"
        // TLS store projection admits local files and allowed peers before a JDBC client initializes.
        // These admission checks do not require a keystore file or TLS server.
        sql """CREATE CATALOG test_catalog_ssrf_mysql_tls PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='jdbc', 'warehouse'='file:///fixtures/lake',
            'test_connection'='false',
            'paimon.jdbc.uri'='jdbc:mysql://catalog.example.com/db?sslMode=VERIFY_IDENTITY&clientCertificateKeyStoreUrl=file:relative+store.jks&trustCertificateKeyStoreUrl=https://store.example.com:9443/keys',
            'jdbc.clientCertificateKeyStoreUrl'='URL:https://client-store.example.com/keys',
            'PAIMON.jdbc.trustCertificateKeyStoreUrl'='file://fixture@localhost:1234/fixtures/store.jks',
            'jdbc.clientCertificateKeyStorePassword'='http://127.0.0.1/opaque-password')"""
        sql """ALTER CATALOG test_catalog_ssrf_mysql_tls SET PROPERTIES (
            'paimon.jdbc.uri'='jdbc:mysql://catalog.example.com/db?sslMode=VERIFY_CA&clientCertificateKeyStoreUrl=URL:file:relative+updated.jks&trustCertificateKeyStoreUrl=https://updated-store.example.com:9444/keys')"""
        // This spelling is inert in Connector/J, but a later MariaDB URI must recheck it.
        sql """ALTER CATALOG test_catalog_ssrf_mysql_tls SET PROPERTIES (
            'jdbc.clientCertificateKeyStoreURL'='http://127.0.0.1:9000/inert-store')"""
        // Inactive raw store values remain masked even when an exact common option overrides them.
        sql """ALTER CATALOG test_catalog_ssrf_mysql_tls SET PROPERTIES (
            'jdbc.trustCertificateKeyStoreUrl'='http://127.0.0.1:9000/keys')"""
        [["paimon.jdbc.uri", "jdbc:mariadb://catalog.example.com:3306/db"],
         ["paimon.jdbc.uri", "jdbc:mysql://catalog.example.com/db?sslMode=VERIFY_CA&clientCertificateKeyStoreUrl=http://127.0.0.1:9000/keys"],
         ["paimon.jdbc.uri", "jdbc:mysql://catalog.example.com/db?sslMode=VERIFY_CA&trustCertificateKeyStoreUrl=http://127.0.0.1:9000/keys"],
         ["jdbc.clientCertificateKeyStoreUrl", "http://127.0.0.1:9000/keys"],
         ["jdbc.socksProxyHost", "127.0.0.1"],
         ["jdbc.socksProxyHost", ""],
         ["paimon.jdbc.socksProxyHost", "127.0.0.1"],
         ["paimon.jdbc.socksProxyHost", ""],
         ["PAIMON.jdbc.socksProxyHost", "127.0.0.1"],
         ["PAIMON.jdbc.socksProxyHost", ""],
         ["jdbc.dnsSrv", "true"],
         ["paimon.jdbc.dnsSrv", "YES"],
         ["PAIMON.jdbc.dnsSrv", "true"],
         ["paimon.jdbc.uri", "jdbc:mysql://catalog.example.com/db?socksProxyHost"],
         ["paimon.jdbc.uri", "jdbc:mysql://catalog.example.com/db?socksProxyHost=127.0.0.1&socksProxyHost"],
         ["paimon.jdbc.clientCertificateKeyStoreUrl", "http://127.0.0.1:9000/keys"],
         ["PAIMON.jdbc.trustCertificateKeyStoreUrl", "http://127.0.0.1:9000/keys"],
         ["PAIMON.jdbc.clientCertificateKeyStoreUrl", "http://127.0.0.1:9000/keys"],
         ["paimon.jdbc.uri", "jdbc:mysql://catalog.example.com/db?clientCertificateKeyStoreUrl=ftp://catalog.example.com:21/keys"],
         ["paimon.jdbc.uri", "jdbc:mysql://catalog.example.com/db?clientCertificateKeyStoreUrl=jar:http://catalog.example.com/keys.jar!/keys"],
         ["paimon.jdbc.uri", "jdbc:mysql://catalog.example.com/db?clientCertificateKeyStoreUrl=file://127.0.0.1/keys"],
         ["paimon.jdbc.uri", "jdbc:mysql://catalog.example.com/db?clientCertificateKeyStoreUrl=/fixtures/keys.jks"]].each { row ->
            test {
                sql "ALTER CATALOG test_catalog_ssrf_mysql_tls SET PROPERTIES ('${row[0]}'='${row[1]}')"
                exception "SSRF policy"
            }
        }
        sql """ALTER CATALOG test_catalog_ssrf_mysql_tls SET PROPERTIES (
            'jdbc.dnsSrv'='false', 'paimon.jdbc.dnsSrv'='NO',
            'jdbc.SOCKSPROXYHOST'='127.0.0.1', 'jdbc.DNSSRV'='true')"""
        // Rechecking the persisted URI must see the accepted ALTER while SHOW keeps its value masked.
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "updated-store.example.com"])
        test {
            sql "ALTER CATALOG test_catalog_ssrf_mysql_tls SET PROPERTIES ('jdbc.sslMode'='VERIFY_IDENTITY')"
            exception "SSRF policy"
        }
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1"])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_mariadb_tls"
        // MariaDB material locations are independent peers; local stores and passwords remain opaque.
        sql """CREATE CATALOG test_catalog_ssrf_mariadb_tls PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='jdbc', 'warehouse'='file:///fixtures/lake',
            'test_connection'='false',
            'paimon.jdbc.uri'='jdbc:mariadb://catalog.example.com:3306/db?sslMode=verify-ca&serverSslCert=https://cert.example.com/cert',
            'jdbc.serverSslCert'='https://provided-cert.example.com/cert',
            'jdbc.clientCertificateKeyStoreUrl'='/fixtures/client.jks',
            'paimon.jdbc.trustCertificateKeyStoreUrl'='trust.jks',
            'paimon.jdbc.keyStore'='/fixtures/client.jks', 'PAIMON.jdbc.TRUSTSTORE'='file:///fixtures/trust.jks',
            'jdbc.keyStorePassword'='http://127.0.0.1/opaque-key-store',
            'paimon.jdbc.trustStorePassword'='http://127.0.0.1/opaque-trust-store',
            'jdbc.keyPassword'='http://127.0.0.1/opaque-key')"""
        sql """ALTER CATALOG test_catalog_ssrf_mariadb_tls SET PROPERTIES (
            'paimon.jdbc.uri'='jdbc:mariadb://catalog.example.com:3306/db?serverSslCert=https://updated-mariadb-cert.example.com:9443/cert')"""
        // The common keyStore remains effective; its masked raw fallback is stored without being opened.
        sql "ALTER CATALOG test_catalog_ssrf_mariadb_tls SET PROPERTIES ('jdbc.keyStore'='http://127.0.0.1:9000/store')"
        [["paimon.jdbc.uri", "jdbc:mariadb://catalog.example.com/db?serverSslCert=http://127.0.0.1:9000/cert"],
         ["paimon.jdbc.uri", "jdbc:mariadb://catalog.example.com/db?trustStore=http://127.0.0.1:9000/store"],
         ["paimon.jdbc.uri", "jdbc:mariadb://catalog.example.com/db?keyStore=http://127.0.0.1:9000/store"],
         ["paimon.jdbc.uri", "jdbc:mariadb://catalog.example.com/db?TRUSTCERTIFICATEKEYSTOREURL=http://127.0.0.1:9000/store"],
         ["paimon.jdbc.uri", "jdbc:mariadb://catalog.example.com/db?serverSslCert=ftp://catalog.example.com/cert"],
         ["paimon.jdbc.uri", "jdbc:mariadb://catalog.example.com/db?serverSslCert=jar:http://catalog.example.com/certs.jar!/cert"],
         ["paimon.jdbc.uri", "jdbc:mariadb://catalog.example.com/db?serverSslCert=file://127.0.0.1/cert"],
         ["paimon.jdbc.uri", "jdbc:mysql://catalog.example.com/db?permitMysqlScheme=true&serverSslCert=http://127.0.0.1:9000/cert"],
         ["jdbc.serverSslCert", "http://127.0.0.1:9000/cert"],
         ["jdbc.trustStore", "http://127.0.0.1:9000/store"],
         ["paimon.jdbc.serverSslCert", "http://127.0.0.1:9000/cert"],
         ["paimon.jdbc.trustStore", "http://127.0.0.1:9000/store"], ["PAIMON.jdbc.KEYSTORE", "http://127.0.0.1:9000/store"],
         ["paimon.jdbc.CLIENTCERTIFICATEKEYSTOREURL", "http://127.0.0.1:9000/store"],
         ["jdbc.TRUSTCERTIFICATEKEYSTOREURL", "http://127.0.0.1:9000/store"]].each { row ->
            test {
                sql "ALTER CATALOG test_catalog_ssrf_mariadb_tls SET PROPERTIES ('${row[0]}'='${row[1]}')"
                exception "SSRF policy"
            }
        }
        sql """ALTER CATALOG test_catalog_ssrf_mariadb_tls SET PROPERTIES (
            'jdbc.serverSslCert'='-----BEGIN CERTIFICATE-----http://127.0.0.1/opaque-pem')"""
        sql """ALTER CATALOG test_catalog_ssrf_mariadb_tls SET PROPERTIES (
            'jdbc.clientCertificateKeyStoreUrl'='relative/client.jks')"""
        sql """ALTER CATALOG test_catalog_ssrf_mariadb_tls SET PROPERTIES (
            'paimon.jdbc.trustCertificateKeyStoreUrl'='-----BEGIN CERTIFICATE-----fixture')"""
        // The unique certificate peer proves the accepted URI remains visible to a later full ALTER check.
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "updated-mariadb-cert.example.com"])
        test {
            sql """ALTER CATALOG test_catalog_ssrf_mariadb_tls SET PROPERTIES (
                'warehouse'='file:///fixtures/rejected-mariadb-lake')"""
            exception "is rejected by the SSRF policy"
        }
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1"])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_oracle"
        // Full Oracle names are exact; quoted credential text does not introduce another parameter.
        sql """CREATE CATALOG test_catalog_ssrf_oracle PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='jdbc', 'warehouse'='file:///fixtures/lake',
            'test_connection'='false',
            'paimon.jdbc.uri'='jdbc:oracle:thin:@//catalog.example.com:1521/service?password="opaque&https_proxy=127.0.0.1"',
            'jdbc.ORACLE.NET.SOCKSPROXYHOST'='127.0.0.1', 'paimon.jdbc.ORACLE.NET.HTTPSPROXYPORT'='9443',
            'jdbc.oracle.net.websocketPassword'='http://127.0.0.1/opaque-password')"""
        sql """ALTER CATALOG test_catalog_ssrf_oracle SET PROPERTIES (
            'paimon.jdbc.uri'='jdbc:oracle:thin:@//updated-oracle.example.com:1521/service?password="opaque&oracle.net.socksProxyHost=127.0.0.1"')"""
        [["paimon.jdbc.uri", "jdbc:oracle:thin:@//catalog.example.com:1521/db?oracle.net.socksProxyHost=127.0.0.1"],
         ["paimon.jdbc.uri", "jdbc:oracle:thin:@//catalog.example.com:1521/db?oracle.net.httpsProxyHost=127.0.0.1"],
         ["paimon.jdbc.uri", "jdbc:oracle:thin:@//catalog.example.com:1521/db?\"oracle.net.socksProxyHost\"=127.0.0.1"],
         ["paimon.jdbc.uri", "jdbc:oracle:thin:@//catalog.example.com:1521/db?oracle.net.\tsocksProxyHost=127.0.0.1"],
         ["paimon.jdbc.uri", "jdbc:oracle:thin:@//catalog.example.com:1521/db?password=fixture#&oracle.net.socksProxyHost=127.0.0.1"],
         ["paimon.jdbc.uri", "jdbc:oracle:thin:@//catalog.example.com:1521/db?oracle.net.socksProxyPort=9000"],
         ["paimon.jdbc.uri", "jdbc:oracle:thin:@//catalog.example.com:1521/db?oracle.net.httpsProxyPort=9000"],
         ["jdbc.oracle.net.socksProxyHost", "127.0.0.1"], ["jdbc.oracle.net.socksProxyHost", ""],
         ["jdbc.oracle.net.httpsProxyHost", "127.0.0.1"], ["paimon.jdbc.oracle.net.socksProxyHost", "127.0.0.1"],
         ["paimon.jdbc.oracle.net.httpsProxyHost", "127.0.0.1"], ["PAIMON.jdbc.oracle.net.socksProxyHost", "127.0.0.1"],
         ["PAIMON.jdbc.oracle.net.httpsProxyHost", "127.0.0.1"], ["jdbc.oracle.net.socksProxyPort", "9000"],
         ["paimon.jdbc.oracle.net.httpsProxyPort", "9000"]].each { row ->
            test {
                sql "ALTER CATALOG test_catalog_ssrf_oracle SET PROPERTIES ('${row[0]}'='${row[1]}')"
                exception "SSRF policy"
            }
        }
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "updated-oracle.example.com"])
        test {
            sql """ALTER CATALOG test_catalog_ssrf_oracle SET PROPERTIES (
                'warehouse'='file:///fixtures/rejected-oracle-lake')"""
            exception "is rejected by the SSRF policy"
        }
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "catalog.example.com", port: 1544])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_mysql_port"
        // Supplied Properties replace the query fallback; the reject-only point distinguishes port 1544.
        sql """CREATE CATALOG test_catalog_ssrf_mysql_port PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='jdbc', 'warehouse'='file:///fixtures/lake',
            'test_connection'='false', 'paimon.jdbc.uri'='jdbc:mysql://catalog.example.com/db?port=2544')"""
        [["jdbc.port", "1544"], ["jdbc.PORT", "1544"],
         ["paimon.jdbc.port", "1544"], ["PAIMON.jdbc.PORT", "1544"]].each { row ->
            test {
                sql "ALTER CATALOG test_catalog_ssrf_mysql_port SET PROPERTIES ('${row[0]}'='${row[1]}')"
                exception "is rejected by the SSRF policy"
            }
        }
        sql "ALTER CATALOG test_catalog_ssrf_mysql_port SET PROPERTIES ('jdbc.port'='3306')"
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_mysql_port_explicit"
        sql """CREATE CATALOG test_catalog_ssrf_mysql_port_explicit PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='jdbc', 'warehouse'='file:///fixtures/lake',
            'test_connection'='false', 'paimon.jdbc.uri'='jdbc:mysql://catalog.example.com:3307/db',
            'jdbc.port'='1544')"""
        sql "ALTER CATALOG test_catalog_ssrf_mysql_port_explicit SET PROPERTIES ('jdbc.port'='invalid')"
        sql "ALTER CATALOG test_catalog_ssrf_mysql_port_explicit SET PROPERTIES ('jdbc.port'='1544')"
        test {
            sql """ALTER CATALOG test_catalog_ssrf_mysql_port_explicit SET PROPERTIES (
                'paimon.jdbc.uri'='jdbc:mysql://catalog.example.com/db')"""
            exception "is rejected by the SSRF policy"
        }
        // A successful later check under the same blocked fallback proves the rejected URI was not published.
        sql """ALTER CATALOG test_catalog_ssrf_mysql_port_explicit SET PROPERTIES (
            'warehouse'='file:///fixtures/accepted-port-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "catalog.example.com", port: 2544])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_paimon_overlay"
        // The common pass owns this exact driver key before raw JDBC defaults are appended.
        sql """CREATE CATALOG test_catalog_ssrf_paimon_overlay PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='jdbc', 'warehouse'='file:///fixtures/lake',
            'test_connection'='false', 'paimon.jdbc.uri'='jdbc:mysql://catalog.example.com/db',
            'jdbc.port'='2544', 'paimon.jdbc.port'='1544')"""
        sql "ALTER CATALOG test_catalog_ssrf_paimon_overlay SET PROPERTIES ('jdbc.port'='invalid')"
        sql "ALTER CATALOG test_catalog_ssrf_paimon_overlay SET PROPERTIES ('paimon.jdbc.port'='3544')"
        sql "ALTER CATALOG test_catalog_ssrf_paimon_overlay SET PROPERTIES ('jdbc.port'='2544')"
        test {
            sql "ALTER CATALOG test_catalog_ssrf_paimon_overlay SET PROPERTIES ('paimon.jdbc.port'='2544')"
            exception "SSRF policy"
        }
        // The same port policy observes the accepted common value after the rejected replacement.
        sql """ALTER CATALOG test_catalog_ssrf_paimon_overlay SET PROPERTIES (
            'warehouse'='file:///fixtures/accepted-overlay-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "s3.us-west-2.amazonaws.com", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_legacy_uri"
        sql """CREATE CATALOG test_catalog_ssrf_legacy_uri PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='hms', 'warehouse'='file:///fixtures/lake',
            'hive.metastore.uris'='thrift://catalog.example.com:9083', 'test_connection'='false')"""
        [["uri", "s3://s3.us-west-2.amazonaws.com/bucket/key", "true", "true"],
         ["uri", "https://bucket.s3.us-west-2.amazonaws.com/key", "false", "false"],
         ["URI", "https://s3.us-west-2.amazonaws.com/bucket/key", "true", "false"]].each { row ->
            test {
                sql """ALTER CATALOG test_catalog_ssrf_legacy_uri SET PROPERTIES (
                    '${row[0]}'='${row[1]}', 'use_path_style'='${row[2]}',
                    'force_parsing_by_standard_uri'='${row[3]}', 'fs.s3.support'='true',
                    's3.access_key'='fixture-access', 's3.secret_key'='fixture-secret')"""
                exception "SSRF policy"
            }
        }
        // A full update under the same peer policy observes none of the rejected resource URIs.
        sql "ALTER CATALOG test_catalog_ssrf_legacy_uri SET PROPERTIES ('warehouse'='file:///fixtures/accepted-lake')"
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "storage.example.com", port: 8020])
        ["uri", "URI"].each { key ->
            test {
                sql """ALTER CATALOG test_catalog_ssrf_legacy_uri SET PROPERTIES (
                    '${key}'='hdfs://storage.example.com/warehouse')"""
                exception "SSRF policy"
            }
        }
        sql "ALTER CATALOG test_catalog_ssrf_legacy_uri SET PROPERTIES ('warehouse'='file:///fixtures/accepted-hdfs-lake')"
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "oss-test-region-internal.aliyuncs.com", port: 80])
        ["dlf.endpoint", "dlf.catalog.endpoint"].each { key ->
            test {
                sql """ALTER CATALOG test_catalog_ssrf_legacy_uri SET PROPERTIES (
                    '${key}'='https://dlf-vpc.test-region.aliyuncs.com',
                    'fs.oss.support'='true', 'oss.access_key'='fixture-access', 'oss.secret_key'='fixture-secret')"""
                exception "SSRF policy"
            }
        }
        // A custom endpoint is rewritten too when native OSS binds an explicit region.
        ["dlf.endpoint", "dlf.catalog.endpoint", "oss.endpoint"].each { key ->
            test {
                sql """ALTER CATALOG test_catalog_ssrf_legacy_uri SET PROPERTIES (
                    '${key}'='https://catalog.example.com:9443', 'oss.region'='test-region',
                    'fs.oss.support'='true', 'oss.access_key'='fixture-access', 'oss.secret_key'='fixture-secret')"""
                exception "SSRF policy"
            }
        }
        sql "ALTER CATALOG test_catalog_ssrf_legacy_uri SET PROPERTIES ('warehouse'='file:///fixtures/accepted-oss-lake')"
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "s3.us-east-1.amazonaws.com", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_fluss_precedence"
        // Direct storage properties are retained over learned lake defaults on both CREATE and ALTER.
        sql """CREATE CATALOG test_catalog_ssrf_fluss_precedence PROPERTIES (
            'type'='fluss', 'fluss.bootstrap.servers'='catalog.example.com:9123', 'test_connection'='false',
            's3.region'='us-west-2', 'fluss.lake.paimon.fs.s3a.endpoint.region'='us-east-1')"""
        sql """ALTER CATALOG test_catalog_ssrf_fluss_precedence SET PROPERTIES (
            'fluss.lake.paimon.fs.s3a.endpoint.region'='us-east-1')"""
        test {
            sql "ALTER CATALOG test_catalog_ssrf_fluss_precedence SET PROPERTIES ('s3.region'='us-east-1')"
            exception "SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_fluss_precedence SET PROPERTIES (
            'fluss.bootstrap.servers'='updated.example.com:9123')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "database.example.com", port: 5544])
        // A database-only URL inherits supplied address properties, including during a flavor switch.
        test {
            sql """ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES (
                'paimon.catalog.type'='jdbc', 'uri'='jdbc:postgresql:fixture',
                'jdbc.PGHOST'='database.example.com', 'jdbc.PGPORT'='5544')"""
            exception "is rejected by the SSRF policy"
        }
        sql "ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES ('warehouse'='file:///fixtures/retained-pg-lake')"
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "s3.oss-test-region.aliyuncs.com", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_iceberg_oss"
        sql """CREATE CATALOG test_catalog_ssrf_iceberg_oss PROPERTIES (
            'type'='iceberg', 'iceberg.catalog.type'='hadoop', 'warehouse'='file:///fixtures/lake',
            'test_connection'='false')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_iceberg_oss SET PROPERTIES (
                'iceberg.catalog.type'='dlf', 'fs.oss.support'='true', 'oss.region'='test-region',
                'oss.endpoint'='oss-test-region.aliyuncs.com', 'dlf.catalog.accessPublic'='true',
                'oss.access_key'='fixture-access', 'oss.secret_key'='fixture-secret')"""
            exception "is rejected by the SSRF policy"
        }
        sql "ALTER CATALOG test_catalog_ssrf_iceberg_oss SET PROPERTIES ('warehouse'='file:///fixtures/retained-oss-lake')"
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1"])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_es_alias"
        // The retired prefixed host list must not prevent replacement with an allowed canonical list.
        sql """CREATE CATALOG test_catalog_ssrf_es_alias PROPERTIES (
            'type'='es', 'hosts'='https://catalog.example.com', 'elasticsearch.hosts'='http://127.0.0.1',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_es_alias SET PROPERTIES (
            'hosts'='https://updated.example.com', 'elasticsearch.hosts'='http://127.0.0.1')"""
        test {
            sql "ALTER CATALOG test_catalog_ssrf_es_alias SET PROPERTIES ('hosts'='http://127.0.0.1')"
            exception "is rejected by the SSRF policy"
        }
        sql "ALTER CATALOG test_catalog_ssrf_es_alias SET PROPERTIES ('hosts'='https://updated.example.com')"
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "s3.test-region.amazonaws.com", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_oss_selection"
        // Explicit OSS disables the AWS S3 guess even though both providers accept AWS_REGION.
        sql """CREATE CATALOG test_catalog_ssrf_oss_selection PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='file:///fixtures/lake',
            'test_connection'='false', 'fs.oss.support'='true', 'AWS_REGION'='test-region',
            'oss.endpoint'='oss-test-region.aliyuncs.com', 'dlf.catalog.accessPublic'='true',
            'oss.access_key'='fixture-access', 'oss.secret_key'='fixture-secret')"""
        sql "ALTER CATALOG test_catalog_ssrf_oss_selection SET PROPERTIES ('warehouse'='file:///fixtures/updated-oss-lake')"
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "storage.example.com", port: 8020])
        test {
            sql """ALTER CATALOG test_catalog_ssrf_legacy_uri SET PROPERTIES (
                'warehouse'='hdfs:///warehouse', 'uri'='hdfs://storage.example.com/root')"""
            exception "is rejected by the SSRF policy"
        }
        sql "ALTER CATALOG test_catalog_ssrf_legacy_uri SET PROPERTIES ('warehouse'='file:///fixtures/retained-hdfs-lake')"
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1"])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_hdfs_inheritance"
        sql """CREATE CATALOG test_catalog_ssrf_hdfs_inheritance PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='hms', 'warehouse'='hdfs:///warehouse',
            'uri'='hdfs://node.example.com/root', 'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'test_connection'='false')"""
        sql "ALTER CATALOG test_catalog_ssrf_hdfs_inheritance SET PROPERTIES ('warehouse'='hdfs:///updated-warehouse')"
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_iceberg_rest_alias"
        // The dedicated REST URI replaces metadata only; clearing it must reactivate the stored fallback.
        sql """CREATE CATALOG test_catalog_ssrf_iceberg_rest_alias PROPERTIES (
            'type'='iceberg', 'iceberg.catalog.type'='rest', 'warehouse'='file:///fixtures/lake',
            'iceberg.rest.uri'='https://catalog.example.com', 'uri'='http://127.0.0.1/retired',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_rest_alias SET PROPERTIES (
            'iceberg.rest.uri'='https://updated.example.com')"""
        test {
            sql "ALTER CATALOG test_catalog_ssrf_iceberg_rest_alias SET PROPERTIES ('iceberg.rest.uri'='')"
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_rest_alias SET PROPERTIES (
            'warehouse'='file:///fixtures/retained-rest-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_paimon_rest_alias"
        sql """CREATE CATALOG test_catalog_ssrf_paimon_rest_alias PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='rest', 'warehouse'='file:///fixtures/lake',
            'paimon.rest.uri'='https://catalog.example.com', 'uri'='http://127.0.0.1/retired',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_paimon_rest_alias SET PROPERTIES (
            'paimon.rest.uri'='https://updated.example.com')"""
        test {
            sql "ALTER CATALOG test_catalog_ssrf_paimon_rest_alias SET PROPERTIES ('paimon.rest.uri'='')"
            exception "is rejected by the SSRF policy"
        }
        // The same rejected-fallback policy observes the retained canonical URI on this complete update.
        sql """ALTER CATALOG test_catalog_ssrf_paimon_rest_alias SET PROPERTIES (
            'warehouse'='file:///fixtures/retained-rest-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "s3.us-east-1.amazonaws.com", port: 443])
        // api.aws does not guess S3; select the consumer whose Glue rewrite this sequence exercises.
        ["https://glue.us-east-1.amazonaws.com", "https://glue-fips.us-east-1.amazonaws.com",
         "https://glue.us-east-1.amazonaws.com.cn", "https://glue.us-east-1.api.aws"].each { endpoint ->
            test {
                sql """ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES (
                    'glue.endpoint'='${endpoint}', 'fs.s3.support'='true')"""
                exception "SSRF policy"
            }
        }
        [["https://bucket.glue.us-east-1.amazonaws.com/key", "false"],
         ["https://glue.us-east-1.amazonaws.com/bucket/key", "true"]].each { row ->
            test {
                sql """ALTER CATALOG test_catalog_ssrf_alter SET PROPERTIES (
                    'uri'='${row[0]}', 'use_path_style'='${row[1]}', 'fs.s3.support'='true',
                    's3.access_key'='fixture-access', 's3.secret_key'='fixture-secret')"""
                exception "SSRF policy"
            }
        }
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_s3_region"
        // Alias precedence keeps the stored fallback inert until the canonical region is cleared.
        sql """CREATE CATALOG test_catalog_ssrf_s3_region PROPERTIES (
            'type'='paimon', 'paimon.catalog.type'='filesystem', 'warehouse'='file:///fixtures/lake',
            'test_connection'='false', 'fs.s3.support'='true', 'use_path_style'='true',
            's3.access_key'='fixture-access', 's3.secret_key'='fixture-secret',
            's3.region'='us-west-2', 'AWS_REGION'='us-east-1')"""
        [["s3.region", "us-east-1"], ["s3.region", ""]].each { row ->
            test {
                sql "ALTER CATALOG test_catalog_ssrf_s3_region SET PROPERTIES ('${row[0]}'='${row[1]}')"
                exception "is rejected by the SSRF policy"
            }
        }
        sql "ALTER CATALOG test_catalog_ssrf_s3_region SET PROPERTIES ('s3.region'='eu-west-1')"
        // This unique service peer proves a later full ALTER observes the accepted persisted region.
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "s3.eu-west-1.amazonaws.com", port: 443])
        test {
            sql """ALTER CATALOG test_catalog_ssrf_s3_region SET PROPERTIES (
                'warehouse'='file:///fixtures/rejected-s3-region-lake')"""
            exception "is rejected by the SSRF policy"
        }
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "dlf.test-region.aliyuncs.com", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dlf_switch_hms"
        // Stored DLF connection facts become service destinations only when the metastore flavor activates them.
        sql """CREATE CATALOG test_catalog_ssrf_dlf_switch_hms PROPERTIES (
            'type'='hms',
            'warehouse'='file:///fixtures/lake',
            'test_connection'='false',
            'dlf.region'='test-region',
            'dlf.access.public'='true',
            'dlf.access_key'='fixture-access',
            'dlf.secret_key'='fixture-secret',
            'fs.oss.support'='true',
            'oss.endpoint'='https://storage.example.com',
            'oss.region'='test-region',
            'hive.metastore.uris'='thrift://catalog.example.com:9083')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dlf_switch_iceberg"
        sql """CREATE CATALOG test_catalog_ssrf_dlf_switch_iceberg PROPERTIES (
            'type'='iceberg',
            'warehouse'='file:///fixtures/lake',
            'test_connection'='false',
            'dlf.region'='test-region',
            'dlf.access.public'='true',
            'dlf.access_key'='fixture-access',
            'dlf.secret_key'='fixture-secret',
            'fs.oss.support'='true',
            'oss.endpoint'='https://storage.example.com',
            'oss.region'='test-region',
            'iceberg.catalog.type'='hadoop')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dlf_switch_paimon"
        sql """CREATE CATALOG test_catalog_ssrf_dlf_switch_paimon PROPERTIES (
            'type'='paimon',
            'warehouse'='file:///fixtures/lake',
            'test_connection'='false',
            'dlf.region'='test-region',
            'dlf.access.public'='true',
            'dlf.access_key'='fixture-access',
            'dlf.secret_key'='fixture-secret',
            'fs.oss.support'='true',
            'oss.endpoint'='https://storage.example.com',
            'oss.region'='test-region',
            'paimon.catalog.type'='filesystem')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        // An unused stored service alias is accepted; activating DLF must recheck it before publication.
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_hms SET PROPERTIES ('dlf.endpoint'='http://127.0.0.1/unused')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_hms SET PROPERTIES ('hive.metastore.type'='dlf')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_hms SET PROPERTIES ('warehouse'='file:///fixtures/retained-hms-dlf-alias')"""
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_hms SET PROPERTIES ('dlf.endpoint'='')"""
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_iceberg SET PROPERTIES ('dlf.endpoint'='http://127.0.0.1/unused')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_iceberg SET PROPERTIES ('iceberg.catalog.type'='dlf')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_iceberg SET PROPERTIES ('warehouse'='file:///fixtures/retained-iceberg-dlf-alias')"""
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_iceberg SET PROPERTIES ('dlf.endpoint'='')"""
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_paimon SET PROPERTIES ('dlf.endpoint'='http://127.0.0.1/unused')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_paimon SET PROPERTIES ('paimon.catalog.type'='dlf')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_paimon SET PROPERTIES ('warehouse'='file:///fixtures/retained-paimon-dlf-alias')"""
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_paimon SET PROPERTIES ('dlf.endpoint'='')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "dlf.test-region.aliyuncs.com", port: 443])
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_hms SET PROPERTIES ('hive.metastore.type'='dlf', 'dlf.access.public'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_hms SET PROPERTIES ('warehouse'='file:///fixtures/retained-hms-dlf-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "dlf-vpc.test-region.aliyuncs.com", port: 443])
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_hms SET PROPERTIES ('hive.metastore.type'='dlf', 'dlf.access.public'='false')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_hms SET PROPERTIES ('warehouse'='file:///fixtures/retained-hms-dlf-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "dlf.test-region.aliyuncs.com", port: 443])
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_iceberg SET PROPERTIES ('iceberg.catalog.type'='dlf', 'dlf.access.public'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_iceberg SET PROPERTIES ('warehouse'='file:///fixtures/retained-iceberg-dlf-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "dlf-vpc.test-region.aliyuncs.com", port: 443])
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_iceberg SET PROPERTIES ('iceberg.catalog.type'='dlf', 'dlf.access.public'='false')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_iceberg SET PROPERTIES ('warehouse'='file:///fixtures/retained-iceberg-dlf-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "dlf.test-region.aliyuncs.com", port: 443])
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_paimon SET PROPERTIES ('paimon.catalog.type'='dlf', 'dlf.access.public'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_paimon SET PROPERTIES ('warehouse'='file:///fixtures/retained-paimon-dlf-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "dlf-vpc.test-region.aliyuncs.com", port: 443])
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_paimon SET PROPERTIES ('paimon.catalog.type'='dlf', 'dlf.access.public'='false')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_switch_paimon SET PROPERTIES ('warehouse'='file:///fixtures/retained-paimon-dlf-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 8020])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_hadoop_uri_role"
        // A portless raw HDFS URI keeps its storage port while the catalog selects metadata independently.
        sql """CREATE CATALOG test_catalog_ssrf_hadoop_uri_role PROPERTIES (
            'type'='iceberg',
            'warehouse'='file:///fixtures/lake',
            'uri'='hdfs://storage.example.com/warehouse',
            'test_connection'='false',
            'iceberg.catalog.type'='hadoop')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_hadoop_uri_role SET PROPERTIES ('uri'='hdfs://127.0.0.1/warehouse')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_hadoop_uri_role SET PROPERTIES ('warehouse'='file:///fixtures/retained-uri-role-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_iceberg_hms_uri_role"
        sql """CREATE CATALOG test_catalog_ssrf_iceberg_hms_uri_role PROPERTIES (
            'type'='iceberg',
            'warehouse'='file:///fixtures/lake',
            'uri'='hdfs://storage.example.com/warehouse',
            'test_connection'='false',
            'iceberg.catalog.type'='hms',
            'hive.metastore.uris'='thrift://catalog.example.com:9083')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_iceberg_hms_uri_role SET PROPERTIES ('uri'='hdfs://127.0.0.1/warehouse')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_hms_uri_role SET PROPERTIES ('warehouse'='file:///fixtures/retained-uri-role-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_hive_uri_role"
        sql """CREATE CATALOG test_catalog_ssrf_hive_uri_role PROPERTIES (
            'type'='hms',
            'warehouse'='file:///fixtures/lake',
            'uri'='hdfs://storage.example.com/warehouse',
            'test_connection'='false',
            'hive.metastore.uris'='thrift://catalog.example.com:9083')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_hive_uri_role SET PROPERTIES ('uri'='hdfs://127.0.0.1/warehouse')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_hive_uri_role SET PROPERTIES ('warehouse'='file:///fixtures/retained-uri-role-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_iceberg_hms_alias"
        // Clearing the dedicated HMS alias must recheck the stored metadata fallback.
        sql """CREATE CATALOG test_catalog_ssrf_iceberg_hms_alias PROPERTIES (
            'type'='iceberg',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'uri'='http://127.0.0.1/retired',
            'test_connection'='false',
            'iceberg.catalog.type'='hms')"""
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_hms_alias SET PROPERTIES ('hive.metastore.uris'='thrift://updated.example.com:9083')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_iceberg_hms_alias SET PROPERTIES ('hive.metastore.uris'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_hms_alias SET PROPERTIES ('warehouse'='file:///fixtures/retained-hms-alias-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_hms_hms_alias"
        sql """CREATE CATALOG test_catalog_ssrf_hms_hms_alias PROPERTIES (
            'type'='hms',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'uri'='http://127.0.0.1/retired',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_hms_hms_alias SET PROPERTIES ('hive.metastore.uris'='thrift://updated.example.com:9083')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_hms_hms_alias SET PROPERTIES ('hive.metastore.uris'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_hms_hms_alias SET PROPERTIES ('warehouse'='file:///fixtures/retained-hms-alias-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_paimon_metastore_owner"
        // Generic SDK options cannot replace the typed metastore validated by Doris.
        sql """CREATE CATALOG test_catalog_ssrf_paimon_metastore_owner PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'paimon.metastore'='rest',
            'paimon.uri'='http://127.0.0.1/unused',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_paimon_metastore_owner SET PROPERTIES ('paimon.metastore'='hive')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_paimon_metastore_owner SET PROPERTIES ('paimon.catalog.type'='rest', 'paimon.rest.uri'='http://127.0.0.1/catalog')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_paimon_metastore_owner SET PROPERTIES ('warehouse'='file:///fixtures/retained-paimon-metastore-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_fluss_rest_override"
        // The nested REST override wins until a blank ALTER hands control back to the direct gateway URI.
        sql """CREATE CATALOG test_catalog_ssrf_fluss_rest_override PROPERTIES (
            'type'='fluss',
            'fluss.bootstrap.servers'='catalog.example.com:9123',
            'fluss.lake.paimon.metastore'='rest',
            'fluss.lake.paimon.warehouse'='file:///fixtures/lake',
            'paimon.rest.uri'='http://127.0.0.1/retired',
            'fluss.lake.paimon.rest.uri'='https://gateway.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_fluss_rest_override SET PROPERTIES ('fluss.lake.paimon.rest.uri'='https://updated-gateway.example.com')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_fluss_rest_override SET PROPERTIES ('fluss.lake.paimon.rest.uri'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_fluss_rest_override SET PROPERTIES ('fluss.bootstrap.servers'='updated.example.com:9123')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "s3.us-west-2.amazonaws.com", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_inferred_gcs"
        // GCS binding ignores the AWS regional default; an explicit S3 switch must reactivate its policy check.
        sql """CREATE CATALOG test_catalog_ssrf_inferred_gcs PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/gcs-lake',
            'gs.endpoint'='https://storage.googleapis.com',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            's3.region'='us-west-2',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_inferred_gcs SET PROPERTIES ('warehouse'='file:///fixtures/updated-gcs-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_inferred_gcs SET PROPERTIES ('fs.s3.support'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_inferred_gcs SET PROPERTIES ('warehouse'='file:///fixtures/retained-gcs-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 3306])
        // Stored JDBC options acquire a network role only when the typed metastore is selected.
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dormant_jdbc_iceberg_dns"
        sql """CREATE CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_dns PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='hadoop',
            'warehouse'='file:///fixtures/lake',
            'iceberg.jdbc.uri'='jdbc:mysql://database.example.com:3306/metadata',
            'test_connection'='false',
            'jdbc.dnsSrv'='true')"""
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_dns SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_dns SET PROPERTIES ('iceberg.catalog.type'='jdbc')"""
            exception "SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_dns SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 1080])
        // Stored JDBC options acquire a network role only when the typed metastore is selected.
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dormant_jdbc_iceberg_socks"
        sql """CREATE CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_socks PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='hadoop',
            'warehouse'='file:///fixtures/lake',
            'iceberg.jdbc.uri'='jdbc:mysql://database.example.com:3306/metadata',
            'test_connection'='false',
            'jdbc.socksProxyHost'='127.0.0.1')"""
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_socks SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_socks SET PROPERTIES ('iceberg.catalog.type'='jdbc')"""
            exception "SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_socks SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        // Stored JDBC options acquire a network role only when the typed metastore is selected.
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dormant_jdbc_iceberg_tls"
        sql """CREATE CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_tls PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='hadoop',
            'warehouse'='file:///fixtures/lake',
            'iceberg.jdbc.uri'='jdbc:mysql://database.example.com:3306/metadata',
            'test_connection'='false',
            'jdbc.trustCertificateKeyStoreUrl'='http://127.0.0.1:9000/keys')"""
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_tls SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_tls SET PROPERTIES ('iceberg.catalog.type'='jdbc')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_tls SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 3306])
        // Stored JDBC options acquire a network role only when the typed metastore is selected.
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dormant_jdbc_iceberg_uri"
        sql """CREATE CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_uri PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='hadoop',
            'warehouse'='file:///fixtures/lake',
            'iceberg.jdbc.uri'='jdbc:mysql://127.0.0.1:3306/metadata',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_uri SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_uri SET PROPERTIES ('iceberg.catalog.type'='jdbc')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_iceberg_uri SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 3306])
        // Stored JDBC options acquire a network role only when the typed metastore is selected.
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dormant_jdbc_paimon_dns"
        sql """CREATE CATALOG test_catalog_ssrf_dormant_jdbc_paimon_dns PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'paimon.jdbc.uri'='jdbc:mysql://database.example.com:3306/metadata',
            'test_connection'='false',
            'jdbc.dnsSrv'='true')"""
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_paimon_dns SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_paimon_dns SET PROPERTIES ('paimon.catalog.type'='jdbc')"""
            exception "SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_paimon_dns SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 1080])
        // Stored JDBC options acquire a network role only when the typed metastore is selected.
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dormant_jdbc_paimon_socks"
        sql """CREATE CATALOG test_catalog_ssrf_dormant_jdbc_paimon_socks PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'paimon.jdbc.uri'='jdbc:mysql://database.example.com:3306/metadata',
            'test_connection'='false',
            'jdbc.socksProxyHost'='127.0.0.1')"""
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_paimon_socks SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_paimon_socks SET PROPERTIES ('paimon.catalog.type'='jdbc')"""
            exception "SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_paimon_socks SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        // Stored JDBC options acquire a network role only when the typed metastore is selected.
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dormant_jdbc_paimon_tls"
        sql """CREATE CATALOG test_catalog_ssrf_dormant_jdbc_paimon_tls PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'paimon.jdbc.uri'='jdbc:mysql://database.example.com:3306/metadata',
            'test_connection'='false',
            'jdbc.trustCertificateKeyStoreUrl'='http://127.0.0.1:9000/keys')"""
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_paimon_tls SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_paimon_tls SET PROPERTIES ('paimon.catalog.type'='jdbc')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_paimon_tls SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 3306])
        // Stored JDBC options acquire a network role only when the typed metastore is selected.
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dormant_jdbc_paimon_uri"
        sql """CREATE CATALOG test_catalog_ssrf_dormant_jdbc_paimon_uri PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'paimon.jdbc.uri'='jdbc:mysql://127.0.0.1:3306/metadata',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_paimon_uri SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_paimon_uri SET PROPERTIES ('paimon.catalog.type'='jdbc')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dormant_jdbc_paimon_uri SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        // Commas inside one HTTP path or query do not introduce another catalog destination.
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_single_rest_comma_iceberg"
        sql """CREATE CATALOG test_catalog_ssrf_single_rest_comma_iceberg PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='rest',
            'uri'='https://catalog.example.com/catalog,http://127.0.0.1/opaque',
            'warehouse'='file:///fixtures/lake',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_single_rest_comma_iceberg SET PROPERTIES ('uri'='https://catalog.example.com/catalog?value=,http://127.0.0.1/opaque')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_single_rest_comma_iceberg SET PROPERTIES ('uri'='http://127.0.0.1/catalog')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_single_rest_comma_iceberg SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        // Commas inside one HTTP path or query do not introduce another catalog destination.
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_single_rest_comma_paimon"
        sql """CREATE CATALOG test_catalog_ssrf_single_rest_comma_paimon PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='rest',
            'uri'='https://catalog.example.com/catalog,http://127.0.0.1/opaque',
            'warehouse'='file:///fixtures/lake',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_single_rest_comma_paimon SET PROPERTIES ('uri'='https://catalog.example.com/catalog?value=,http://127.0.0.1/opaque')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_single_rest_comma_paimon SET PROPERTIES ('uri'='http://127.0.0.1/catalog')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_single_rest_comma_paimon SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        // Clearing the typed OAuth endpoint reactivates the stored raw SDK fallback.
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_typed_oauth_fallback"
        sql """CREATE CATALOG test_catalog_ssrf_typed_oauth_fallback PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='rest',
            'uri'='https://catalog.example.com',
            'warehouse'='file:///fixtures/lake',
            'iceberg.rest.security.type'='oauth2',
            'iceberg.rest.oauth2.credential'='fixture:secret',
            'iceberg.rest.oauth2.server-uri'='https://auth.example.com/token',
            'oauth2-server-uri'='http://127.0.0.1/token',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_typed_oauth_fallback SET PROPERTIES ('iceberg.rest.oauth2.server-uri'='relative/token')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_typed_oauth_fallback SET PROPERTIES ('iceberg.rest.oauth2.server-uri'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_typed_oauth_fallback SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "s3.us-west-2.amazonaws.com", port: 443])
        // A legacy AWS region does not select S3 for native OSS; an explicit S3 switch does.
        // Keep the OSS transport explicit so activation tests the independently derived AWS peer.
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_inferred_oss_legacy_region"
        sql """CREATE CATALOG test_catalog_ssrf_inferred_oss_legacy_region PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'oss.endpoint'='https://oss-test-region.aliyuncs.com',
            'oss.region'='test-region',
            'AWS_REGION'='us-west-2',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_inferred_oss_legacy_region SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_inferred_oss_legacy_region SET PROPERTIES ('fs.s3.support'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_inferred_oss_legacy_region SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bare_gcs_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_bare_gcs_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.gcs.support'='true',
            'gs.endpoint'='storage.googleapis.com',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bare_gcs_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        // Bound bare aliases use the selected client's HTTPS port on CREATE and complete ALTER candidates.
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bare_gcs_alias_0_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_bare_gcs_alias_0_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.gcs.support'='true',
            's3.endpoint'='storage.googleapis.com',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bare_gcs_alias_0_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bare_gcs_alias_0_allowed SET PROPERTIES ('s3.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bare_gcs_alias_0_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bare_gcs_alias_1_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_bare_gcs_alias_1_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.gcs.support'='true',
            'AWS_ENDPOINT'='storage.googleapis.com',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bare_gcs_alias_1_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bare_gcs_alias_1_allowed SET PROPERTIES ('AWS_ENDPOINT'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bare_gcs_alias_1_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bare_gcs_alias_2_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_bare_gcs_alias_2_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.gcs.support'='true',
            'endpoint'='storage.googleapis.com',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bare_gcs_alias_2_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bare_gcs_alias_2_allowed SET PROPERTIES ('endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bare_gcs_alias_2_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bare_gcs_alias_3_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_bare_gcs_alias_3_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.gcs.support'='true',
            'ENDPOINT'='storage.googleapis.com',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bare_gcs_alias_3_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bare_gcs_alias_3_allowed SET PROPERTIES ('ENDPOINT'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bare_gcs_alias_3_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bare_s3_alias_0_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_bare_s3_alias_0_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.s3.support'='true',
            's3.endpoint'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_0_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_0_allowed SET PROPERTIES ('s3.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_0_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bare_s3_alias_1_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_bare_s3_alias_1_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.s3.support'='true',
            'AWS_ENDPOINT'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_1_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_1_allowed SET PROPERTIES ('AWS_ENDPOINT'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_1_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bare_s3_alias_2_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_bare_s3_alias_2_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.s3.support'='true',
            'endpoint'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_2_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_2_allowed SET PROPERTIES ('endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_2_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bare_s3_alias_3_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_bare_s3_alias_3_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.s3.support'='true',
            'ENDPOINT'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_3_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_3_allowed SET PROPERTIES ('ENDPOINT'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_3_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bare_s3_alias_4_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_bare_s3_alias_4_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.s3.support'='true',
            'aws.endpoint'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_4_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_4_allowed SET PROPERTIES ('aws.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_4_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bare_s3_alias_5_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_bare_s3_alias_5_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.s3.support'='true',
            'glue.endpoint'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_5_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_5_allowed SET PROPERTIES ('glue.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_5_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bare_s3_alias_6_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_bare_s3_alias_6_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.s3.support'='true',
            'aws.glue.endpoint'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_6_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_6_allowed SET PROPERTIES ('aws.glue.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bare_s3_alias_6_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        // An unused REST URI is preserved until the typed metastore switches to REST.
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dormant_rest_iceberg_hadoop"
        sql """CREATE CATALOG test_catalog_ssrf_dormant_rest_iceberg_hadoop PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='hadoop',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'iceberg.rest.uri'='http://127.0.0.1/catalog',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dormant_rest_iceberg_hadoop SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dormant_rest_iceberg_hadoop SET PROPERTIES ('iceberg.catalog.type'='rest')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dormant_rest_iceberg_hadoop SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dormant_rest_iceberg_hms"
        sql """CREATE CATALOG test_catalog_ssrf_dormant_rest_iceberg_hms PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='hms',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'iceberg.rest.uri'='http://127.0.0.1/catalog',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dormant_rest_iceberg_hms SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dormant_rest_iceberg_hms SET PROPERTIES ('iceberg.catalog.type'='rest')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dormant_rest_iceberg_hms SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dormant_rest_paimon_filesystem"
        sql """CREATE CATALOG test_catalog_ssrf_dormant_rest_paimon_filesystem PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'paimon.rest.uri'='http://127.0.0.1/catalog',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dormant_rest_paimon_filesystem SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dormant_rest_paimon_filesystem SET PROPERTIES ('paimon.catalog.type'='rest')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dormant_rest_paimon_filesystem SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dormant_rest_paimon_hms"
        sql """CREATE CATALOG test_catalog_ssrf_dormant_rest_paimon_hms PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='hms',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'paimon.rest.uri'='http://127.0.0.1/catalog',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dormant_rest_paimon_hms SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dormant_rest_paimon_hms SET PROPERTIES ('paimon.catalog.type'='rest')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dormant_rest_paimon_hms SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        // Selected consumers retain separate peers; inactive options remain available for activation.
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_cobound_s3_alias_0_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_cobound_s3_alias_0_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'fs.s3.support'='true',
            'oss.region'='test-region',
            's3.region'='us-west-2',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            's3.endpoint'='storage.example.com',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_alias_0_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_alias_0_allowed SET PROPERTIES ('s3.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_alias_0_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_cobound_s3_alias_1_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_cobound_s3_alias_1_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'fs.s3.support'='true',
            'oss.region'='test-region',
            's3.region'='us-west-2',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'AWS_ENDPOINT'='storage.example.com',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_alias_1_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_alias_1_allowed SET PROPERTIES ('AWS_ENDPOINT'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_alias_1_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_cobound_s3_alias_2_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_cobound_s3_alias_2_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'fs.s3.support'='true',
            'oss.region'='test-region',
            's3.region'='us-west-2',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'endpoint'='storage.example.com',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_alias_2_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_alias_2_allowed SET PROPERTIES ('endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_alias_2_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_cobound_s3_alias_3_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_cobound_s3_alias_3_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'fs.s3.support'='true',
            'oss.region'='test-region',
            's3.region'='us-west-2',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'ENDPOINT'='storage.example.com',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_alias_3_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_alias_3_allowed SET PROPERTIES ('ENDPOINT'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_alias_3_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "oss-test-region-internal.aliyuncs.com", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_cobound_s3_oss_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_cobound_s3_oss_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'fs.s3.support'='true',
            'oss.region'='other-region',
            's3.region'='us-west-2',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            's3.endpoint'='https://storage.example.com',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_oss_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_oss_allowed SET PROPERTIES ('oss.region'='test-region')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_cobound_s3_oss_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_cobound_gcs_alias_0_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_cobound_gcs_alias_0_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'fs.gcs.support'='true',
            'oss.region'='test-region',
            's3.region'='us-west-2',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            's3.endpoint'='storage.example.com',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_alias_0_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_alias_0_allowed SET PROPERTIES ('s3.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_alias_0_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_cobound_gcs_alias_1_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_cobound_gcs_alias_1_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'fs.gcs.support'='true',
            'oss.region'='test-region',
            's3.region'='us-west-2',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'AWS_ENDPOINT'='storage.example.com',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_alias_1_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_alias_1_allowed SET PROPERTIES ('AWS_ENDPOINT'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_alias_1_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_cobound_gcs_alias_2_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_cobound_gcs_alias_2_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'fs.gcs.support'='true',
            'oss.region'='test-region',
            's3.region'='us-west-2',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'endpoint'='storage.example.com',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_alias_2_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_alias_2_allowed SET PROPERTIES ('endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_alias_2_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_cobound_gcs_alias_3_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_cobound_gcs_alias_3_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'fs.gcs.support'='true',
            'oss.region'='test-region',
            's3.region'='us-west-2',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'ENDPOINT'='storage.example.com',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_alias_3_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_alias_3_allowed SET PROPERTIES ('ENDPOINT'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_alias_3_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "oss-test-region-internal.aliyuncs.com", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_cobound_gcs_oss_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_cobound_gcs_oss_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'fs.gcs.support'='true',
            'oss.region'='other-region',
            's3.region'='us-west-2',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            's3.endpoint'='https://storage.example.com',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_oss_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_oss_allowed SET PROPERTIES ('oss.region'='test-region')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_cobound_gcs_oss_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_fluss_translated_bare_nested_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_fluss_translated_bare_nested_allowed PROPERTIES (
            'type'='fluss',
            'fluss.bootstrap.servers'='catalog.example.com:9123',
            'fluss.lake.paimon.warehouse'='file:///fixtures/lake',
            'fluss.lake.paimon.fs.s3.support'='true',
            'fluss.lake.paimon.fs.s3a.endpoint'='storage.example.com',
            'fluss.lake.paimon.fs.s3a.endpoint.region'='us-west-2',
            'fluss.lake.paimon.fs.s3a.access.key'='fixture-access',
            'fluss.lake.paimon.fs.s3a.secret.key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_fluss_translated_bare_nested_allowed SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_fluss_translated_bare_nested_allowed SET PROPERTIES ('fluss.lake.paimon.fs.s3a.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_fluss_translated_bare_nested_allowed SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_fluss_translated_bare_direct_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_fluss_translated_bare_direct_allowed PROPERTIES (
            'type'='fluss',
            'fluss.bootstrap.servers'='catalog.example.com:9123',
            'fluss.lake.paimon.warehouse'='file:///fixtures/lake',
            'fs.s3.support'='true',
            'fluss.lake.paimon.fs.s3a.endpoint'='storage.example.com',
            'fluss.lake.paimon.fs.s3a.endpoint.region'='us-west-2',
            'fluss.lake.paimon.fs.s3a.access.key'='fixture-access',
            'fluss.lake.paimon.fs.s3a.secret.key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_fluss_translated_bare_direct_allowed SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_fluss_translated_bare_direct_allowed SET PROPERTIES ('fluss.lake.paimon.fs.s3a.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_fluss_translated_bare_direct_allowed SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_iceberg_storage_glue_hadoop_0_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_iceberg_storage_glue_hadoop_0_allowed PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='hadoop',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'fs.s3.support'='true',
            's3.region'='us-west-2',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'glue.endpoint'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hadoop_0_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hadoop_0_allowed SET PROPERTIES ('glue.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hadoop_0_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_iceberg_storage_glue_hadoop_1_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_iceberg_storage_glue_hadoop_1_allowed PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='hadoop',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'fs.s3.support'='true',
            's3.region'='us-west-2',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'aws.endpoint'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hadoop_1_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hadoop_1_allowed SET PROPERTIES ('aws.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hadoop_1_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_iceberg_storage_glue_hadoop_2_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_iceberg_storage_glue_hadoop_2_allowed PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='hadoop',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'fs.s3.support'='true',
            's3.region'='us-west-2',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'aws.glue.endpoint'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hadoop_2_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hadoop_2_allowed SET PROPERTIES ('aws.glue.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hadoop_2_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_iceberg_storage_glue_hms_0_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_iceberg_storage_glue_hms_0_allowed PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='hms',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'fs.s3.support'='true',
            's3.region'='us-west-2',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'glue.endpoint'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hms_0_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hms_0_allowed SET PROPERTIES ('glue.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hms_0_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_iceberg_storage_glue_hms_1_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_iceberg_storage_glue_hms_1_allowed PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='hms',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'fs.s3.support'='true',
            's3.region'='us-west-2',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'aws.endpoint'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hms_1_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hms_1_allowed SET PROPERTIES ('aws.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hms_1_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_iceberg_storage_glue_hms_2_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_iceberg_storage_glue_hms_2_allowed PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='hms',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'fs.s3.support'='true',
            's3.region'='us-west-2',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'aws.glue.endpoint'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hms_2_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hms_2_allowed SET PROPERTIES ('aws.glue.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_iceberg_storage_glue_hms_2_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_paimon_bound_driver_url_allowed"
        // Empty driver paths keep these admission checks independent of installed JDBC artifacts.
        sql """CREATE CATALOG test_catalog_ssrf_paimon_bound_driver_url_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='jdbc',
            'warehouse'='file:///fixtures/lake',
            'paimon.jdbc.uri'='jdbc:mysql://database.example.com:3306/metadata',
            'paimon.jdbc.driver_class'='com.mysql.cj.jdbc.Driver',
            'paimon.jdbc.driver_url'='  ',
            'jdbc.driver_url'='  ',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_paimon_bound_driver_url_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_paimon_bound_driver_url_allowed SET PROPERTIES ('jdbc.driver_url'='http://127.0.0.1:9000/driver.jar')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_paimon_bound_driver_url_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_paimon_bound_driver_class_0_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_paimon_bound_driver_class_0_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='jdbc',
            'warehouse'='file:///fixtures/lake',
            'paimon.jdbc.uri'='jdbc:mysql://database.example.com:3306/metadata',
            'paimon.jdbc.driver_class'='  ',
            'jdbc.driver_class'='org.mariadb.jdbc.Driver',
            'jdbc.serverSslCert'='https://store.example.com/certificate',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_paimon_bound_driver_class_0_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_paimon_bound_driver_class_0_allowed SET PROPERTIES ('jdbc.serverSslCert'='http://127.0.0.1:9000/certificate')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_paimon_bound_driver_class_0_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_paimon_bound_driver_class_1_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_paimon_bound_driver_class_1_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='jdbc',
            'warehouse'='file:///fixtures/lake',
            'paimon.jdbc.uri'='jdbc:mysql://database.example.com:3306/metadata',
            'paimon.jdbc.driver_class'='  ',
            'jdbc.driver_class'='org.mariadb.jdbc.Driver',
            'paimon.jdbc.serverSslCert'='https://store.example.com/certificate',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_paimon_bound_driver_class_1_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_paimon_bound_driver_class_1_allowed SET PROPERTIES ('paimon.jdbc.serverSslCert'='http://127.0.0.1:9000/certificate')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_paimon_bound_driver_class_1_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "oss-test-region.aliyuncs.com", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_native_oss_public_fallback_allowed"
        sql """CREATE CATALOG test_catalog_ssrf_native_oss_public_fallback_allowed PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'oss.endpoint'='https://storage.example.com',
            'oss.region'='test-region',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'dlf.access.public'='  ',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_native_oss_public_fallback_allowed SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_native_oss_public_fallback_allowed SET PROPERTIES ('dlf.catalog.accessPublic'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_native_oss_public_fallback_allowed SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_typed_oauth_modes"
        sql """CREATE CATALOG test_catalog_ssrf_typed_oauth_modes PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='rest',
            'warehouse'='file:///fixtures/lake',
            'iceberg.rest.uri'='https://catalog.example.com',
            'iceberg.rest.security.type'='oauth2',
            'iceberg.rest.oauth2.token'='fixture-token',
            'iceberg.rest.oauth2.server-uri'='http://127.0.0.1/token',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_typed_oauth_modes SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        // Mode changes clear the previous credential kind so only endpoint policy can reject activation.
        test {
            sql """ALTER CATALOG test_catalog_ssrf_typed_oauth_modes SET PROPERTIES ('iceberg.rest.oauth2.credential'='fixture:secret', 'iceberg.rest.oauth2.token'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_typed_oauth_modes SET PROPERTIES ('warehouse'='file:///fixtures/retained-token-lake')"""
        sql """ALTER CATALOG test_catalog_ssrf_typed_oauth_modes SET PROPERTIES ('iceberg.rest.oauth2.server-uri'='https://auth.example.com/token', 'iceberg.rest.oauth2.credential'='fixture:secret', 'iceberg.rest.oauth2.token'='')"""
        sql """ALTER CATALOG test_catalog_ssrf_typed_oauth_modes SET PROPERTIES ('iceberg.rest.oauth2.credential'='', 'iceberg.rest.oauth2.server-uri'='http://127.0.0.1/token', 'iceberg.rest.oauth2.token'='fixture-token')"""
        sql """ALTER CATALOG test_catalog_ssrf_typed_oauth_modes SET PROPERTIES ('warehouse'='file:///fixtures/token-only-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_typed_oauth_modes SET PROPERTIES ('iceberg.rest.oauth2.credential'='fixture:secret', 'iceberg.rest.oauth2.token'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_typed_oauth_modes SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        // Inactive aliases and consumers activate only through complete, policy-checked candidates.
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_storage_dormant_s3_alias_0"
        sql """CREATE CATALOG test_catalog_ssrf_storage_dormant_s3_alias_0 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.s3.support'='true',
            's3.region'='us-west-2',
            's3.endpoint'='https://storage.example.com',
            'AWS_ENDPOINT'='127.0.0.1',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_0 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_0 SET PROPERTIES ('s3.endpoint'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_0 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_storage_dormant_s3_alias_1"
        sql """CREATE CATALOG test_catalog_ssrf_storage_dormant_s3_alias_1 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.s3.support'='true',
            's3.region'='us-west-2',
            's3.endpoint'='https://storage.example.com',
            'endpoint'='127.0.0.1',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_1 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_1 SET PROPERTIES ('s3.endpoint'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_1 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_storage_dormant_s3_alias_2"
        sql """CREATE CATALOG test_catalog_ssrf_storage_dormant_s3_alias_2 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.s3.support'='true',
            's3.region'='us-west-2',
            's3.endpoint'='https://storage.example.com',
            'ENDPOINT'='127.0.0.1',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_2 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_2 SET PROPERTIES ('s3.endpoint'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_2 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_storage_dormant_s3_alias_3"
        sql """CREATE CATALOG test_catalog_ssrf_storage_dormant_s3_alias_3 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.s3.support'='true',
            's3.region'='us-west-2',
            's3.endpoint'='https://storage.example.com',
            'aws.endpoint'='127.0.0.1',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_3 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_3 SET PROPERTIES ('s3.endpoint'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_3 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_storage_dormant_s3_alias_4"
        sql """CREATE CATALOG test_catalog_ssrf_storage_dormant_s3_alias_4 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.s3.support'='true',
            's3.region'='us-west-2',
            's3.endpoint'='https://storage.example.com',
            'glue.endpoint'='127.0.0.1',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_4 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_4 SET PROPERTIES ('s3.endpoint'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_4 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_storage_dormant_s3_alias_5"
        sql """CREATE CATALOG test_catalog_ssrf_storage_dormant_s3_alias_5 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.s3.support'='true',
            's3.region'='us-west-2',
            's3.endpoint'='https://storage.example.com',
            'aws.glue.endpoint'='127.0.0.1',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_5 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_5 SET PROPERTIES ('s3.endpoint'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_s3_alias_5 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_storage_dormant_gcs_alias_0"
        sql """CREATE CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_0 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.gcs.support'='true',
            's3.region'='us-west-2',
            'gs.endpoint'='https://storage.example.com',
            's3.endpoint'='127.0.0.1',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_0 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_0 SET PROPERTIES ('gs.endpoint'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_0 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_storage_dormant_gcs_alias_1"
        sql """CREATE CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_1 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.gcs.support'='true',
            's3.region'='us-west-2',
            'gs.endpoint'='https://storage.example.com',
            'AWS_ENDPOINT'='127.0.0.1',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_1 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_1 SET PROPERTIES ('gs.endpoint'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_1 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_storage_dormant_gcs_alias_2"
        sql """CREATE CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_2 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.gcs.support'='true',
            's3.region'='us-west-2',
            'gs.endpoint'='https://storage.example.com',
            'endpoint'='127.0.0.1',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_2 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_2 SET PROPERTIES ('gs.endpoint'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_2 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_storage_dormant_gcs_alias_3"
        sql """CREATE CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_3 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.gcs.support'='true',
            's3.region'='us-west-2',
            'gs.endpoint'='https://storage.example.com',
            'ENDPOINT'='127.0.0.1',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_3 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_3 SET PROPERTIES ('gs.endpoint'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_storage_dormant_gcs_alias_3 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_raw_hadoop_oss_0"
        sql """CREATE CATALOG test_catalog_ssrf_raw_hadoop_oss_0 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'oss.region'='test-region',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'fs.oss.endpoint'='http://storage.example.com:9000',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_raw_hadoop_oss_0 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_raw_hadoop_oss_0 SET PROPERTIES ('fs.oss.endpoint'='http://127.0.0.1:9000')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_raw_hadoop_oss_0 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_raw_hadoop_oss_1"
        sql """CREATE CATALOG test_catalog_ssrf_raw_hadoop_oss_1 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'oss.region'='test-region',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'fs.oss.endpoint'='https://storage.example.com:9443',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_raw_hadoop_oss_1 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_raw_hadoop_oss_1 SET PROPERTIES ('fs.oss.endpoint'='https://127.0.0.1:9443')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_raw_hadoop_oss_1 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_pinned_fluss_filesystem_0"
        sql """CREATE CATALOG test_catalog_ssrf_pinned_fluss_filesystem_0 PROPERTIES (
            'type'='fluss',
            'fluss.bootstrap.servers'='catalog.example.com:9123',
            'fluss.lake.paimon.warehouse'='file:///fixtures/lake',
            'fluss.lake.paimon.metastore'='filesystem',
            'paimon.rest.uri'='http://127.0.0.1/catalog',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_filesystem_0 SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_filesystem_0 SET PROPERTIES ('fluss.lake.paimon.metastore'='rest')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_filesystem_0 SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_pinned_fluss_filesystem_1"
        sql """CREATE CATALOG test_catalog_ssrf_pinned_fluss_filesystem_1 PROPERTIES (
            'type'='fluss',
            'fluss.bootstrap.servers'='catalog.example.com:9123',
            'fluss.lake.paimon.warehouse'='file:///fixtures/lake',
            'fluss.lake.paimon.metastore'='filesystem',
            'fluss.lake.paimon.rest.uri'='http://127.0.0.1/catalog',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_filesystem_1 SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_filesystem_1 SET PROPERTIES ('fluss.lake.paimon.metastore'='rest')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_filesystem_1 SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_pinned_fluss_filesystem_2"
        sql """CREATE CATALOG test_catalog_ssrf_pinned_fluss_filesystem_2 PROPERTIES (
            'type'='fluss',
            'fluss.bootstrap.servers'='catalog.example.com:9123',
            'fluss.lake.paimon.warehouse'='file:///fixtures/lake',
            'fluss.lake.paimon.metastore'='filesystem',
            'fluss.lake.paimon.paimon.rest.uri'='http://127.0.0.1/catalog',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_filesystem_2 SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_filesystem_2 SET PROPERTIES ('fluss.lake.paimon.metastore'='rest')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_filesystem_2 SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_pinned_fluss_hive_0"
        sql """CREATE CATALOG test_catalog_ssrf_pinned_fluss_hive_0 PROPERTIES (
            'type'='fluss',
            'fluss.bootstrap.servers'='catalog.example.com:9123',
            'fluss.lake.paimon.warehouse'='file:///fixtures/lake',
            'fluss.lake.paimon.metastore'='hive',
            'paimon.rest.uri'='http://127.0.0.1/catalog',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_hive_0 SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_hive_0 SET PROPERTIES ('fluss.lake.paimon.metastore'='rest')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_hive_0 SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_pinned_fluss_hive_1"
        sql """CREATE CATALOG test_catalog_ssrf_pinned_fluss_hive_1 PROPERTIES (
            'type'='fluss',
            'fluss.bootstrap.servers'='catalog.example.com:9123',
            'fluss.lake.paimon.warehouse'='file:///fixtures/lake',
            'fluss.lake.paimon.metastore'='hive',
            'fluss.lake.paimon.rest.uri'='http://127.0.0.1/catalog',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_hive_1 SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_hive_1 SET PROPERTIES ('fluss.lake.paimon.metastore'='rest')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_hive_1 SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_pinned_fluss_hive_2"
        sql """CREATE CATALOG test_catalog_ssrf_pinned_fluss_hive_2 PROPERTIES (
            'type'='fluss',
            'fluss.bootstrap.servers'='catalog.example.com:9123',
            'fluss.lake.paimon.warehouse'='file:///fixtures/lake',
            'fluss.lake.paimon.metastore'='hive',
            'fluss.lake.paimon.paimon.rest.uri'='http://127.0.0.1/catalog',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_hive_2 SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_hive_2 SET PROPERTIES ('fluss.lake.paimon.metastore'='rest')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_pinned_fluss_hive_2 SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_stock_hadoop_google_0"
        sql """CREATE CATALOG test_catalog_ssrf_stock_hadoop_google_0 PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='hadoop',
            'warehouse'='hdfs://namenode.example.com:8020/lake',
            'gcp.auth.credentials-json'='{"type":"authorized_user","client_id":"fixture-client","client_secret":"fixture-secret","refresh_token":"fixture-refresh","token_uri":"http://127.0.0.1/token"}',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_stock_hadoop_google_0 SET PROPERTIES ('warehouse'='hdfs://namenode.example.com:8020/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_stock_hadoop_google_0 SET PROPERTIES ('io-impl'='org.apache.iceberg.gcp.gcs.GCSFileIO')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_stock_hadoop_google_0 SET PROPERTIES ('warehouse'='hdfs://namenode.example.com:8020/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_stock_hadoop_google_1"
        sql """CREATE CATALOG test_catalog_ssrf_stock_hadoop_google_1 PROPERTIES (
            'type'='iceberg',
            'iceberg.catalog.type'='hadoop',
            'warehouse'='hdfs://namenode.example.com:8020/lake',
            'client.credentials-provider.gcp.auth.credentials-json'='{"type":"authorized_user","client_id":"fixture-client","client_secret":"fixture-secret","refresh_token":"fixture-refresh","token_uri":"http://127.0.0.1/token"}',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_stock_hadoop_google_1 SET PROPERTIES ('warehouse'='hdfs://namenode.example.com:8020/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_stock_hadoop_google_1 SET PROPERTIES ('io-impl'='org.apache.iceberg.gcp.gcs.GCSFileIO')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_stock_hadoop_google_1 SET PROPERTIES ('warehouse'='hdfs://namenode.example.com:8020/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dlf_bound_mode_hms"
        sql """CREATE CATALOG test_catalog_ssrf_dlf_bound_mode_hms PROPERTIES (
            'type'='hms',
            'warehouse'='file:///fixtures/lake',
            'fs.hdfs.support'='true',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'dlf.catalog.proxyMode'='  ',
            'dlf.proxy.mode'='METASTORE_ONLY',
            'dlf.endpoint'='https://127.0.0.1',
            'dlf.access_key'='fixture-access',
            'dlf.secret_key'='fixture-secret',
            'hive.metastore.type'='dlf',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dlf_bound_mode_hms SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_bound_mode_hms SET PROPERTIES ('dlf.proxy.mode'='DLF_ONLY')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_bound_mode_hms SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dlf_bound_mode_iceberg"
        sql """CREATE CATALOG test_catalog_ssrf_dlf_bound_mode_iceberg PROPERTIES (
            'type'='iceberg',
            'warehouse'='file:///fixtures/lake',
            'fs.hdfs.support'='true',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'dlf.catalog.proxyMode'='  ',
            'dlf.proxy.mode'='METASTORE_ONLY',
            'dlf.endpoint'='https://127.0.0.1',
            'dlf.access_key'='fixture-access',
            'dlf.secret_key'='fixture-secret',
            'iceberg.catalog.type'='dlf',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dlf_bound_mode_iceberg SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_bound_mode_iceberg SET PROPERTIES ('dlf.proxy.mode'='DLF_ONLY')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_bound_mode_iceberg SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dlf_bound_mode_paimon"
        sql """CREATE CATALOG test_catalog_ssrf_dlf_bound_mode_paimon PROPERTIES (
            'type'='paimon',
            'warehouse'='file:///fixtures/lake',
            'fs.hdfs.support'='true',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'dlf.catalog.proxyMode'='  ',
            'dlf.proxy.mode'='METASTORE_ONLY',
            'dlf.endpoint'='https://127.0.0.1',
            'dlf.access_key'='fixture-access',
            'dlf.secret_key'='fixture-secret',
            'paimon.catalog.type'='dlf',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dlf_bound_mode_paimon SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_bound_mode_paimon SET PROPERTIES ('dlf.proxy.mode'='DLF_ONLY')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_bound_mode_paimon SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        // Inactive aliases and consumers activate only through complete, policy-checked candidates.
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9083])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bound_uri_hms_hms"
        sql """CREATE CATALOG test_catalog_ssrf_bound_uri_hms_hms PROPERTIES (
            'type'='hms',
            'fs.hdfs.support'='true',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.type'='hms',
            'uri'='thrift://127.0.0.1:9083',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bound_uri_hms_hms SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bound_uri_hms_hms SET PROPERTIES ('hive.metastore.uris'='\u001f')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bound_uri_hms_hms SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9083])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bound_uri_iceberg_hms"
        sql """CREATE CATALOG test_catalog_ssrf_bound_uri_iceberg_hms PROPERTIES (
            'type'='iceberg',
            'fs.hdfs.support'='true',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.type'='hms',
            'uri'='thrift://127.0.0.1:9083',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'iceberg.catalog.type'='hms',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bound_uri_iceberg_hms SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bound_uri_iceberg_hms SET PROPERTIES ('hive.metastore.uris'='\u001f')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bound_uri_iceberg_hms SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9083])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bound_uri_paimon_hms"
        sql """CREATE CATALOG test_catalog_ssrf_bound_uri_paimon_hms PROPERTIES (
            'type'='paimon',
            'fs.hdfs.support'='true',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.type'='hms',
            'uri'='thrift://127.0.0.1:9083',
            'hive.metastore.uris'='thrift://catalog.example.com:9083',
            'paimon.catalog.type'='hms',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bound_uri_paimon_hms SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bound_uri_paimon_hms SET PROPERTIES ('hive.metastore.uris'='\u001f')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bound_uri_paimon_hms SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bound_uri_iceberg_rest"
        sql """CREATE CATALOG test_catalog_ssrf_bound_uri_iceberg_rest PROPERTIES (
            'type'='iceberg',
            'fs.hdfs.support'='true',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.type'='hms',
            'uri'='http://127.0.0.1/catalog',
            'iceberg.rest.uri'='https://catalog.example.com',
            'iceberg.catalog.type'='rest',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bound_uri_iceberg_rest SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bound_uri_iceberg_rest SET PROPERTIES ('iceberg.rest.uri'='\u001f')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bound_uri_iceberg_rest SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bound_uri_paimon_rest"
        sql """CREATE CATALOG test_catalog_ssrf_bound_uri_paimon_rest PROPERTIES (
            'type'='paimon',
            'fs.hdfs.support'='true',
            'warehouse'='file:///fixtures/lake',
            'hive.metastore.type'='hms',
            'uri'='http://127.0.0.1/catalog',
            'paimon.rest.uri'='https://catalog.example.com',
            'paimon.catalog.type'='rest',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bound_uri_paimon_rest SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bound_uri_paimon_rest SET PROPERTIES ('paimon.rest.uri'='\u001f')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bound_uri_paimon_rest SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9083])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_bound_fluss_hms_uri"
        sql """CREATE CATALOG test_catalog_ssrf_bound_fluss_hms_uri PROPERTIES (
            'type'='fluss',
            'fluss.bootstrap.servers'='catalog.example.com:9123',
            'fluss.lake.paimon.metastore'='filesystem',
            'fluss.lake.paimon.uri'='thrift://127.0.0.1:9083',
            'fluss.lake.paimon.warehouse'='file:///fixtures/lake',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_bound_fluss_hms_uri SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_bound_fluss_hms_uri SET PROPERTIES ('fluss.lake.paimon.metastore'='hive')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_bound_fluss_hms_uri SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9083])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dlf_only_saved_hms_hms_canonical"
        sql """CREATE CATALOG test_catalog_ssrf_dlf_only_saved_hms_hms_canonical PROPERTIES (
            'type'='hms',
            'warehouse'='file:///fixtures/lake',
            'fs.hdfs.support'='true',
            'dlf.catalog.proxyMode'='DLF_ONLY',
            'dlf.endpoint'='https://catalog.example.com',
            'dlf.access_key'='fixture-access',
            'dlf.secret_key'='fixture-secret',
            'hive.metastore.uris'='thrift://127.0.0.1:9083',
            'hive.metastore.type'='dlf',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_hms_canonical SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_hms_canonical SET PROPERTIES ('dlf.catalog.proxyMode'='METASTORE_ONLY')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_hms_canonical SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9083])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dlf_only_saved_hms_hms_thrift"
        sql """CREATE CATALOG test_catalog_ssrf_dlf_only_saved_hms_hms_thrift PROPERTIES (
            'type'='hms',
            'warehouse'='file:///fixtures/lake',
            'fs.hdfs.support'='true',
            'dlf.catalog.proxyMode'='DLF_ONLY',
            'dlf.endpoint'='https://catalog.example.com',
            'dlf.access_key'='fixture-access',
            'dlf.secret_key'='fixture-secret',
            'metastore.thrift.uris'='thrift://127.0.0.1:9083',
            'hive.metastore.type'='dlf',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_hms_thrift SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_hms_thrift SET PROPERTIES ('dlf.catalog.proxyMode'='METASTORE_ONLY')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_hms_thrift SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9083])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dlf_only_saved_hms_iceberg_canonical"
        sql """CREATE CATALOG test_catalog_ssrf_dlf_only_saved_hms_iceberg_canonical PROPERTIES (
            'type'='iceberg',
            'warehouse'='file:///fixtures/lake',
            'fs.hdfs.support'='true',
            'dlf.catalog.proxyMode'='DLF_ONLY',
            'dlf.endpoint'='https://catalog.example.com',
            'dlf.access_key'='fixture-access',
            'dlf.secret_key'='fixture-secret',
            'hive.metastore.uris'='thrift://127.0.0.1:9083',
            'iceberg.catalog.type'='dlf',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_iceberg_canonical SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_iceberg_canonical SET PROPERTIES ('dlf.catalog.proxyMode'='METASTORE_ONLY')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_iceberg_canonical SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9083])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dlf_only_saved_hms_iceberg_thrift"
        sql """CREATE CATALOG test_catalog_ssrf_dlf_only_saved_hms_iceberg_thrift PROPERTIES (
            'type'='iceberg',
            'warehouse'='file:///fixtures/lake',
            'fs.hdfs.support'='true',
            'dlf.catalog.proxyMode'='DLF_ONLY',
            'dlf.endpoint'='https://catalog.example.com',
            'dlf.access_key'='fixture-access',
            'dlf.secret_key'='fixture-secret',
            'metastore.thrift.uris'='thrift://127.0.0.1:9083',
            'iceberg.catalog.type'='dlf',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_iceberg_thrift SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_iceberg_thrift SET PROPERTIES ('dlf.catalog.proxyMode'='METASTORE_ONLY')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_iceberg_thrift SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9083])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dlf_only_saved_hms_paimon_canonical"
        sql """CREATE CATALOG test_catalog_ssrf_dlf_only_saved_hms_paimon_canonical PROPERTIES (
            'type'='paimon',
            'warehouse'='file:///fixtures/lake',
            'fs.hdfs.support'='true',
            'dlf.catalog.proxyMode'='DLF_ONLY',
            'dlf.endpoint'='https://catalog.example.com',
            'dlf.access_key'='fixture-access',
            'dlf.secret_key'='fixture-secret',
            'hive.metastore.uris'='thrift://127.0.0.1:9083',
            'paimon.catalog.type'='dlf',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_paimon_canonical SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_paimon_canonical SET PROPERTIES ('dlf.catalog.proxyMode'='METASTORE_ONLY')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_paimon_canonical SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9083])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_dlf_only_saved_hms_paimon_thrift"
        sql """CREATE CATALOG test_catalog_ssrf_dlf_only_saved_hms_paimon_thrift PROPERTIES (
            'type'='paimon',
            'warehouse'='file:///fixtures/lake',
            'fs.hdfs.support'='true',
            'dlf.catalog.proxyMode'='DLF_ONLY',
            'dlf.endpoint'='https://catalog.example.com',
            'dlf.access_key'='fixture-access',
            'dlf.secret_key'='fixture-secret',
            'metastore.thrift.uris'='thrift://127.0.0.1:9083',
            'paimon.catalog.type'='dlf',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_paimon_thrift SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_paimon_thrift SET PROPERTIES ('dlf.catalog.proxyMode'='METASTORE_ONLY')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_dlf_only_saved_hms_paimon_thrift SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_azure_bare_alias_0"
        sql """CREATE CATALOG test_catalog_ssrf_azure_bare_alias_0 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.azure.support'='true',
            'azure.account_name'='fixtureaccount',
            'azure.account_key'='fixture-key',
            'azure.endpoint'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_0 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_0 SET PROPERTIES ('azure.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_0 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_azure_bare_alias_1"
        sql """CREATE CATALOG test_catalog_ssrf_azure_bare_alias_1 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.azure.support'='true',
            'azure.account_name'='fixtureaccount',
            'azure.account_key'='fixture-key',
            's3.endpoint'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_1 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_1 SET PROPERTIES ('s3.endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_1 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_azure_bare_alias_2"
        sql """CREATE CATALOG test_catalog_ssrf_azure_bare_alias_2 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.azure.support'='true',
            'azure.account_name'='fixtureaccount',
            'azure.account_key'='fixture-key',
            'AWS_ENDPOINT'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_2 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_2 SET PROPERTIES ('AWS_ENDPOINT'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_2 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_azure_bare_alias_3"
        sql """CREATE CATALOG test_catalog_ssrf_azure_bare_alias_3 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.azure.support'='true',
            'azure.account_name'='fixtureaccount',
            'azure.account_key'='fixture-key',
            'endpoint'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_3 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_3 SET PROPERTIES ('endpoint'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_3 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_azure_bare_alias_4"
        sql """CREATE CATALOG test_catalog_ssrf_azure_bare_alias_4 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.azure.support'='true',
            'azure.account_name'='fixtureaccount',
            'azure.account_key'='fixture-key',
            'ENDPOINT'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_4 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_4 SET PROPERTIES ('ENDPOINT'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_4 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 443])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_azure_bare_alias_5"
        sql """CREATE CATALOG test_catalog_ssrf_azure_bare_alias_5 PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.azure.support'='true',
            'azure.account_name'='fixtureaccount',
            'azure.account_key'='fixture-key',
            'AZURE_ENDPOINT'='storage.example.com',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_5 SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_5 SET PROPERTIES ('AZURE_ENDPOINT'='127.0.0.1')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_azure_bare_alias_5 SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_oss_dormant_native_alias"
        sql """CREATE CATALOG test_catalog_ssrf_oss_dormant_native_alias PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'oss.endpoint'='http://oss-test-region.aliyuncs.com',
            'OSS_ENDPOINT'='127.0.0.1',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_oss_dormant_native_alias SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_oss_dormant_native_alias SET PROPERTIES ('oss.endpoint'='')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_oss_dormant_native_alias SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_co_selected_storage_azure"
        sql """CREATE CATALOG test_catalog_ssrf_co_selected_storage_azure PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.gcs.support'='true',
            'gs.endpoint'='https://storage.example.com',
            's3.endpoint'='http://127.0.0.1:9000',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            's3.region'='test-region',
            'azure.account_name'='fixtureaccount',
            'azure.account_key'='fixture-key',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_azure SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_azure SET PROPERTIES ('fs.azure.support'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_azure SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_co_selected_storage_cos"
        sql """CREATE CATALOG test_catalog_ssrf_co_selected_storage_cos PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.gcs.support'='true',
            'gs.endpoint'='https://storage.example.com',
            's3.endpoint'='http://127.0.0.1:9000',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            's3.region'='test-region',
            'azure.account_name'='fixtureaccount',
            'azure.account_key'='fixture-key',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_cos SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_cos SET PROPERTIES ('fs.cos.support'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_cos SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_co_selected_storage_obs"
        sql """CREATE CATALOG test_catalog_ssrf_co_selected_storage_obs PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.gcs.support'='true',
            'gs.endpoint'='https://storage.example.com',
            's3.endpoint'='http://127.0.0.1:9000',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            's3.region'='test-region',
            'azure.account_name'='fixtureaccount',
            'azure.account_key'='fixture-key',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_obs SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_obs SET PROPERTIES ('fs.obs.support'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_obs SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_co_selected_storage_minio"
        sql """CREATE CATALOG test_catalog_ssrf_co_selected_storage_minio PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.gcs.support'='true',
            'gs.endpoint'='https://storage.example.com',
            's3.endpoint'='http://127.0.0.1:9000',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            's3.region'='test-region',
            'azure.account_name'='fixtureaccount',
            'azure.account_key'='fixture-key',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_minio SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_minio SET PROPERTIES ('fs.minio.support'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_minio SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_co_selected_storage_ozone"
        sql """CREATE CATALOG test_catalog_ssrf_co_selected_storage_ozone PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.gcs.support'='true',
            'gs.endpoint'='https://storage.example.com',
            's3.endpoint'='http://127.0.0.1:9000',
            'gs.access_key'='fixture-access',
            'gs.secret_key'='fixture-secret',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            's3.region'='test-region',
            'azure.account_name'='fixtureaccount',
            'azure.account_key'='fixture-key',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_ozone SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_ozone SET PROPERTIES ('fs.ozone.support'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_co_selected_storage_ozone SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        // Inactive aliases and consumers activate only through complete, policy-checked candidates.
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_co_oss_selected_minio"
        sql """CREATE CATALOG test_catalog_ssrf_co_oss_selected_minio PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'oss.region'='test-region',
            's3.region'='test-region',
            's3.endpoint'='http://127.0.0.1:9000',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_co_oss_selected_minio SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_co_oss_selected_minio SET PROPERTIES ('fs.minio.support'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_co_oss_selected_minio SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_co_oss_selected_ozone"
        sql """CREATE CATALOG test_catalog_ssrf_co_oss_selected_ozone PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'oss.region'='test-region',
            's3.region'='test-region',
            's3.endpoint'='http://127.0.0.1:9000',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_co_oss_selected_ozone SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_co_oss_selected_ozone SET PROPERTIES ('fs.ozone.support'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_co_oss_selected_ozone SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_co_oss_selected_cos"
        sql """CREATE CATALOG test_catalog_ssrf_co_oss_selected_cos PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'oss.region'='test-region',
            's3.region'='test-region',
            's3.endpoint'='http://127.0.0.1:9000',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_co_oss_selected_cos SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_co_oss_selected_cos SET PROPERTIES ('fs.cos.support'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_co_oss_selected_cos SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "127.0.0.1", port: 9000])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_co_oss_selected_obs"
        sql """CREATE CATALOG test_catalog_ssrf_co_oss_selected_obs PROPERTIES (
            'type'='paimon',
            'paimon.catalog.type'='filesystem',
            'warehouse'='file:///fixtures/lake',
            'fs.oss.support'='true',
            'oss.region'='test-region',
            's3.region'='test-region',
            's3.endpoint'='http://127.0.0.1:9000',
            's3.access_key'='fixture-access',
            's3.secret_key'='fixture-secret',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_co_oss_selected_obs SET PROPERTIES ('warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_co_oss_selected_obs SET PROPERTIES ('fs.obs.support'='true')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_co_oss_selected_obs SET PROPERTIES ('warehouse'='file:///fixtures/retained-lake')"""
        // Inactive aliases and consumers activate only through complete, policy-checked candidates.
        GetDebugPoint().disableDebugPointForAllFEs(point)
        GetDebugPoint().enableDebugPointForAllFEs(point, [host: "storage.example.com", port: 80])
        sql "DROP CATALOG IF EXISTS test_catalog_ssrf_fluss_rest_storage_projection"
        sql """CREATE CATALOG test_catalog_ssrf_fluss_rest_storage_projection PROPERTIES (
            'type'='fluss',
            'fluss.bootstrap.servers'='catalog.example.com:9123',
            'fluss.lake.paimon.metastore'='filesystem',
            'fluss.lake.paimon.warehouse'='file:///fixtures/lake',
            'fluss.lake.paimon.uri'='http://storage.example.com/bucket/key',
            'fs.oss.support'='true',
            'oss.region'='test-region',
            'oss.use_path_style'='true',
            'oss.force_parsing_by_standard_uri'='true',
            'oss.access_key'='fixture-access',
            'oss.secret_key'='fixture-secret',
            'test_connection'='false')"""
        sql """ALTER CATALOG test_catalog_ssrf_fluss_rest_storage_projection SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/updated-lake')"""
        test {
            sql """ALTER CATALOG test_catalog_ssrf_fluss_rest_storage_projection SET PROPERTIES ('fluss.lake.paimon.metastore'='rest')"""
            exception "is rejected by the SSRF policy"
        }
        sql """ALTER CATALOG test_catalog_ssrf_fluss_rest_storage_projection SET PROPERTIES ('fluss.lake.paimon.warehouse'='file:///fixtures/retained-lake')"""
    } finally {
        GetDebugPoint().disableDebugPointForAllFEs(point)
    }
}
