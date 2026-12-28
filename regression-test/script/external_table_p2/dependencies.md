<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# External P2 dependency inventory

Use the [preparation workflow](README.md) to select a family before initializing it.

A fixture is more than its visible rows when a suite checks migration, snapshots,
deletes, compression or file splitting. Preserve the matching metadata and file
layout. Other suites generate their own tables and only need a service and access
configuration. Check enable flags and unconditional skip guards before provisioning.

| Family | Required environment or preloaded data | Preparation |
| --- | --- | --- |
| EMR migration | Hive HMS/HDFS; two Iceberg tables | [Reproduce migration history](emr/README.md), including Hive source files and later appends |
| ORC stream regression | `regression.test_orc_merge_io_input_streams_table`, ZLIB file with consecutive stripes whose row groups all reject the target | Use `emr/GenerateOrcMergeFixture.java` and `emr/orc_merge_table.sql`; the suite checks the actual row-group and merged-IO path through its Profile |
| MaxCompute | Read projects, schema project, write project and Storage API quota access | See [MaxCompute initialization](maxcompute/README.md). The write, IN-predicate and materialized-view suites create their own rows |
| DLF | Legacy and REST metadata plus OSS warehouses | See [DLF initialization](dlf/README.md); preserve Paimon snapshot 1 and Iceberg metadata |
| Iceberg equality deletes | `flink_db.sample` with data, position-delete and equality-delete files | Set `icebergEqualDeleteWarehouse` to the full OSS warehouse URI. Preserve the complete table, including manifests and delete files |
| Hive compression | Hive 3 HMS/HDFS; `multi_catalog.test_compress_partitioned` | Use the published bootstrap archive; preserve 16 files, 734,675,596 bytes and eight partitions |
| Hudi | Docker Hive/HDFS and generated Hudi tables | Retain the Docker suites and their generator data; obsolete disabled EMR suites are removed |
| Elasticsearch | ES 5/6/7/8 and version-specific mappings/documents | Replay repository scripts and JSON under `docker/thirdparties/docker-compose/elasticsearch/` |
| JDBC and CDC | DB2, OceanBase, SQLServer and matching drivers; OceanBase CDC service for CDC suites | Reuse thirdparties initialization scripts; many cases create rows themselves |
| Trino connector | Doris embedded connector artifacts plus Hive TPC-H ORC/Parquet or SQLServer fixtures | Hive suites read eight tables in `tpch1_orc` and `tpch1_parquet`; these suites do not require a standalone Trino server |
| Paimon filesystem | Configured OSS/COS/OBS/GCS containers and Azure ADLS container | Doris creates the tables and any required snapshots during the suites. Azure validates both `abfs` and `abfss`. |
| Paimon HMS | HMS and the selected HDFS or object-storage provider | The provider-specific suites create their own data. The HDFS suite also uses HiveServer2 to register an external alias with an explicit location. Include `kerberos` in `PAIMON_HMS_PROVIDERS` to run its separate suite with the authenticated HMS and HDFS services. |
| Iceberg V3 row lineage | Docker Iceberg REST catalog and storage | Use the matching Docker bootstrap and Iceberg version |
| Glue and S3Tables | AWS Glue, S3Tables namespace/buckets and permissions | Active Glue-backed variants need AWS resources; Aliyun OSS does not exercise this path |
| Multi-cloud storage | AWS, COS, OBS, Azure Blob/ADLS and GCS access, endpoints and buckets | Storage parameter, TVF and export suites generally create their own files; preserve the transport-specific variants |
| OSS-HDFS | Actual OSS-HDFS service and a registered DLF Paimon table | The filesystem variant creates its own table. The DLF variant uses the configured catalog registration. |
| Ranger | Ranger service, policies and Hive fixtures | Row migration alone cannot provision authorization behavior |

## Configure suite dependencies

Put environment-specific settings in `regression-conf-custom.groovy` next to
the active `regression-conf.groovy`. The checked-in External configuration can
also import the listed keys from the CI job environment into the conf. Set the
keys needed by the selected suites. A missing or blank required value raises an
error naming the key. Keep AK/SK and account keys in the CI secret store.

For OSS, COS, OBS, AWS, and GCS, prefix `Bucket`, `Endpoint`, `Region`,
`AccessKey` and `SecretKey` with `oss`, `cos`, `obs`, `aws` or `gcs`. For
example, set `ossBucket`, `ossEndpoint`, `ossRegion`, `ossAccessKey`, and
`ossSecretKey`. External accepts the same names from the job environment.
Hive and Iceberg REST also accept these environment names when the
third-party launcher starts them. Configure the same names for the
regression and Docker steps when rolling out this revision.

| When running | Configuration |
| --- | --- |
| Generic object storage suites | Set `fixtureStorageProvider` to `oss`, `cos`, `obs`, `aws`, `gcs`, or `azure` and supply that provider's full configuration. Existing jobs can still supply their own `s3Provider`, `s3BucketName`, `s3Endpoint`, `s3Region`, `ak`, and `sk` without the selector. |
| Azure P2 | Set `azureAccountName`, `azureAccountKey`, `azureContainer`, `azureBlobEndpoint` (the Blob HTTPS endpoint) and `azureDfsEndpoint` (the DFS host for `abfs://` and `abfss://`). Use an HNS-enabled account with write and delete permissions on the test container. Set `azureRegion` as well if Azure is also the generic object-storage source. |
| GCS P2 | Set `enableGCS`, `gcsBucket`, `gcsEndpoint`, `gcsRegion`, `gcsAccessKey`, and `gcsSecretKey` for the selected suites. The access and secret keys are GCS HMAC credentials. |
| AWS Glue | Set `awsGlueEndpoint` alongside the AWS bucket and credentials. |
| MaxCompute P2 | Set `enableMaxComputeTest`, `mcEndpoint`, `mcAccessKey`, `mcSecretKey`, `mcStorageQuota`, and each project used by the selected suites (`mcDefaultProject`, `mcCrossProject`, `mcSchemaProject`, `mcWriteProject`). The write project needs schema, table and data-write permissions. |
| Hive legacy DLF | Set `dlf_uid`, `dlf_catalog_id`, `dlf_region`, `dlf_endpoint`, `dlf_access_key`, `dlf_secret_key`, `dlfWarehouse` and `ossEndpoint`. The account must be able to create and drop test databases and tables and write under `<dlfWarehouse>/hive/dlf-oss/`. |
| Iceberg legacy DLF | Set `dlf_uid`, `dlf_catalog_id`, `dlf_region`, `dlf_endpoint`, `dlf_access_key`, `dlf_secret_key` and `icebergDlfWarehouse`. The metadata-only read variants use the registered table described in the DLF fixture instructions. |
| Non-default Hive and Kerberos deployments | Override `externalEnvIp`, `hive2HmsPort`, `hive3HmsPort`, `hive3HdfsPort`, `hive3ServerPort`, `kerberosPrimaryHmsPort`, `kerberosPrimaryHdfsPort` and `kerberosPrimaryKeytabDir` as needed. The primary settings refer to the first Kerberos Docker stack. |
| Rootless CI managed fixtures and backups | Set `ciFixtureBaseUrl` to the base URL of the published fixture bucket. When enabling managed backups, set `ciBackupRepositoryEnabled` and the corresponding bucket, endpoint, region, profile and prefix in the External conf. |

## Reuse published bootstrap data

`docker/thirdparties/docker-compose/hive/scripts/prepare-hive-data.sh` downloads
from `https://${s3BucketName}.${s3Endpoint}/regression/datalake/pipeline_data`.
The relevant archives include:

- `multi_catalog/test_compress_partitioned/data.tar.gz` for the compression case.
- `tpch1.db.tar.gz` for the Hive bootstrap's TPC-H fixtures.

Use the existing bootstrap's extraction, loading and format-conversion steps.
For compression, validate both physical files and query results: total row count
1,510,010; `dt IN ('gzip', 'mix')` count 600,005; watch ID 4611870011201662970
count 15. The suite also checks splitting behavior, so a row-count-only rebuild
is insufficient.

## Check before scheduling

The external-tagged P2 suites also occur outside this directory: `ranger_p2`,
`mtmv_p2` (ES), `export_p2`, `job_p0/streaming_job` (OceanBase CDC), and
`doc/external/jdbc`. Include these when mapping a pipeline's external dependencies.

Several legacy Hive/MySQL/PostgreSQL suites return under unconditional
`ignoreP2=true` guards. Three native S3Tables variants similarly use
`run_test=false`; the active alternatives use Glue-backed S3Tables. Do not count
those early returns as executed coverage or migrate data for them without first
deciding whether to re-enable them. The Docker Hudi suites remain enabled by
their own configuration and must not be confused with the removed EMR suites.
