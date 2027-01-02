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

/* ******* Do not commit this file unless you know what you are doing ******* */

// **Note**: default db will be create if not exist
defaultDb = "regression_test"

// add useLocalSessionState so that the jdbc will not send
// init cmd like: select @@session.tx_read_only
// at each time we connect.
// add allowLoadLocalInfile so that the jdbc can execute mysql load data from client.
jdbcUrl = "jdbc:mysql://127.0.0.1:9030/?useLocalSessionState=true&allowLoadLocalInfile=true&zeroDateTimeBehavior=round"
targetJdbcUrl = "jdbc:mysql://127.0.0.1:9030/?useLocalSessionState=true&allowLoadLocalInfile=true&zeroDateTimeBehavior=round"
jdbcUser = "root"
jdbcPassword = ""

feSourceThriftAddress = "127.0.0.1:9020"
feTargetThriftAddress = "127.0.0.1:9020"
syncerAddress = "127.0.0.1:9190"
feSyncerUser = "root"
feSyncerPassword = ""

feHttpAddress = "127.0.0.1:8030"
feHttpUser = "root"
feHttpPassword = ""

// ccr, need BE enable_feature_binlog=true and FE enable_feature_binlog = true
ccrDownstreamUrl = "jdbc:mysql://127.0.0.1:9030/?useLocalSessionState=true&allowLoadLocalInfile=true"
ccrDownstreamUser = "root"
ccrDownstreamPassword = ""
ccrDownstreamFeThriftAddress = "127.0.0.1:9030"

// set DORIS_HOME by system properties
// e.g. java -DDORIS_HOME=./
suitePath = "${DORIS_HOME}/regression-test/suites"
dataPath = "${DORIS_HOME}/regression-test/data"
pluginPath = "${DORIS_HOME}/regression-test/plugins"
realDataPath = "${DORIS_HOME}/regression-test/realdata"

// The default private RPC regression provisions its own TLS/plaintext clusters from these local packages.
privateRpcTlsPackageHome = "${DORIS_HOME}"
sslCertificatePath = "${DORIS_HOME}/regression-test/ssl_default_certificate"

// suite configs
suites = {

    //// equals to:
    ////    suites.test_suite_1.key1 = "val1"
    ////    suites.test_suite_1.key2 = "val2"
    ////
    //test_suite_1 {
    //    key1 = "val1"
    //    key2 = "val2"
    //}

    //test_suite_2 {
    //    key3 = "val1"
    //    key4 = "val2"
    //}
}

// docker image
image = ""
dockerCoverageOutputDir = "" // if not empty, will save docker coverage output files
dockerEndDeleteFiles = false
dorisComposePath = "${DORIS_HOME}/docker/runtime/doris-compose/doris-compose.py"
// do run docker test because pipeline not support build image now
excludeDockerTest = true

// will test <group>/<suite>.groovy
// empty group will test all group
testGroups = ""
// empty suite will test all suite
testSuites = ""
// empty directories will test all directories
testDirectories = ""

// this groups will not be executed
excludeGroups = ""
// this suites will not be executed
excludeSuites = "test_broker_load"
// this directories will not be executed
excludeDirectories = "000_the_start_sentinel_do_not_touch," + // keep this line as the first line
    "segcompaction_p2," +
    "workload_manager_p1," +
    "cloud_p0/cache," +
    "load_p0/msk_load," +
    "zzz_the_end_sentinel_do_not_touch," +
    "dialect_compatible"// keep this line as the last line

customConf1 = "test_custom_conf_value"

// for test csv with header
enableHdfs=false // set to true if hdfs is ready
hdfsFs = "hdfs://127.0.0.1:9000"
hdfsUser = "doris-test"
hdfsPasswd = ""
brokerName = "broker_name"

// broker load test config
enableBrokerLoad=true

// For S3 fixture cases, configure the generic keys or select a provider with explicit settings.
// Providers: aliyun, aliyun-internal, tencent, huawei, aws, azure, gcp.
s3Source="aliyun"
// s3Endpoint = ""
// s3BucketName = ""
// s3Region = ""
// s3Provider = ""
ak="***********"
sk="***********"

// jdbc connector test config
// To enable jdbc test, you need first start mysql/pg container.
// See `docker/thirdparties/run-thirdparties-docker.sh`
enableJdbcTest=false
mysql_57_port=3316
pg_14_port=5442
oracle_11_port=1521
sqlserver_2022_port=1433
clickhouse_22_port=8123
doris_port=9030
mariadb_10_port=3326
db2_11_port=50000
oceanbase_port=2881
oceanbase_cdc_port=2883

// hive catalog test config
// To enable hive/paimon test, you need first start hive container.
// See `docker/thirdparties/run-thirdparties-docker.sh`
enableHiveTest=false
enablePaimonTest=false
// Required when Legacy DLF suites are enabled.
dlfWarehouse=""

// port of hive2 docker
hive2HmsPort=9083
hive2HdfsPort=8020
hive2ServerPort=10000
hive2PgPort=5432

// port of hive3 docker
hive3HmsPort=9383
hive3HdfsPort=8320
hive3ServerPort=13000
hive3PgPort=5732

// kafka test config
// to enable kafka test, you need firstly to start kafka container
// See `docker/thirdparties/run-thirdparties-docker.sh`
enableKafkaTest=false
kafka_port=19193

// fluss catalog test config
// The self-contained P0 cluster needs a JDK and Maven, but no external services.
enableFlussEmbeddedTest=false
// For external fixtures, first run `docker/thirdparties/run-thirdparties-docker.sh -c fluss`.
enableFlussTest=false
fluss_coordinator_port=19123
// The object store the fluss lake lives in. Fluss removes every lake option whose
// name holds key, secret or password before it hands a table's properties to a
// client, so a suite that reads the lake has to tell its own catalog how to reach
// that store; the credentials are the minio defaults and are spelled out there.
fluss_minio_port=19125

// elasticsearch catalog test config
// See `docker/thirdparties/run-thirdparties-docker.sh`
enableEsTest=false
es_5_port=59200
es_6_port=19200
es_7_port=29200
es_8_port=39200


//hive  catalog test config for bigdata
enableExternalHiveTest = false
extHiveHmsHost = "***.**.**.**"
extHiveHmsPort = 7004
extHdfsPort = 4007
extHiveServerPort= 7001
extHiveHmsUser = "****"
extHiveHmsPassword= "***********"
dfsNameservices=""
dfsNameservicesPort=8020
dfsHaNamenodesHdfsCluster=""
dfsNamenodeRpcAddress1=""
dfsNamenodeRpcAddress2=""
dfsNamenodeRpcAddress3=""
hadoopSecurityAuthentication = ""
hadoopKerberosKeytabPath = ""
hadoopKerberosPrincipal = ""
hadoopSecurityAutoToLocal = ""


//paimon catalog test config for bigdata
enableExternalPaimonTest = false

// EMR fixtures: set the warehouse in a private config before enabling the suites.
enableExternalEmrTest = false
emrPaimonWarehouse = ""

//mysql jdbc connector test config for bigdata
enableExternalMysqlTest = false
extMysqlHost = "***.**.**.**"
extMysqlPort = 3306
extMysqlUser = "****"
extMysqlPassword = "***********"

//postgresql jdbc connector test config for bigdata
enableExternalPgTest = false
extPgHost = "***.**.**.*"
extPgPort = 5432
extPgUser = "****"
extPgPassword = "***********"

// minio external test config
enableExternalMinioTest = false
extMinioHost = "***.**.**.**"
extMinioPort = 9000
extMinioDomain = "myminio.com"
extMinioAk = "minioadmin"
extMinioSk = "minioadmin"
extMinioRegion = "us-east-1"
extMinioBucket = "test-bucket"

enableObjStorageTest=false
enableMaxComputeTest=false
// Required when MaxCompute suites are enabled; use an endpoint reachable from Doris.
mcEndpoint=""
ossAccessKey="***********"
dlfUid="***********"
ossSecretKey="***********"
obsAccessKey="***********"
obsSecretKey="***********"
cosAccessKey="***********"
cosSecretKey="***********"

//arrow flight sql test config
extArrowFlightSqlHost = "127.0.0.1"
extArrowFlightSqlPort = 8081
extArrowFlightSqlUser = "root"
extArrowFlightSqlPassword= ""
extArrowFlightHttpPort= 8030

// iceberg rest catalog config
iceberg_rest_uri_port=18181
iceberg_scan_planning_rest_uri_port=18182
// Avoid the hms_port suffix: shared CI rewrites it for the default Hive service.
iceberg_encryption_metastore_port=18383
iceberg_encryption_kms_port=18384
iceberg_encryption_fixture_port=18385
iceberg_minio_port=19001
lance_rest_port=19102
iceberg_rest_uri_port_s3=19181
iceberg_rest_uri_port_oss=19182
iceberg_rest_uri_port_cos=19183
iceberg_rest_uri_port_obs=19184
iceberg_rest_uri_port_gcs=19185
iceberg_rest_uri_port_hdfs=19186
iceberg_rest_hdfs_port=20020

// polaris rest catalog config
polaris_rest_uri_port=20181
polaris_minio_port=20001

// If the failure suite num exceeds this config
// all following suite will be skipped to fast quit the run.
// <=0 means no limit.
max_failure_num=0

// used for exporting test
s3ExportBucketName = ""

externalEnvIp="127.0.0.1"

// Optional Trino JDBC regressions use the Trino service in the Iceberg Docker stack.
// Match trino_jdbc_port to its published TRINO_JDBC_PORT and externalEnvIp to the Docker host.
enableTrinoJdbcTest = false
trino_jdbc_port = 8080

// trino-connector catalog test config
enableTrinoConnectorTest = false

// External enables native coverage after starting MongoDB; ordinary local/P0 runs need no fixture.
enableMongoDBNativeTest = false
enableMongoSplitTest = false
enableMongoReadParameterTest = false
// Legacy Trino MongoDB suites require the separately installed Trino connector.
enableMongoDBTest = false
mongodb_port = 27017
mongodb_user = "mongodb_test"
mongodb_password = "mongodb_test"

enableKerberosTest=false
kerberosHmsPort=9883
kerberosHdfsPort=8820
// Hive, Iceberg and Paimon remote suites use the first Kerberos stack.
kerberosPrimaryHmsPort=9583
kerberosPrimaryHdfsPort=8520
kerberosPrimaryKeytabDir="/keytabs"
enableRefactorParamsHdfsTest=true


// cloud
metaServiceToken = "greedisgood9999"
instanceId = "default_instance_id"
multiClusterInstance = "default_instance_id"

storageProvider = "oss"
cbsS3Ak = "*******"
cbsS3Sk = "*******"
cbsS3Endpoint = "oss-cn-beijing.aliyuncs.com"
cbsS3Bucket = "test-bucket"
cbsS3Prefix = "test-cluster-prefix"

// External Env
enableExternalIcebergTest = false
// The properties string of iceberg catalog
icebergS3TablesCatalog = ""

icebergS3TablesCatalog=""
icebergS3TablesCatalogGlueRest=""

// The path of the cert configuration file for the testing framework
// is consistent with the path of the cert file for the cluster
enableTLS=false
tlsVerifyMode="strict"
keyStorePath="/your/keystore.p12"
keyStorePassword="yourPwd"
keyStoreType="PKCS12"
trustStorePath="/your/truststore.p12"
trustStorePassword="yourPwd"
trustStoreType="PKCS12"
trustCert="/your/certificate.crt"
trustCACert="/your/ca.crt"
trustCAKey="/your/certificate.key"


enableTestTvfAnonymous="true"
anymousS3Uri="https://datasets-documentation.s3.eu-west-3.amazonaws.com/aapl_stock.csv"
anymousS3Region="eu-west-3"
anymousS3ExpectDataCount="8365"
awsInstanceProfileRegion="us-east-1"

// Object storage IAM regression tests run one provider per invocation: AWS or GCP.
objectStorageIamProvider=""
objectStorageIamEndpoint=""
objectStorageIamRegion=""
objectStorageIamBucket=""
objectStorageIamPrefix="regression/object_storage_iam_p0"
objectStorageIamDataPath="regression/tpch/sf0.01/customer.csv.gz"
// AWS authentication.
objectStorageIamAwsRoleArn=""
objectStorageIamAwsExternalId=""
// GCP authentication. Credential provider types are comma-separated DEFAULT and/or
// COMPUTE_ENGINE. DEFAULT also tests omitted authentication properties; leaving both GCP
// settings empty tests only omitted properties. A non-empty account adds COMPUTE_ENGINE
// impersonation. The IAM data fixture must be private so anonymous reads can be rejected.
objectStorageIamGcpCredentialProviderTypes=""
objectStorageIamGcpImpersonationServiceAccount=""
// Optional public GCS fixture for anonymous TVF reads: gzip CSV with a '|' separator.
// Configure a gs:// URI and its positive row count to enable test_gcp_tvf_anonymous.
// This public fixture must differ from the private objectStorageIamDataPath fixture.
objectStorageIamGcpAnonymousUri=""
objectStorageIamGcpAnonymousExpectedRows=""

// hudi p0 external regression test config
// To enable hudi test, you need first start hudi container.
// See `docker/thirdparties/run-thirdparties-docker.sh -c hudi`
enableHudiTest=true
// For test_hudi_uuid, set hudiSparkContainer to the writable Spark container from the
// same Docker stack as hudiHmsPort and hudiMinioPort. Use the Docker CLI on that host.
// hudiSparkContainer="local-hudi-spark"
// hudi catalog config
hudiHmsPort=19083
hudiMinioPort=19100
hudiMinioAccessKey="minio"
hudiMinioSecretKey="minio123"
// Optional: fully qualified Hudi MOR table containing a delta-log-only file slice.
// Example: catalog_name.database_name.table_name
hudiEmptyBaseFileTable=""
icebergDlfRestCatalog="'type' = 'iceberg', 'warehouse' = 'new_dlf_iceberg_catalog', 'iceberg.catalog.type' = 'rest', 'iceberg.rest.uri' = 'http://cn-beijing-vpc.dlf.aliyuncs.com/iceberg', 'iceberg.rest.sigv4-enabled' = 'true', 'iceberg.rest.signing-name' = 'DlfNext', 'iceberg.rest.access-key-id' = 'ak', 'iceberg.rest.secret-access-key' = 'sk', 'iceberg.rest.signing-region' = 'cn-beijing', 'iceberg.rest.vended-credentials-enabled' = 'true', 'io-impl' = 'org.apache.iceberg.rest.DlfFileIO', 'fs.oss.support' = 'true'"

// For python UDF test, set the runtime version of python, default: 3.8.10

pythonUdfRuntimeVersion = "3.8.10"

// Import fixture settings through the conf file so storage suites never read the runner environment.
["s3BucketName", "s3Endpoint", "s3Region", "ossBucket", "ossEndpoint", "ossRegion"].each { key ->
    String value = System.getenv(key)
    if (value?.trim()) {
        this.setProperty(key, value)
    }
}
