#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#


HIVE_SITE_CONF_hive_metastore_event_db_notification_api_auth=false
HIVE_SITE_CONF_hive_metastore_dml_events=true
HIVE_SITE_CONF_hive_metastore_transactional_event_listeners=org.apache.hive.hcatalog.listener.DbNotificationListener
HIVE_SITE_CONF_hive_stats_column_autogather=false
HIVE_SITE_CONF_fs_s3_impl=org.apache.hadoop.fs.s3a.S3AFileSystem
HIVE_SITE_CONF_fs_s3a_impl=org.apache.hadoop.fs.s3a.S3AFileSystem
HIVE_SITE_CONF_fs_jfs_impl=io.juicefs.JuiceFileSystem
HIVE_SITE_CONF_juicefs_cluster_meta=${JFS_CLUSTER_META}
HIVE_SITE_CONF_fs_s3a_access_key=${awsAccessKey}
HIVE_SITE_CONF_fs_s3a_secret_key=${awsSecretKey}
HIVE_SITE_CONF_fs_s3a_endpoint=${awsEndpoint}

# Paimon registration uses the Spark fixture's warehouse bucket, independently of cloud test storage.
HIVE_SITE_CONF_fs_s3a_bucket_warehouse_endpoint=${PAIMON_HMS_MINIO_ENDPOINT}
HIVE_SITE_CONF_fs_s3a_bucket_warehouse_access_key=admin
HIVE_SITE_CONF_fs_s3a_bucket_warehouse_secret_key=password
HIVE_SITE_CONF_fs_s3a_bucket_warehouse_path_style_access=true
HIVE_SITE_CONF_fs_s3a_bucket_warehouse_connection_ssl_enabled=false
HIVE_SITE_CONF_fs_AbstractFileSystem_obs_impl=org.apache.hadoop.fs.obs.OBS
HIVE_SITE_CONF_fs_obs_access_key=${obsAccessKey}
HIVE_SITE_CONF_fs_obs_secret_key=${obsSecretKey}
HIVE_SITE_CONF_fs_obs_endpoint=${obsEndpoint}
HIVE_SITE_CONF_fs_cosn_credentials_provider=org.apache.hadoop.fs.auth.SimpleCredentialProvider
HIVE_SITE_CONF_fs_cosn_userinfo_secretId=${cosAccessKey}
HIVE_SITE_CONF_fs_cosn_userinfo_secretKey=${cosSecretKey}
HIVE_SITE_CONF_fs_cosn_bucket_region=${cosRegion}
HIVE_SITE_CONF_fs_cosn_impl=org.apache.hadoop.fs.CosFileSystem
HIVE_SITE_CONF_fs_cos_impl=org.apache.hadoop.fs.CosFileSystem
HIVE_SITE_CONF_fs_AbstractFileSystem_cosn_impl=org.apache.hadoop.fs.CosN

HIVE_SITE_CONF_fs_oss_impl=com.aliyun.jindodata.oss.JindoOssFileSystem
HIVE_SITE_CONF_fs_AbstractFileSystem_oss_impl=com.aliyun.jindodata.oss.JindoOSS
HIVE_SITE_CONF_fs_oss_accessKeyId=${ossAccessKey}
HIVE_SITE_CONF_fs_oss_accessKeySecret=${ossSecretKey}
HIVE_SITE_CONF_fs_oss_endpoint=${ossEndpoint}

# The image logs HIVE_SITE_CONF_* values. Keep HMAC secrets in separate variables.
enableGCS=${enableGCS}
gcsBucket=${gcsBucket}
gcsEndpoint=${gcsEndpoint}
gcsAccessKey=${gcsAccessKey}
gcsSecretKey=${gcsSecretKey}
