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

package org.apache.doris.datasource.property.metastore;

import org.apache.doris.datasource.iceberg.GlueAwsClientFactory;
import org.apache.doris.datasource.iceberg.IcebergExternalCatalog;
import org.apache.doris.datasource.property.storage.S3Properties;
import org.apache.doris.datasource.property.storage.StorageProperties;
import org.apache.doris.iceberg.DorisS3FileIOAwsClientFactory;

import com.amazonaws.glue.catalog.credentials.ConfigurationAWSCredentialsProvider2x;
import lombok.Getter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.AwsProperties;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.catalog.Catalog;

import java.util.List;
import java.util.Map;

public class IcebergGlueMetaStoreProperties extends AbstractIcebergProperties {

    @Getter
    public AWSGlueMetaStoreBaseProperties glueProperties;

    public S3Properties s3Properties;

    // As a default placeholder. The path just use for 'create table', query stmt will not use it.
    private static final String CHECKED_WAREHOUSE = "s3://doris";

    public IcebergGlueMetaStoreProperties(Map<String, String> props) {
        super(props);
    }

    @Override
    public String getIcebergCatalogType() {
        return IcebergExternalCatalog.ICEBERG_GLUE;
    }

    @Override
    public void initNormalizeAndCheckProps() {
        super.initNormalizeAndCheckProps();
        glueProperties = AWSGlueMetaStoreBaseProperties.of(origProps);
        glueProperties.requireExplicitGlueCredentials();
        s3Properties = S3Properties.of(origProps);
    }

    @Override
    public Catalog initCatalog(String catalogName, Map<String, String> catalogProps,
                               List<StorageProperties> storagePropertiesList) {
        configureGlueCatalog(catalogProps);
        // Resolver selection and its FileIO must use the same Hadoop identity, including XML resources.
        Configuration conf = createHadoopConfiguration(storagePropertiesList);
        return buildIcebergCatalog(catalogName, catalogProps, conf);
    }

    void configureGlueCatalog(Map<String, String> catalogProps) {
        appendS3Props(catalogProps);
        appendGlueProps(catalogProps);
        catalogProps.put("client.region", glueProperties.glueRegion);
        catalogProps.putIfAbsent(CatalogProperties.WAREHOUSE_LOCATION, CHECKED_WAREHOUSE);
        // can not set
        catalogProps.remove(CatalogUtil.ICEBERG_CATALOG_TYPE);
        catalogProps.put(CatalogProperties.CATALOG_IMPL, CatalogUtil.ICEBERG_CATALOG_GLUE);
    }

    private void appendS3Props(Map<String, String> props) {
        props.put(S3FileIOProperties.ACCESS_KEY_ID, s3Properties.getAccessKey());
        props.put(S3FileIOProperties.SECRET_ACCESS_KEY, s3Properties.getSecretKey());
        props.put(S3FileIOProperties.ENDPOINT, s3Properties.getEndpoint());
        props.put(S3FileIOProperties.PATH_STYLE_ACCESS, s3Properties.getUsePathStyle());
        props.put(S3FileIOProperties.SESSION_TOKEN, s3Properties.getSessionToken());
    }

    private void appendGlueProps(Map<String, String> props) {
        props.put(AwsProperties.GLUE_CATALOG_ENDPOINT, glueProperties.glueEndpoint);

        if (StringUtils.isNotBlank(glueProperties.glueAccessKey) && StringUtils
                .isNotBlank(glueProperties.glueSecretKey)) {
            // A global provider takes precedence over S3 keys. Only Glue clients should use the
            // metadata provider, and the scanner must be able to load the S3 factory without FE classes.
            String clientFactory = props.get(AwsProperties.CLIENT_FACTORY);
            String s3Factory = props.get(S3FileIOProperties.CLIENT_FACTORY);
            boolean defaultS3Factory = StringUtils.isEmpty(s3Factory)
                    || DorisS3FileIOAwsClientFactory.class.getName().equals(s3Factory);
            if (!Boolean.parseBoolean(props.get(AwsProperties.GLUE_LAKEFORMATION_ENABLED)) && defaultS3Factory
                    && (clientFactory == null || GlueAwsClientFactory.class.getName().equals(clientFactory))) {
                props.put(AwsProperties.CLIENT_FACTORY, GlueAwsClientFactory.class.getName());
                props.put(S3FileIOProperties.CLIENT_FACTORY, DorisS3FileIOAwsClientFactory.class.getName());
            } else {
                // Explicit factories and Lake Formation retain their existing provider contract.
                props.put(AwsClientProperties.CLIENT_CREDENTIALS_PROVIDER,
                        ConfigurationAWSCredentialsProvider2x.class.getName());
            }
            props.put("client.credentials-provider.glue.access_key", glueProperties.glueAccessKey);
            props.put("client.credentials-provider.glue.secret_key", glueProperties.glueSecretKey);
            props.put("aws.catalog.credentials.provider.factory.class",
                    "com.amazonaws.glue.catalog.credentials.ConfigurationAWSCredentialsProviderFactory");
            if (StringUtils.isNotBlank(glueProperties.glueSessionToken)) {
                props.put("client.credentials-provider.glue.session_token", glueProperties.glueSessionToken);
            }
            return;
        }
        //IAM Assume Role
        if (StringUtils.isNotBlank(glueProperties.glueIAMRole)) {
            props.put(AwsProperties.CLIENT_FACTORY,
                    "org.apache.iceberg.aws.AssumeRoleAwsClientFactory");
            props.put("aws.region", glueProperties.glueRegion);

            props.put(AwsProperties.CLIENT_ASSUME_ROLE_ARN, glueProperties.glueIAMRole);
            props.put(AwsProperties.CLIENT_ASSUME_ROLE_REGION, glueProperties.glueRegion);
            if (StringUtils.isNotBlank(glueProperties.glueExternalId)) {
                props.put(AwsProperties.CLIENT_ASSUME_ROLE_EXTERNAL_ID, glueProperties.glueExternalId);
            }
        }
    }
}
