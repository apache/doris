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

package org.apache.doris.connector.iceberg;

import org.apache.iceberg.aws.AwsClientFactories;
import org.apache.iceberg.aws.AwsClientFactory;
import org.apache.iceberg.aws.AwsProperties;
import org.apache.iceberg.aws.s3.S3FileIOAwsClientFactory;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.util.HashMap;
import java.util.Map;

/** Uses the same storage credentials for synchronous and asynchronous serialized FileIO clients. */
public class DorisS3FileIOAwsClientFactory implements S3FileIOAwsClientFactory {
    private static final long serialVersionUID = 1L;

    private AwsClientFactory delegate;

    @Override
    public void initialize(Map<String, String> properties) {
        Map<String, String> fileIoProperties = new HashMap<>(properties);
        // The catalog factory can be FE-only. Iceberg's generic default applies S3 keys/token to both
        // clients, unlike its S3-only default whose async builders only apply a named provider.
        fileIoProperties.remove(AwsProperties.CLIENT_FACTORY);
        delegate = AwsClientFactories.from(fileIoProperties);
    }

    @Override
    public S3Client s3() {
        return delegate.s3();
    }

    @Override
    public S3AsyncClient s3Async() {
        return delegate.s3Async();
    }
}
