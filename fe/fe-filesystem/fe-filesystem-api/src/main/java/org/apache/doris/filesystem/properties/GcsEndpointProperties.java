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

package org.apache.doris.filesystem.properties;

import java.net.URI;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/** Pure GCS routing signals shared by filesystem binding, authentication and endpoint admission. */
public final class GcsEndpointProperties {
    public static final String CREDENTIAL_PROVIDER_TYPE = "gs.credential_provider_type";
    public static final String IMPERSONATION_SERVICE_ACCOUNT = "gs.impersonation_service_account";

    private static final Pattern SERVICE_HOST = Pattern.compile(
            "(?:storage\\.googleapis\\.com|[a-z0-9-]+-storage\\.googleapis\\.com|"
                    + "storage\\.[a-z0-9-]+\\.rep\\.googleapis\\.com)", Pattern.CASE_INSENSITIVE);
    private static final Pattern STORAGE_HOST = Pattern.compile(
            "(?:[a-z0-9-]+\\.)*" + SERVICE_HOST.pattern(), Pattern.CASE_INSENSITIVE);

    private GcsEndpointProperties() {
    }

    public static boolean hasExplicitS3Request(Map<String, String> properties) {
        return "S3".equalsIgnoreCase(properties.get("provider"))
                || "true".equalsIgnoreCase(properties.get("fs.s3.support"));
    }

    public static boolean guessIsGcs(Map<String, String> properties) {
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey().toLowerCase(Locale.ROOT);
            String value = entry.getValue();
            if ("provider".equals(key) && ("GCP".equalsIgnoreCase(value) || "GCS".equalsIgnoreCase(value))) {
                return true;
            }
            if (CREDENTIAL_PROVIDER_TYPE.equals(key) || IMPERSONATION_SERVICE_ACCOUNT.equals(key)) {
                return true;
            }
            if (("uri".equals(key) || "warehouse".equals(key))
                    && value != null && value.regionMatches(true, 0, "gs://", 0, 5)) {
                return true;
            }
            if ("gs.endpoint".equals(key) && value != null && !value.isBlank()) {
                return true;
            }
            if (("s3.endpoint".equals(key) || "aws_endpoint".equals(key) || "endpoint".equals(key))
                    && value != null && isGcsEndpoint(value)) {
                return true;
            }
        }
        return false;
    }

    public static boolean isGcsEndpoint(String endpoint) {
        try {
            String host = URI.create(endpoint.contains("://") ? endpoint : "https://" + endpoint).getHost();
            return host != null && isGcsHost(host);
        } catch (IllegalArgumentException e) {
            // A malformed URI cannot select the GCS filesystem.
            return false;
        }
    }

    public static boolean isGcsHost(String host) {
        return STORAGE_HOST.matcher(host).matches();
    }

    public static boolean isServiceBaseHost(String host) {
        return SERVICE_HOST.matcher(host).matches();
    }
}
