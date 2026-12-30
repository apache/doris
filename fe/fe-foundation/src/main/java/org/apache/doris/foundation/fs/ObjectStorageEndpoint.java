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

package org.apache.doris.foundation.fs;

/** Resolves the HTTP scheme for FE S3-compatible clients before handing the endpoint to their SDK. */
public final class ObjectStorageEndpoint {
    // FE publishes its startup configuration here because filesystem plugins cannot depend on FE Config.
    public static final String DEFAULT_SCHEME_PROPERTY = "doris.s3.client.http.scheme";

    private ObjectStorageEndpoint() {
    }

    /** Older hosts do not publish a scheme. A null fallback leaves the choice to the SDK. */
    public static String resolveForPlugin(String endpoint, String legacyDefaultScheme) {
        return resolve(endpoint, System.getProperty(DEFAULT_SCHEME_PROPERTY, legacyDefaultScheme));
    }

    public static String resolve(String endpoint, String defaultScheme) {
        if (defaultScheme == null || endpoint.regionMatches(true, 0, "http://", 0, 7)
                || endpoint.regionMatches(true, 0, "https://", 0, 8)) {
            return endpoint;
        }
        return defaultScheme + "://" + endpoint;
    }
}
