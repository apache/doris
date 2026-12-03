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

package org.apache.doris.filesystem.spi;

import java.util.Map;
import java.util.Optional;

/** Compatibility entry point for extensions using the original SPI parser name. */
public final class LegacyS3Uri {
    public static final String URI_KEY = org.apache.doris.filesystem.properties.LegacyS3Uri.URI_KEY;

    // Keep the parser below SPI so admission can reuse it without an API-to-SPI dependency cycle.
    // This facade preserves the existing class and method descriptors for installed extensions.
    private final org.apache.doris.filesystem.properties.LegacyS3Uri delegate;

    private LegacyS3Uri(org.apache.doris.filesystem.properties.LegacyS3Uri delegate) {
        this.delegate = delegate;
    }

    public static LegacyS3Uri create(String location, boolean isPathStyle, boolean forceParsingByStandardUri) {
        return new LegacyS3Uri(org.apache.doris.filesystem.properties.LegacyS3Uri.create(
                location, isPathStyle, forceParsingByStandardUri));
    }

    public static String constructEndpointFromUri(Map<String, String> props,
            String stringUsePathStyle, String stringForceParsingByStandardUri) {
        return org.apache.doris.filesystem.properties.LegacyS3Uri.constructEndpointFromUri(
                props, stringUsePathStyle, stringForceParsingByStandardUri);
    }

    public static String deriveEndpointQuietly(Map<String, String> props,
            String stringUsePathStyle, String stringForceParsingByStandardUri) {
        return org.apache.doris.filesystem.properties.LegacyS3Uri.deriveEndpointQuietly(
                props, stringUsePathStyle, stringForceParsingByStandardUri);
    }

    public String getBucket() {
        return delegate.getBucket();
    }

    public String getKey() {
        return delegate.getKey();
    }

    public Optional<String> getEndpoint() {
        return delegate.getEndpoint();
    }

    public Optional<String> getRegion() {
        return delegate.getRegion();
    }
}
