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


package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.DorisConnectorException;

import io.delta.kernel.defaults.engine.fileio.FileIO;
import io.delta.kernel.engine.Engine;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Locale;
import java.util.Set;

/** Storage coordinates only: never include credentials or a catalog's logical table name. */
final class DeltaLakePhysicalLocation {
    private DeltaLakePhysicalLocation() {
    }

    static String of(DeltaLakeTableReference reference, DeltaLakeRuntime runtime) {
        Engine engine = runtime.engine(reference);
        // Production engines expose the actual FileIO, including UC's isolated vended configuration.
        // Test engines based on DefaultEngine use the configured runtime FileIO.
        FileIO io = engine instanceof DeltaLakeEngine delta ? delta.fileIO() : runtime.fileIO();
        return of(reference.path, io);
    }

    static String of(String location, FileIO io) {
        try {
            URI uri = new Path(location).makeQualified(
                    URI.create(io.getConf("fs.defaultFS").orElse("file:///")), new Path("/")).toUri();
            String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
            if ("file".equals(scheme)) {
                return java.nio.file.Path.of(uri).toRealPath().toUri().toString();
            }
            if ("s3".equals(scheme) || "s3a".equals(scheme) || "s3n".equals(scheme)) {
                String bucket = uri.getHost();
                if (bucket == null) {
                    throw new IllegalArgumentException("Invalid S3 bucket authority");
                }
                // s3n is an alias only when configured to use the same supported S3A backend.
                if ("s3n".equals(scheme) && !"org.apache.hadoop.fs.s3a.S3AFileSystem"
                        .equals(io.getConf("fs.s3n.impl").orElse(""))) {
                    throw new DorisConnectorException("Delta Lake s3n requires the S3A filesystem implementation");
                }
                String endpoint = endpoint(io, bucket);
                String path = new URI("s3", null, bucket, uri.getPort(), uri.getPath(), null, null).toString();
                return endpoint.length() + ":" + endpoint + path;
            }
            // Azure uses container@account as the authority, not as a credential. Preserve it, and
            // preserve Hadoop logical nameservices even when they are not DNS hostnames.
            if (uri.getUserInfo() != null && !Set.of("abfs", "abfss", "wasb", "wasbs").contains(scheme)) {
                throw new IllegalArgumentException("Credential-bearing filesystem location");
            }
            return uri.toString();
        } catch (IOException | IllegalArgumentException | URISyntaxException failure) {
            // Do not expose endpoint userinfo, credentials or malformed configuration in diagnostics.
            throw new DorisConnectorException("Cannot resolve Delta Lake physical table location");
        }
    }

    private static String endpoint(FileIO io, String bucket) throws URISyntaxException {
        String prefix = "fs.s3a.bucket." + bucket + ".";
        String configured = io.getConf(prefix + "endpoint").orElseGet(() -> io.getConf("fs.s3a.endpoint").orElse(""))
                .trim();
        if (configured.isEmpty()) {
            return "aws-default";
        }
        boolean ssl = Boolean.parseBoolean(io.getConf(prefix + "connection.ssl.enabled")
                .orElseGet(() -> io.getConf("fs.s3a.connection.ssl.enabled").orElse("true")));
        URI uri = new URI(configured.contains("://") ? configured : (ssl ? "https://" : "http://") + configured);
        String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
        if (uri.getHost() == null || !("https".equals(scheme) || "http".equals(scheme))
                || uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw new IllegalArgumentException("Invalid S3 endpoint");
        }
        String host = uri.getHost().toLowerCase(Locale.ROOT);
        int port = uri.getPort();
        if (("https".equals(scheme) && port == 443) || ("http".equals(scheme) && port == 80)) {
            port = -1;
        }
        String path = uri.getPath();
        return new URI(scheme, null, host, port, "/".equals(path) ? null : path, null, null).toString();
    }
}
