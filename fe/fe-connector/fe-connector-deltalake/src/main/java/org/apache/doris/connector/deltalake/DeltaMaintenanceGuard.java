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

import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Excludes overlapping Doris maintenance operations on the same physical Delta log, across
 * catalog aliases and FE processes. Each owner publishes a unique marker before listing the
 * directory. With consistent listing, a later owner must see the earlier marker until it exits.
 * Simultaneous contenders may both fail. Unique names make cleanup retries safe for the next owner.
 */
final class DeltaMaintenanceGuard implements AutoCloseable {
    private static final Logger LOG = LogManager.getLogger(DeltaMaintenanceGuard.class);
    private static final String PREFIX = "active-";

    private final DeltaLakeFileIO io;
    private final Path marker;
    private boolean retain;

    private DeltaMaintenanceGuard(DeltaLakeFileIO io, Path marker) {
        this.io = io;
        this.marker = marker;
    }

    static DeltaMaintenanceGuard acquire(DeltaLakeFileIO io, String root, String operation, long version)
            throws IOException {
        Path directory = new Path(root, "_delta_log/_doris_maintenance");
        Path marker = new Path(directory, PREFIX + operation + "-v" + version + "-" + UUID.randomUUID());
        var guard = new DeltaMaintenanceGuard(io, marker);
        try {
            try (var out = io.openWrite(marker.toString(), true, false, false)) {
                out.write(operation.getBytes(StandardCharsets.UTF_8));
            }
            boolean visible = false;
            try (var entries = io.listFrom(new Path(directory, PREFIX).toString())) {
                while (entries.hasNext()) {
                    Path other = new Path(entries.next().getPath());
                    if (other.getName().equals(marker.getName())) {
                        visible = true;
                    } else if (other.getName().startsWith(PREFIX)) {
                        throw new DorisConnectorException("Concurrent Delta maintenance at " + other
                                + ". Retry after completion. Verify abandoned operations before removing a marker.");
                    }
                }
            }
            if (!visible) {
                throw new IOException("Delta maintenance marker is missing from the listing: " + marker);
            }
            return guard;
        } catch (IOException | RuntimeException | Error failure) {
            guard.close();
            throw failure;
        }
    }

    void retainForRecovery() {
        // Time-based expiry cannot distinguish a stalled writer from an abandoned one.
        retain = true;
        LOG.warn("Retaining Delta maintenance marker {} until the operation outcome is verified", marker);
    }

    @Override
    public void close() {
        if (retain) {
            return;
        }
        boolean interrupted = Thread.interrupted();
        try {
            if (!io.delete(marker.toString())) {
                LOG.warn("Could not remove Delta maintenance marker {}", marker);
            }
        } catch (IOException | RuntimeException failure) {
            // Cleanup must not turn a confirmed commit into a retryable failure.
            LOG.warn("Could not remove Delta maintenance marker {}", marker, failure);
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
