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

package org.apache.doris.catalog;

import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.MetaServiceProxy;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.datasource.storage.StorageAdapter;
import org.apache.doris.filesystem.properties.S3CompatibleFileSystemProperties;
import org.apache.doris.filesystem.spi.ObjectStorageUri;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.service.FrontendOptions;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.net.URI;
import java.time.Instant;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/** Per-FE snapshot of internal object storage targets. Never retain the credentials returned by MS. */
public final class InternalBucketProtection {
    private static final Logger LOG = LogManager.getLogger(InternalBucketProtection.class);
    private static final String DENIED = "Direct access to an internal storage bucket is forbidden";
    private static final int MAX_MISSED_CHECKS = 3;

    private record Bucket(String endpoint, String name) {}

    private record Snapshot(Set<String> ids, Set<Bucket> vaults, Set<Bucket> legacy, Instant expiresAt) {
        static Snapshot unavailable() {
            return new Snapshot(Set.of(), Set.of(), Set.of(), Instant.EPOCH);
        }
    }

    private final AtomicReference<Snapshot> snapshot = new AtomicReference<>(Snapshot.unavailable());

    public static boolean enabled() {
        return Config.enable_internal_bucket_protection && Config.isCloudMode();
    }

    // Capture the snapshot before getInstance so the same check covers both MS requests.
    public Consumer<Cloud.InstanceInfoPB> beginRefresh() {
        Snapshot before = snapshot.get();
        return instance -> {
            if (enabled()) {
                refresh(instance, before);
            }
        };
    }

    private void refresh(Cloud.InstanceInfoPB instance, Snapshot previous) {
        try {
            Set<String> ids = Set.copyOf(instance.getResourceIdsList());
            Set<Bucket> vaults = previous.vaults;
            // S3 vault endpoints and buckets cannot be altered. A rename or key rotation needs no RPC.
            if (!ids.equals(previous.ids)) {
                Snapshot loading = Snapshot.unavailable();
                if (!snapshot.compareAndSet(previous, loading)) {
                    return;
                }
                previous = loading;
                Cloud.GetObjStoreInfoResponse response = MetaServiceProxy.getInstance().getObjStoreInfo(
                        Cloud.GetObjStoreInfoRequest.newBuilder()
                                .setRequestIp(FrontendOptions.getLocalHostAddressCached()).build());
                if (!response.getStatus().hasCode() || response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
                    LOG.warn("Failed to refresh internal buckets: {}", response.getStatus().getCode());
                    return;
                }
                Set<String> loadedIds = new HashSet<>();
                Set<Bucket> loaded = new HashSet<>();
                for (Cloud.StorageVaultPB vault : response.getStorageVaultList()) {
                    loadedIds.add(vault.getId());
                    if (vault.hasObjInfo()) {
                        addBuckets(loaded, vault.getObjInfo());
                    } else if (!vault.hasHdfsInfo()) {
                        LOG.warn("Missing storage details for vault {}", vault.getId());
                        return;
                    }
                }
                if (!loadedIds.equals(ids)) {
                    // A concurrent DDL changed the set between getInstance and getObjStoreInfo.
                    LOG.warn("Storage vault IDs changed during internal bucket refresh, retrying next cycle");
                    return;
                }
                vaults = Set.copyOf(loaded);
            }
            Set<Bucket> legacy = new HashSet<>();
            for (Cloud.ObjectStoreInfoPB info : instance.getObjInfoList()) {
                addBuckets(legacy, info);
            }
            Instant expires = Instant.now().plusSeconds(
                    MAX_MISSED_CHECKS * (long) Config.cloud_cluster_check_interval_second);
            // A local CREATE that completed during the RPC must not be overwritten by an older response.
            snapshot.compareAndSet(previous, new Snapshot(ids, vaults, Set.copyOf(legacy), expires));
        } catch (RpcException | IllegalArgumentException e) {
            snapshot.compareAndSet(previous, Snapshot.unavailable());
            LOG.warn("Failed to refresh internal bucket metadata", e);
        }
    }

    void onCreate(String id, Cloud.ObjectStoreInfoPB info) {
        if (!enabled()) {
            return;
        }
        Set<Bucket> added = new HashSet<>();
        try {
            addBuckets(added, info);
        } catch (IllegalArgumentException e) {
            // MS has already committed the CREATE. Prevent direct access until a full refresh succeeds.
            snapshot.set(Snapshot.unavailable());
            LOG.warn("Invalid bucket metadata for new storage vault {}", id, e);
            return;
        }
        snapshot.updateAndGet(old -> {
            Set<Bucket> vaults = new HashSet<>(old.vaults);
            vaults.addAll(added);
            return new Snapshot(ImmutableSet.<String>builder().addAll(old.ids).add(id).build(),
                    Set.copyOf(vaults), old.legacy, old.expiresAt);
        });
    }

    private static void addBuckets(Set<Bucket> buckets, Cloud.ObjectStoreInfoPB info) {
        if (info.getBucket().isBlank()) {
            throw new IllegalArgumentException("Missing internal storage bucket");
        }
        buckets.add(new Bucket(endpoint(info.getEndpoint()), info.getBucket()));
        if (!info.getExternalEndpoint().isBlank()) {
            buckets.add(new Bucket(endpoint(info.getExternalEndpoint()), info.getBucket()));
        }
    }

    private static String endpoint(String address) {
        URI uri = URI.create(address.contains("://") ? address : "https://" + address);
        if (uri.getHost() == null) {
            throw new IllegalArgumentException("Invalid storage endpoint");
        }
        String host = StringUtils.removeEnd(uri.getHost().toLowerCase(Locale.ROOT), ".");
        int port = uri.getPort();
        if (port == -1 || (port == 443 && "https".equalsIgnoreCase(uri.getScheme()))
                || (port == 80 && "http".equalsIgnoreCase(uri.getScheme()))) {
            return host;
        }
        return host + ":" + port;
    }

    private static Snapshot current() throws AnalysisException {
        Snapshot current = Env.getCurrentEnv().getStorageVaultMgr().getInternalBuckets().snapshot.get();
        if (!Instant.now().isBefore(current.expiresAt)) {
            throw new AnalysisException("Internal bucket metadata is unavailable, retry after the next refresh");
        }
        return current;
    }

    public static void checkAccess(StorageAdapter storage, String normalizedPath) throws AnalysisException {
        if (!enabled()) {
            return;
        }
        Snapshot current = current();
        try {
            String address = storage.getSpiProperties() instanceof S3CompatibleFileSystemProperties s3
                    ? s3.getEndpoint() : storage.getBackendConfigProperties().get("AWS_ENDPOINT");
            if (StringUtils.isBlank(address)) {
                throw new AnalysisException("Cannot determine the object storage endpoint");
            }
            Bucket target = new Bucket(endpoint(address), ObjectStorageUri.parse(normalizedPath, false).bucket());
            if (current.vaults.contains(target) || current.legacy.contains(target)) {
                throw new AnalysisException(DENIED);
            }
        } catch (IllegalArgumentException e) {
            throw new AnalysisException("Invalid object storage target", e);
        }
    }

    public static void checkHttpAccess(String url) throws AnalysisException {
        if (!enabled()) {
            return;
        }
        Snapshot current = current();
        URI uri = URI.create(url);
        String host = endpoint(url);
        String bucket = StringUtils.substringBefore(StringUtils.stripStart(uri.getPath(), "/"), "/");
        // Match both addressing styles, including dotted bucket names and non-default ports.
        for (Bucket target : Iterables.concat(current.vaults, current.legacy)) {
            if ((target.endpoint.equals(host) && target.name.equals(bucket))
                    || host.equalsIgnoreCase(target.name + "." + target.endpoint)) {
                throw new AnalysisException(DENIED);
            }
        }
    }
}
