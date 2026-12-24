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

package org.apache.doris.fs;

import org.apache.doris.common.Config;
import org.apache.doris.filesystem.DorisInputFile;
import org.apache.doris.filesystem.DorisOutputFile;
import org.apache.doris.filesystem.FileIterator;
import org.apache.doris.filesystem.FileSystem;
import org.apache.doris.filesystem.FileSystemType;
import org.apache.doris.filesystem.GlobListing;
import org.apache.doris.filesystem.Location;
import org.apache.doris.filesystem.capability.Capability;
import org.apache.doris.filesystem.properties.FileSystemProperties;
import org.apache.doris.filesystem.properties.S3CompatibleFileSystemProperties;
import org.apache.doris.filesystem.properties.StorageKind;
import org.apache.doris.filesystem.properties.StorageProperties;
import org.apache.doris.filesystem.spi.FileSystemProvider;
import org.apache.doris.filesystem.spi.ObjStorage;
import org.apache.doris.filesystem.spi.RemoteObject;
import org.apache.doris.filesystem.spi.RemoteObjects;
import org.apache.doris.filesystem.spi.S3CompatibleFileSystem;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

public class FileSystemFactoryBindAllTest {

    @AfterEach
    public void resetFactoryState() {
        // bindAllStorageProperties / initPluginManager mutate static state; restore the default.
        FileSystemFactory.initPluginManager(null);
        FileSystemFactory.clearProviderCache();
    }

    @Test
    public void bindAllStorageProperties_delegatesToLivePluginManager() {
        // Production path: a plugin-loaded manager is set at FE startup; bindAllStorageProperties must
        // delegate to its bindAll (the only place the runtime object-store directory plugins live).
        FileSystemProperties bound = new FakeFsProps();
        FileSystemPluginManager mgr = new FileSystemPluginManager();
        mgr.registerProvider(supportingProvider(bound));
        FileSystemFactory.initPluginManager(mgr);

        List<StorageProperties> result = FileSystemFactory.bindAllStorageProperties(new HashMap<>());

        Assertions.assertEquals(1, result.size());
        Assertions.assertSame(bound, result.get(0));
    }

    @Test
    public void bindAllStorageProperties_fallsBackToServiceLoaderWhenNoManager() {
        // Migration / unit-test path: no live manager -> ServiceLoader fallback (mirrors getFileSystem).
        // No object-store binding provider is on fe-core's unit-test classpath, so the result is empty,
        // but it must never be null or throw.
        FileSystemFactory.clearProviderCache();
        List<StorageProperties> result = FileSystemFactory.bindAllStorageProperties(new HashMap<>());
        Assertions.assertNotNull(result);
    }

    @ParameterizedTest
    @CsvSource({"true, true", "true, false", "false, true", "false, false"})
    public void creationKeepsBindingAndReadsRuntimeHeadOptionsWithoutRecreatingStorage(
            boolean typed, boolean liveManager)
            throws Exception {
        S3CompatibleFileSystemProperties bound = Mockito.mock(S3CompatibleFileSystemProperties.class);
        Mockito.when(bound.providerName()).thenReturn("CUSTOM_S3");
        ObjStorage<?> storage = mockTwoKeyStorage();
        S3CompatibleFileSystem expected = new S3CompatibleFileSystem(storage, false, Set.of("s3")) {};
        AtomicInteger creates = new AtomicInteger();
        FileSystemProvider<S3CompatibleFileSystemProperties> provider =
                customS3Provider(bound, expected, typed, creates);
        registerSingleProvider(provider, liveManager);

        boolean oldSkipList = Config.s3_skip_list_for_deterministic_path;
        int oldMaxPaths = Config.s3_head_request_max_paths;
        Location twoKeys = Location.of("s3://bucket/{a,b}.csv");
        try (FileSystem fs = typed ? FileSystemFactory.getFileSystem(bound)
                : FileSystemFactory.getFileSystem(Map.of())) {
            Assertions.assertSame(expected, fs);
            assertRuntimeHeadOptionsThreshold(fs, storage, twoKeys);
            Assertions.assertEquals(1, creates.get());
            Mockito.verify(storage, Mockito.never()).close();
        } finally {
            Config.s3_skip_list_for_deterministic_path = oldSkipList;
            Config.s3_head_request_max_paths = oldMaxPaths;
        }
        Mockito.verify(storage).close();
    }

    @Test
    public void forwardingProviderPropagatesRuntimeHeadOptionsViaCapability() throws Exception {
        S3CompatibleFileSystemProperties bound = Mockito.mock(S3CompatibleFileSystemProperties.class);
        Mockito.when(bound.providerName()).thenReturn("CUSTOM_S3");
        ObjStorage<?> storage = mockTwoKeyStorage();
        S3CompatibleFileSystem inner = new S3CompatibleFileSystem(storage, false, Set.of("s3")) {};
        FileSystem wrapper = new ForwardingFileSystem(inner);
        AtomicInteger creates = new AtomicInteger();
        registerSingleProvider(customS3Provider(bound, wrapper, true, creates), true);

        boolean oldSkipList = Config.s3_skip_list_for_deterministic_path;
        int oldMaxPaths = Config.s3_head_request_max_paths;
        try (FileSystem fs = FileSystemFactory.getFileSystem(bound)) {
            Assertions.assertSame(wrapper, fs);
            assertRuntimeHeadOptionsThreshold(fs, storage, Location.of("s3://bucket/{a,b}.csv"));
            Assertions.assertEquals(1, creates.get());
            Mockito.verify(storage, Mockito.never()).close();
        } finally {
            Config.s3_skip_list_for_deterministic_path = oldSkipList;
            Config.s3_head_request_max_paths = oldMaxPaths;
        }
        Mockito.verify(storage).close();
    }

    private static ObjStorage<?> mockTwoKeyStorage() throws IOException {
        ObjStorage<?> storage = Mockito.mock(ObjStorage.class);
        RemoteObject a = new RemoteObject("a.csv", "a.csv", null, 7L, 123L);
        RemoteObject b = new RemoteObject("b.csv", "b.csv", null, 9L, 456L);
        Mockito.when(storage.headObject("s3://bucket/a.csv")).thenReturn(a);
        Mockito.when(storage.headObject("s3://bucket/b.csv")).thenReturn(b);
        Mockito.when(storage.listObjectsWithOptions(Mockito.eq("s3://bucket/a.csv"), Mockito.any()))
                .thenReturn(new RemoteObjects(List.of(a), false, null));
        Mockito.when(storage.listObjectsWithOptions(Mockito.eq("s3://bucket/b.csv"), Mockito.any()))
                .thenReturn(new RemoteObjects(List.of(b), false, null));
        return storage;
    }

    private static FileSystemProvider<S3CompatibleFileSystemProperties> customS3Provider(
            S3CompatibleFileSystemProperties bound, FileSystem returnedFs, boolean typed, AtomicInteger creates) {
        return new FileSystemProvider<S3CompatibleFileSystemProperties>() {
            @Override
            public String name() {
                return "CUSTOM_S3";
            }

            @Override
            public boolean supports(Map<String, String> properties) {
                Assertions.assertFalse(typed, "Typed bindings must not trigger provider reselection");
                return true;
            }

            @Override
            public S3CompatibleFileSystemProperties bind(Map<String, String> properties) {
                throw new AssertionError("The original typed binding must not be reparsed");
            }

            @Override
            public FileSystem create(S3CompatibleFileSystemProperties properties) {
                Assertions.assertSame(bound, properties);
                creates.incrementAndGet();
                return returnedFs;
            }

            @Override
            public FileSystem create(Map<String, String> properties) {
                Assertions.assertFalse(properties.containsKey("s3_head_request_max_paths"));
                creates.incrementAndGet();
                return returnedFs;
            }
        };
    }

    private static void registerSingleProvider(
            FileSystemProvider<?> provider, boolean liveManager) throws Exception {
        if (liveManager) {
            FileSystemPluginManager manager = new FileSystemPluginManager();
            manager.registerProvider(provider);
            FileSystemFactory.initPluginManager(manager);
        } else {
            Field providers = FileSystemFactory.class.getDeclaredField("cachedProviders");
            providers.setAccessible(true);
            providers.set(null, List.of(provider));
        }
    }

    private static void assertRuntimeHeadOptionsThreshold(
            FileSystem fs, ObjStorage<?> storage, Location twoKeys) throws IOException {
        Config.s3_skip_list_for_deterministic_path = true;
        Config.s3_head_request_max_paths = 2;
        Assertions.assertEquals(2, fs.globListWithLimit(twoKeys, null, 0, 0).getFiles().size());
        Mockito.verify(storage, Mockito.times(1)).headObject("s3://bucket/a.csv");
        Mockito.verify(storage, Mockito.times(1)).headObject("s3://bucket/b.csv");
        Mockito.verify(storage, Mockito.never()).listObjectsWithOptions(Mockito.anyString(), Mockito.any());

        // Lowering the positive bound below the pattern's 2 keys must immediately switch to LIST.
        for (int listBound : new int[] {1, 0, -1}) {
            Config.s3_head_request_max_paths = listBound;
            Assertions.assertEquals(2, fs.globListWithLimit(twoKeys, null, 0, 0).getFiles().size());
        }
        Config.s3_skip_list_for_deterministic_path = false;
        Config.s3_head_request_max_paths = 2;
        Assertions.assertEquals(2, fs.globListWithLimit(twoKeys, null, 0, 0).getFiles().size());
        Mockito.verify(storage, Mockito.times(1)).headObject("s3://bucket/a.csv");
        Mockito.verify(storage, Mockito.times(1)).headObject("s3://bucket/b.csv");
        Mockito.verify(storage, Mockito.times(8)).listObjectsWithOptions(Mockito.anyString(), Mockito.any());

        Config.s3_skip_list_for_deterministic_path = true;
        Assertions.assertEquals(2, fs.globListWithLimit(twoKeys, null, 0, 0).getFiles().size());
        Mockito.verify(storage, Mockito.times(2)).headObject("s3://bucket/a.csv");
        Mockito.verify(storage, Mockito.times(2)).headObject("s3://bucket/b.csv");
    }

    private static final class ForwardingFileSystem implements FileSystem {
        private final FileSystem delegate;

        private ForwardingFileSystem(FileSystem delegate) {
            this.delegate = delegate;
        }

        @Override
        public <T extends Capability> Optional<T> capability(Class<T> capabilityType) {
            return delegate.capability(capabilityType);
        }

        @Override
        public boolean exists(Location location) throws IOException {
            return delegate.exists(location);
        }

        @Override
        public void mkdirs(Location location) throws IOException {
            delegate.mkdirs(location);
        }

        @Override
        public void delete(Location location, boolean recursive) throws IOException {
            delegate.delete(location, recursive);
        }

        @Override
        public void rename(Location src, Location dst) throws IOException {
            delegate.rename(src, dst);
        }

        @Override
        public FileIterator list(Location location) throws IOException {
            return delegate.list(location);
        }

        @Override
        public DorisInputFile newInputFile(Location location) throws IOException {
            return delegate.newInputFile(location);
        }

        @Override
        public DorisOutputFile newOutputFile(Location location) throws IOException {
            return delegate.newOutputFile(location);
        }

        @Override
        public GlobListing globListWithLimit(Location path, String startAfter, long maxBytes, long maxFiles)
                throws IOException {
            return delegate.globListWithLimit(path, startAfter, maxBytes, maxFiles);
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    private static FileSystemProvider<FileSystemProperties> supportingProvider(FileSystemProperties bound) {
        return new FileSystemProvider<FileSystemProperties>() {
            @Override
            public boolean supports(Map<String, String> properties) {
                return true;
            }

            @Override
            public boolean supportsGuess(Map<String, String> properties) {
                // Out-of-tree providers are selected by supportsExplicit/supportsGuess since upstream
                // #66004 tightened FileSystemPluginManager.bindAll; supports() alone only feeds
                // createFileSystem(Map) and is warned about, so it would never reach bind() here.
                return true;
            }

            @Override
            public FileSystemProperties bind(Map<String, String> properties) {
                return bound;
            }

            @Override
            public FileSystem create(Map<String, String> properties) {
                return null;
            }

            @Override
            public String name() {
                return "fake";
            }
        };
    }

    private static final class FakeFsProps implements FileSystemProperties {
        @Override
        public String providerName() {
            return "FAKE";
        }

        @Override
        public StorageKind kind() {
            return null;
        }

        @Override
        public FileSystemType type() {
            return null;
        }

        @Override
        public Map<String, String> rawProperties() {
            return Collections.emptyMap();
        }

        @Override
        public Map<String, String> matchedProperties() {
            return Collections.emptyMap();
        }
    }
}
