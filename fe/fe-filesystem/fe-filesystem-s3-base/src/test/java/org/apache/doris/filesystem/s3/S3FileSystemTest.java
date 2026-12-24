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

package org.apache.doris.filesystem.s3;

import org.apache.doris.filesystem.DorisOutputFile;
import org.apache.doris.filesystem.FileEntry;
import org.apache.doris.filesystem.GlobListing;
import org.apache.doris.filesystem.Location;
import org.apache.doris.filesystem.spi.ObjectListOptions;
import org.apache.doris.filesystem.spi.ObjectStorageUri;
import org.apache.doris.filesystem.spi.RemoteObject;
import org.apache.doris.filesystem.spi.RemoteObjects;
import org.apache.doris.filesystem.spi.RequestBody;
import org.apache.doris.filesystem.spi.S3CompatibleFileSystem.DeterministicHeadOptions;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Unit tests for {@link S3FileSystem} using a mock {@link S3ObjStorage}.
 * No real AWS credentials or S3 connectivity required.
 */
class S3FileSystemTest {

    private S3ObjStorage mockStorage;
    private S3FileSystem fs;

    @BeforeEach
    void setUp() throws IOException {
        mockStorage = Mockito.mock(S3ObjStorage.class);
        bridgeListOptionsToLegacyStubs();
        fs = newFileSystemWithDeterministicHeadOptions(false, 100, false);
    }

    private void bridgeListOptionsToLegacyStubs() throws IOException {
        Mockito.doAnswer(invocation -> {
            String remotePath = invocation.getArgument(0);
            ObjectListOptions options = invocation.getArgument(1);
            if (options == null) {
                return mockStorage.listObjects(remotePath, (String) null);
            }
            if (options.delimiter() != null) {
                return mockStorage.listObjectsNonRecursive(remotePath, options.continuationToken());
            }
            if (options.maxKeys() > 0) {
                return mockStorage.listObjects(remotePath, options.continuationToken(), options.maxKeys());
            }
            return mockStorage.listObjects(remotePath, options.continuationToken());
        }).when(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.anyString(), ArgumentMatchers.<ObjectListOptions>any());
    }

    private void mockSingleObjectListWithStartAfter(String listUri, String key, long size) throws IOException {
        Mockito.doAnswer(invocation -> {
            ObjectListOptions options = invocation.getArgument(1);
            String startAfter = options.startAfter();
            if (startAfter != null && !startAfter.isEmpty() && compareUtf8Binary(key, startAfter) <= 0) {
                return new RemoteObjects(List.of(), false, null);
            }
            return new RemoteObjects(
                    List.of(new RemoteObject(key, key.substring(key.lastIndexOf('/') + 1), null, size, 0L)),
                    false, null);
        }).when(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq(listUri), ArgumentMatchers.<ObjectListOptions>any());
    }

    private static int compareUtf8Binary(String left, String right) {
        byte[] leftBytes = left.getBytes(StandardCharsets.UTF_8);
        byte[] rightBytes = right.getBytes(StandardCharsets.UTF_8);
        int commonLength = Math.min(leftBytes.length, rightBytes.length);
        for (int i = 0; i < commonLength; i++) {
            int result = Integer.compare(
                    Byte.toUnsignedInt(leftBytes[i]), Byte.toUnsignedInt(rightBytes[i]));
            if (result != 0) {
                return result;
            }
        }
        return Integer.compare(leftBytes.length, rightBytes.length);
    }

    private S3FileSystem newFileSystemWithDeterministicHeadOptions(
            boolean enabled, int maxPaths, boolean usePathStyle) {
        Mockito.when(mockStorage.isUsePathStyle()).thenReturn(usePathStyle);
        S3FileSystem fileSystem = new S3FileSystem(mockStorage);
        fileSystem.setDeterministicHeadOptionsSupplier(() -> new DeterministicHeadOptions(enabled, maxPaths));
        return fileSystem;
    }

    private void verifyNoListObjectsWithOptions() throws IOException {
        Mockito.verify(mockStorage, Mockito.never()).listObjectsWithOptions(
                ArgumentMatchers.anyString(), ArgumentMatchers.<ObjectListOptions>any());
    }

    // ------------------------------------------------------------------
    // exists() (inherited from ObjFileSystem)
    // ------------------------------------------------------------------

    @Test
    void exists_returnsTrueWhenHeadObjectSucceeds() throws IOException {
        Mockito.when(mockStorage.headObject("s3://bucket/key"))
                .thenReturn(new RemoteObject("key", "key", null, 100L, 0L));

        Assertions.assertTrue(fs.exists(Location.of("s3://bucket/key")));
    }

    @Test
    void exists_returnsFalseForFileNotFoundException() throws IOException {
        Mockito.when(mockStorage.headObject("s3://bucket/missing"))
                .thenThrow(new FileNotFoundException("not found"));
        // exists() falls back to a 1-key prefix probe for marker-less directories.
        Mockito.when(mockStorage.listObjects(
                ArgumentMatchers.eq("s3://bucket/missing/"),
                ArgumentMatchers.isNull(), ArgumentMatchers.eq(1)))
                .thenReturn(new RemoteObjects(List.of(), false, null));

        Assertions.assertFalse(fs.exists(Location.of("s3://bucket/missing")));
    }

    @Test
    void exists_rethrowsPlain404IOException() throws IOException {
        IOException io404 = new IOException("HTTP 404 Not Found");
        Mockito.doThrow(io404).when(mockStorage).headObject("s3://bucket/gone");

        IOException thrown = Assertions.assertThrows(IOException.class,
                () -> fs.exists(Location.of("s3://bucket/gone")));
        Assertions.assertEquals(io404, thrown);
    }

    // ------------------------------------------------------------------
    // mkdirs()
    // ------------------------------------------------------------------

    @Test
    void mkdirs_putsZeroByteMarkerWithTrailingSlashAndParentMarkers() throws IOException {
        // Nothing exists: HEAD on every probed URI returns 404 → FileNotFoundException.
        Mockito.when(mockStorage.headObject(ArgumentMatchers.anyString()))
                .thenThrow(new FileNotFoundException("missing"));

        fs.mkdirs(Location.of("s3://bucket/dir/subdir"));

        // Both the leaf marker and the missing parent marker must be PUT (top-down).
        org.mockito.InOrder inOrder = Mockito.inOrder(mockStorage);
        inOrder.verify(mockStorage).putObject(ArgumentMatchers.eq("s3://bucket/dir/"),
                ArgumentMatchers.any(RequestBody.class));
        inOrder.verify(mockStorage).putObject(ArgumentMatchers.eq("s3://bucket/dir/subdir/"),
                ArgumentMatchers.any(RequestBody.class));
        Mockito.verify(mockStorage, Mockito.times(2)).putObject(
                ArgumentMatchers.anyString(), ArgumentMatchers.any(RequestBody.class));
    }

    @Test
    void mkdirs_doesNotDoubleSlashIfAlreadyPresent() throws IOException {
        Mockito.when(mockStorage.headObject(ArgumentMatchers.anyString()))
                .thenThrow(new FileNotFoundException("missing"));

        fs.mkdirs(Location.of("s3://bucket/dir/"));

        // Single-level dir under bucket root has no parent ancestor to create.
        Mockito.verify(mockStorage).putObject(ArgumentMatchers.eq("s3://bucket/dir/"),
                ArgumentMatchers.any(RequestBody.class));
        Mockito.verify(mockStorage, Mockito.times(1)).putObject(
                ArgumentMatchers.anyString(), ArgumentMatchers.any(RequestBody.class));
    }

    @Test
    void mkdirs_isIdempotentWhenMarkerAlreadyExists() throws IOException {
        // HEAD on the marker succeeds → return without PUT.
        Mockito.when(mockStorage.headObject("s3://bucket/dir/sub/"))
                .thenReturn(new RemoteObject("dir/sub/", "", null, 0L, 0L));

        fs.mkdirs(Location.of("s3://bucket/dir/sub"));

        Mockito.verify(mockStorage, Mockito.never()).putObject(
                ArgumentMatchers.anyString(), ArgumentMatchers.any(RequestBody.class));
    }

    @Test
    void mkdirs_skipsParentMarkerWhenAlreadyPresent() throws IOException {
        // Default: missing. Specific URI: present. Use doThrow/doReturn to allow override.
        Mockito.doThrow(new FileNotFoundException("missing"))
                .when(mockStorage).headObject(ArgumentMatchers.anyString());
        Mockito.doReturn(new RemoteObject("dir/", "", null, 0L, 0L))
                .when(mockStorage).headObject("s3://bucket/dir/");

        fs.mkdirs(Location.of("s3://bucket/dir/sub"));

        Mockito.verify(mockStorage).putObject(ArgumentMatchers.eq("s3://bucket/dir/sub/"),
                ArgumentMatchers.any(RequestBody.class));
        Mockito.verify(mockStorage, Mockito.never()).putObject(ArgumentMatchers.eq("s3://bucket/dir/"),
                ArgumentMatchers.any(RequestBody.class));
    }

    @Test
    void mkdirs_rejectsWhenRealFileExistsAtSamePath() throws IOException {
        Mockito.doThrow(new FileNotFoundException("missing"))
                .when(mockStorage).headObject(ArgumentMatchers.anyString());
        // A real (non-marker) file already lives at the bare path.
        Mockito.doReturn(new RemoteObject("dir/file", "file", null, 42L, 0L))
                .when(mockStorage).headObject("s3://bucket/dir/file");

        IOException ex = Assertions.assertThrows(IOException.class,
                () -> fs.mkdirs(Location.of("s3://bucket/dir/file")));
        Assertions.assertTrue(ex.getMessage().contains("non-directory"),
                "expected refusal message, got: " + ex.getMessage());
        Mockito.verify(mockStorage, Mockito.never()).putObject(
                ArgumentMatchers.anyString(), ArgumentMatchers.any(RequestBody.class));
    }

    // ------------------------------------------------------------------
    // delete()
    // ------------------------------------------------------------------

    @Test
    void delete_nonRecursiveDeletesExactObject() throws IOException {
        // Probe must return empty so non-empty check passes.
        Mockito.when(mockStorage.listObjects(
                ArgumentMatchers.eq("s3://bucket/file.txt/"),
                ArgumentMatchers.isNull(), ArgumentMatchers.eq(2)))
                .thenReturn(new RemoteObjects(List.of(), false, null));

        fs.delete(Location.of("s3://bucket/file.txt"), false);

        Mockito.verify(mockStorage).deleteObject("s3://bucket/file.txt");
    }

    @Test
    void delete_nonRecursiveSwallowsNotFoundError() throws IOException {
        Mockito.when(mockStorage.listObjects(
                ArgumentMatchers.eq("s3://bucket/gone/"),
                ArgumentMatchers.isNull(), ArgumentMatchers.eq(2)))
                .thenReturn(new RemoteObjects(List.of(), false, null));
        Mockito.doThrow(new FileNotFoundException("not found"))
                .when(mockStorage).deleteObject("s3://bucket/gone");

        // Should not throw
        fs.delete(Location.of("s3://bucket/gone"), false);
    }

    @Test
    void delete_nonRecursiveOnEmptyDirSucceeds() throws IOException {
        // Only the directory marker exists; treat as empty.
        Mockito.when(mockStorage.listObjects(
                ArgumentMatchers.eq("s3://bucket/emptydir/"),
                ArgumentMatchers.isNull(), ArgumentMatchers.eq(2)))
                .thenReturn(new RemoteObjects(
                        List.of(new RemoteObject("emptydir/", "", null, 0L, 0L)),
                        false, null));

        fs.delete(Location.of("s3://bucket/emptydir"), false);

        Mockito.verify(mockStorage).deleteObject("s3://bucket/emptydir");
    }

    @Test
    void delete_nonRecursiveOnNonEmptyDirThrows() throws IOException {
        Mockito.when(mockStorage.listObjects(
                ArgumentMatchers.eq("s3://bucket/dir/"),
                ArgumentMatchers.isNull(), ArgumentMatchers.eq(2)))
                .thenReturn(new RemoteObjects(
                        List.of(new RemoteObject("dir/child", "child", null, 1L, 0L)),
                        false, null));

        IOException ex = Assertions.assertThrows(IOException.class,
                () -> fs.delete(Location.of("s3://bucket/dir"), false));
        Assertions.assertTrue(ex.getMessage().contains("Directory not empty"),
                "expected non-empty error, got: " + ex.getMessage());
        Mockito.verify(mockStorage, Mockito.never()).deleteObject(ArgumentMatchers.anyString());
    }

    @Test
    void delete_recursiveBatchDeletesAllObjectsUnderPrefix() throws IOException {
        RemoteObjects page = new RemoteObjects(
                List.of(
                        new RemoteObject("dir/a.txt", "a.txt", null, 10L, 0L),
                        new RemoteObject("dir/b.txt", "b.txt", null, 20L, 0L)),
                false, null);
        Mockito.when(mockStorage.listObjects(ArgumentMatchers.eq("s3://bucket/dir/"), ArgumentMatchers.any())).thenReturn(page);

        fs.delete(Location.of("s3://bucket/dir"), true);

        // Single batched DeleteObjects (one HTTP call per page) instead of N DeleteObject calls.
        Mockito.verify(mockStorage).deleteObjectsByKeys(
                ArgumentMatchers.eq("bucket"),
                ArgumentMatchers.eq(List.of("dir/a.txt", "dir/b.txt")));
        Mockito.verify(mockStorage, Mockito.never()).deleteObject(ArgumentMatchers.eq("s3://bucket/dir/a.txt"));
        Mockito.verify(mockStorage, Mockito.never()).deleteObject(ArgumentMatchers.eq("s3://bucket/dir/b.txt"));
        // #25: the recursive branch must NOT issue an extra deleteObject(location.uri()).
        Mockito.verify(mockStorage, Mockito.never()).deleteObject(ArgumentMatchers.anyString());
    }

    // ------------------------------------------------------------------
    // rename()
    // ------------------------------------------------------------------

    @Test
    void rename_copyThenDelete() throws IOException {
        // dst HEAD must report not-found.
        Mockito.when(mockStorage.headObject("s3://bucket/new"))
                .thenThrow(new FileNotFoundException("missing"));
        // src HEAD reports the existing object.
        Mockito.when(mockStorage.headObject("s3://bucket/old"))
                .thenReturn(new RemoteObject("old", "old", null, 1L, 0L));

        fs.rename(Location.of("s3://bucket/old"), Location.of("s3://bucket/new"));

        Mockito.verify(mockStorage).copyObject("s3://bucket/old", "s3://bucket/new");
        Mockito.verify(mockStorage).deleteObject("s3://bucket/old");
    }

    @Test
    void rename_throwsFileAlreadyExistsWhenDstExists() throws IOException {
        Mockito.when(mockStorage.headObject("s3://bucket/dst"))
                .thenReturn(new RemoteObject("dst", "dst", null, 5L, 0L));

        Assertions.assertThrows(FileAlreadyExistsException.class,
                () -> fs.rename(Location.of("s3://bucket/src"), Location.of("s3://bucket/dst")));
        Mockito.verify(mockStorage, Mockito.never()).copyObject(
                ArgumentMatchers.anyString(), ArgumentMatchers.anyString());
        Mockito.verify(mockStorage, Mockito.never()).deleteObject(ArgumentMatchers.anyString());
    }

    @Test
    void rename_rejectsDirectoryPrefixSrc() throws IOException {
        // dst not found, src not a key but prefix has children.
        Mockito.when(mockStorage.headObject("s3://bucket/dst"))
                .thenThrow(new FileNotFoundException("missing"));
        Mockito.when(mockStorage.headObject("s3://bucket/srcdir"))
                .thenThrow(new FileNotFoundException("missing"));
        Mockito.when(mockStorage.listObjects(
                ArgumentMatchers.eq("s3://bucket/srcdir/"),
                ArgumentMatchers.isNull(), ArgumentMatchers.eq(1)))
                .thenReturn(new RemoteObjects(
                        List.of(new RemoteObject("srcdir/a", "a", null, 1L, 0L)),
                        false, null));

        IOException ex = Assertions.assertThrows(IOException.class,
                () -> fs.rename(Location.of("s3://bucket/srcdir"), Location.of("s3://bucket/dst")));
        Assertions.assertTrue(ex.getMessage().contains("renameDirectory"),
                "expected hint to use renameDirectory, got: " + ex.getMessage());
        Mockito.verify(mockStorage, Mockito.never()).copyObject(
                ArgumentMatchers.anyString(), ArgumentMatchers.anyString());
    }

    // ------------------------------------------------------------------
    // exists() — marker-less prefix fallback (#4)
    // ------------------------------------------------------------------

    @Test
    void exists_returnsTrueForMarkerlessPrefixWithChildren() throws IOException {
        // HEAD on the bare key returns 404 (no marker), but the prefix has children.
        Mockito.when(mockStorage.headObject("s3://bucket/hivedir"))
                .thenThrow(new FileNotFoundException("no marker"));
        Mockito.when(mockStorage.listObjects(
                ArgumentMatchers.eq("s3://bucket/hivedir/"),
                ArgumentMatchers.isNull(), ArgumentMatchers.eq(1)))
                .thenReturn(new RemoteObjects(
                        List.of(new RemoteObject("hivedir/part-0", "part-0", null, 100L, 0L)),
                        false, null));

        Assertions.assertTrue(fs.exists(Location.of("s3://bucket/hivedir")));
    }

    @Test
    void exists_returnsFalseWhenNoKeyAndNoChildren() throws IOException {
        Mockito.when(mockStorage.headObject("s3://bucket/missing"))
                .thenThrow(new FileNotFoundException("missing"));
        Mockito.when(mockStorage.listObjects(
                ArgumentMatchers.eq("s3://bucket/missing/"),
                ArgumentMatchers.isNull(), ArgumentMatchers.eq(1)))
                .thenReturn(new RemoteObjects(List.of(), false, null));

        Assertions.assertFalse(fs.exists(Location.of("s3://bucket/missing")));
    }

    // ------------------------------------------------------------------
    // renameDirectory() (#4)
    // ------------------------------------------------------------------

    @Test
    void renameDirectory_copiesEachChildAndBatchDeletes() throws IOException {
        // Source has two children, dst is empty.
        Mockito.when(mockStorage.listObjects(
                ArgumentMatchers.eq("s3://bucket/src/"), ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(
                        List.of(
                                new RemoteObject("src/a.txt", "a.txt", null, 1L, 0L),
                                new RemoteObject("src/sub/b.txt", "sub/b.txt", null, 2L, 0L)),
                        false, null));
        Mockito.when(mockStorage.listObjects(
                ArgumentMatchers.eq("s3://bucket/dst/"),
                ArgumentMatchers.isNull(), ArgumentMatchers.eq(1)))
                .thenReturn(new RemoteObjects(List.of(), false, null));

        Runnable notExists = Mockito.mock(Runnable.class);
        fs.renameDirectory(Location.of("s3://bucket/src"), Location.of("s3://bucket/dst"), notExists);

        Mockito.verify(notExists, Mockito.never()).run();
        Mockito.verify(mockStorage).copyObject("s3://bucket/src/a.txt", "s3://bucket/dst/a.txt");
        Mockito.verify(mockStorage).copyObject(
                "s3://bucket/src/sub/b.txt", "s3://bucket/dst/sub/b.txt");
        Mockito.verify(mockStorage).deleteObjectsByKeys(
                ArgumentMatchers.eq("bucket"),
                ArgumentMatchers.eq(List.of("src/a.txt", "src/sub/b.txt")));
    }

    @Test
    void renameDirectory_runsWhenSrcNotExistsCallback() throws IOException {
        Mockito.when(mockStorage.listObjects(
                ArgumentMatchers.eq("s3://bucket/missing/"), ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(List.of(), false, null));

        Runnable notExists = Mockito.mock(Runnable.class);
        fs.renameDirectory(
                Location.of("s3://bucket/missing"), Location.of("s3://bucket/dst"), notExists);

        Mockito.verify(notExists).run();
        Mockito.verify(mockStorage, Mockito.never()).copyObject(
                ArgumentMatchers.anyString(), ArgumentMatchers.anyString());
        Mockito.verify(mockStorage, Mockito.never()).deleteObjectsByKeys(
                ArgumentMatchers.anyString(), ArgumentMatchers.anyList());
    }

    @Test
    void renameDirectory_abortsWhenDstHasObjects() throws IOException {
        Mockito.when(mockStorage.listObjects(
                ArgumentMatchers.eq("s3://bucket/src/"), ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(
                        List.of(new RemoteObject("src/a.txt", "a.txt", null, 1L, 0L)),
                        false, null));
        Mockito.when(mockStorage.listObjects(
                ArgumentMatchers.eq("s3://bucket/dst/"),
                ArgumentMatchers.isNull(), ArgumentMatchers.eq(1)))
                .thenReturn(new RemoteObjects(
                        List.of(new RemoteObject("dst/existing", "existing", null, 1L, 0L)),
                        false, null));

        Assertions.assertThrows(FileAlreadyExistsException.class,
                () -> fs.renameDirectory(Location.of("s3://bucket/src"),
                        Location.of("s3://bucket/dst"), () -> { }));
        Mockito.verify(mockStorage, Mockito.never()).copyObject(
                ArgumentMatchers.anyString(), ArgumentMatchers.anyString());
        Mockito.verify(mockStorage, Mockito.never()).deleteObjectsByKeys(
                ArgumentMatchers.anyString(), ArgumentMatchers.anyList());
    }

    // ------------------------------------------------------------------
    // S3FileIterator phantom marker filter (#5)
    // ------------------------------------------------------------------

    @Test
    void list_iteratorSkipsDirectoryMarkerEntries() throws IOException {
        // The mkdirs marker has key "dir/" which equals the listing prefix; iterator must skip it.
        Mockito.when(mockStorage.listObjects(
                ArgumentMatchers.eq("s3://bucket/dir/"), ArgumentMatchers.any()))
                .thenReturn(new RemoteObjects(
                        List.of(
                                new RemoteObject("dir/", "", null, 0L, 0L),
                                new RemoteObject("dir/file.txt", "file.txt", null, 7L, 0L),
                                new RemoteObject("dir/sub/", "sub/", null, 0L, 0L)),
                        false, null));

        List<org.apache.doris.filesystem.FileEntry> emitted = new java.util.ArrayList<>();
        try (org.apache.doris.filesystem.FileIterator it =
                fs.list(Location.of("s3://bucket/dir"))) {
            while (it.hasNext()) {
                emitted.add(it.next());
            }
        }
        Assertions.assertEquals(1, emitted.size(), "expected only the real file");
        Assertions.assertEquals("s3://bucket/dir/file.txt", emitted.get(0).location().uri());
    }

    // ------------------------------------------------------------------
    // listFiles() — direct-children only (strategy a, #6)
    // ------------------------------------------------------------------

    @Test
    void listFiles_returnsOnlyDirectChildrenAndSkipsMarker() throws IOException {
        // listObjectsNonRecursive returns Contents: marker + one direct file.
        // (Sub-directories would be in CommonPrefixes; the helper drops them.)
        Mockito.when(mockStorage.listObjectsNonRecursive(
                ArgumentMatchers.eq("s3://bucket/dir/"), ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(
                        List.of(
                                new RemoteObject("dir/", "", null, 0L, 0L),
                                new RemoteObject("dir/file.txt", "file.txt", null, 12L, 0L)),
                        false, null));

        List<org.apache.doris.filesystem.FileEntry> files =
                fs.listFiles(Location.of("s3://bucket/dir"));

        Assertions.assertEquals(1, files.size());
        Assertions.assertEquals("s3://bucket/dir/file.txt", files.get(0).location().uri());
        // Recursive flat list MUST NOT have been used.
        Mockito.verify(mockStorage, Mockito.never()).listObjects(
                ArgumentMatchers.anyString(), ArgumentMatchers.any());
    }

    // ------------------------------------------------------------------
    // list() - directory boundary enforcement
    // ------------------------------------------------------------------

    @Test
    void list_appendsTrailingSlashToAvoidSiblingPrefixPollution() throws IOException {
        // Simulate object storage where "tpcds1000/store" shares a prefix
        // with sibling directories "tpcds1000/store_sales", "tpcds1000/store_returns".
        // The implementation must list with prefix "tpcds1000/store/" so that
        // sibling objects are not pulled in.
        RemoteObjects page = new RemoteObjects(
                List.of(
                        new RemoteObject("tpcds1000/store/data.orc", "data.orc", null, 1234L, 0L)),
                false, null);
        Mockito.when(mockStorage.listObjectsNonRecursive(
                ArgumentMatchers.eq("oss://bucket/tpcds1000/store/"),
                ArgumentMatchers.any())).thenReturn(page);

        List<org.apache.doris.filesystem.FileEntry> files = fs.listFiles(Location.of("oss://bucket/tpcds1000/store"));

        Mockito.verify(mockStorage).listObjectsNonRecursive(
                ArgumentMatchers.eq("oss://bucket/tpcds1000/store/"),
                ArgumentMatchers.any());
        Mockito.verify(mockStorage, Mockito.never()).listObjectsNonRecursive(
                ArgumentMatchers.eq("oss://bucket/tpcds1000/store"),
                ArgumentMatchers.any());
        Assertions.assertEquals(1, files.size());
    }

    @Test
    void list_doesNotDoubleSlashWhenLocationAlreadyEndsWithSlash() throws IOException {
        RemoteObjects page = new RemoteObjects(List.of(), false, null);
        Mockito.when(mockStorage.listObjectsNonRecursive(ArgumentMatchers.anyString(), ArgumentMatchers.any()))
                .thenReturn(page);

        fs.listFiles(Location.of("s3://bucket/dir/"));

        Mockito.verify(mockStorage).listObjectsNonRecursive(
                ArgumentMatchers.eq("s3://bucket/dir/"),
                ArgumentMatchers.any());
    }

    // ------------------------------------------------------------------
    // longestNonGlobPrefix() - package-visible static
    // ------------------------------------------------------------------

    @Test
    void longestNonGlobPrefix_noGlobReturnsFullPattern() {
        Assertions.assertEquals("data/2024/file.csv", S3FileSystem.longestNonGlobPrefix("data/2024/file.csv"));
    }

    @Test
    void longestNonGlobPrefix_starTruncatesAtStar() {
        Assertions.assertEquals("data/2024/", S3FileSystem.longestNonGlobPrefix("data/2024/*.csv"));
    }

    @Test
    void longestNonGlobPrefix_questionMarkTruncates() {
        Assertions.assertEquals("data/file", S3FileSystem.longestNonGlobPrefix("data/file?.csv"));
    }

    @Test
    void longestNonGlobPrefix_bracketTruncates() {
        Assertions.assertEquals("data/", S3FileSystem.longestNonGlobPrefix("data/[abc].csv"));
    }

    @Test
    void longestNonGlobPrefix_braceTruncates() {
        Assertions.assertEquals("data/", S3FileSystem.longestNonGlobPrefix("data/{1..3}.csv"));
    }

    @Test
    void longestNonGlobPrefix_backslashTruncates() {
        Assertions.assertEquals("data/", S3FileSystem.longestNonGlobPrefix("data/\\*.csv"));
    }

    @Test
    void longestNonGlobPrefix_emptyForLeadingStar() {
        Assertions.assertEquals("", S3FileSystem.longestNonGlobPrefix("*.csv"));
    }

    @Test
    void expandedGlobListPrefixes_expandsJiraDatePattern() {
        List<String> prefixes = S3FileSystem.expandedGlobListPrefixes(
                "asin_trend/sale/month/date=2025-{0[3-9],1[0-2]}-01/mp_id=8/0/0/436/*");

        Assertions.assertEquals(10, prefixes.size());
        Assertions.assertEquals(
                "asin_trend/sale/month/date=2025-03-01/mp_id=8/0/0/436/",
                prefixes.get(0));
        Assertions.assertEquals(
                "asin_trend/sale/month/date=2025-12-01/mp_id=8/0/0/436/",
                prefixes.get(9));
    }

    @Test
    void expandedGlobListPrefixes_fallsBackWhenBraceArmContainsWildcard() {
        Assertions.assertEquals(List.of("data/"),
                S3FileSystem.expandedGlobListPrefixes("data/{foo*,bar*}/part.parquet"));
    }

    @Test
    void expandedGlobListPrefixes_fallsBackWhenCharacterClassContainsSupplementaryCodePoint() {
        String emoji = new String(Character.toChars(0x1F600));
        String pattern = "data/[" + emoji + "]/file.csv";

        Assertions.assertTrue(java.util.regex.Pattern.compile(S3FileSystem.globToRegex(pattern))
                .matcher("data/" + emoji + "/file.csv")
                .matches());
        Assertions.assertEquals(List.of("data/"), S3FileSystem.expandedGlobListPrefixes(pattern));
    }

    @Test
    void expandedGlobListPrefixes_sortsPrefixesByUtf8BinaryOrder() {
        String emoji = new String(Character.toChars(0x1F600));
        String privateUse = Character.toString(0xE000);

        Assertions.assertEquals(
                List.of("data/" + privateUse + "/file.csv", "data/" + emoji + "/file.csv"),
                S3FileSystem.expandedGlobListPrefixes("data/{" + emoji + "," + privateUse + "}/file.csv"));
    }

    @Test
    void globListWithLimit_doesNotAppendSuffixToPartialBraceArmPrefix() throws IOException {
        Mockito.when(mockStorage.listObjects(
                        ArgumentMatchers.eq("s3://bucket/data/"), ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(
                        List.of(
                                new RemoteObject("data/foobar/part.parquet",
                                        "foobar/part.parquet", null, 10L, 0L),
                                new RemoteObject("data/barbaz/part.parquet",
                                        "barbaz/part.parquet", null, 20L, 0L)),
                        false, null));

        GlobListing listing = fs.globListWithLimit(
                Location.of("s3://bucket/data/{foo*,bar*}/part.parquet"), null, 0L, 0L);

        Assertions.assertEquals(2, listing.getFiles().size());
        Mockito.verify(mockStorage).listObjects(
                ArgumentMatchers.eq("s3://bucket/data/"), ArgumentMatchers.isNull());
        Mockito.verify(mockStorage, Mockito.never()).listObjects(
                ArgumentMatchers.eq("s3://bucket/data/foo/part.parquet"), ArgumentMatchers.any());
        Mockito.verify(mockStorage, Mockito.never()).listObjects(
                ArgumentMatchers.eq("s3://bucket/data/bar/part.parquet"), ArgumentMatchers.any());
    }

    @Test
    void globListWithLimit_paginatesExpandedPrefixesInUtf8BinaryOrder() throws IOException {
        String emoji = new String(Character.toChars(0x1F600));
        String privateUse = Character.toString(0xE000);
        String privateUseKey = "data/" + privateUse + "/file.csv";
        String emojiKey = "data/" + emoji + "/file.csv";
        String pattern = "s3://bucket/data/{" + emoji + "," + privateUse + "}/file.csv";

        mockSingleObjectListWithStartAfter("s3://bucket/" + privateUseKey, privateUseKey, 10L);
        mockSingleObjectListWithStartAfter("s3://bucket/" + emojiKey, emojiKey, 20L);

        GlobListing firstPage = fs.globListWithLimit(Location.of(pattern), null, 0L, 1L);

        Assertions.assertEquals(1, firstPage.getFiles().size());
        Assertions.assertEquals("s3://bucket/" + privateUseKey, firstPage.getFiles().get(0).location().uri());
        Assertions.assertEquals(emojiKey, firstPage.getMaxFile());

        GlobListing secondPage = fs.globListWithLimit(Location.of(pattern), privateUseKey, 0L, 1L);

        Assertions.assertEquals(1, secondPage.getFiles().size());
        Assertions.assertEquals("s3://bucket/" + emojiKey, secondPage.getFiles().get(0).location().uri());
    }

    @Test
    void globListWithLimit_directoryBucketFallsBackToSlashTerminatedStaticPrefix() throws IOException {
        S3FileSystemProperties properties = S3FileSystemProperties.of(Map.of(
                "s3.endpoint", "https://s3express-usw2-az1.us-west-2.amazonaws.com",
                "s3.region", "us-west-2"));
        S3FileSystem directoryBucketFs = new S3FileSystem(properties, mockStorage);
        Mockito.when(mockStorage.listObjects(
                        ArgumentMatchers.eq("s3://bucket/data/"), ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(
                        List.of(
                                new RemoteObject("data/a.csv", "a.csv", null, 10L, 0L),
                                new RemoteObject("data/b.csv", "b.csv", null, 20L, 0L)),
                        false, null));

        GlobListing listing = directoryBucketFs.globListWithLimit(
                Location.of("s3://bucket/data/[ab]*.csv"), null, 0L, 0L);

        Assertions.assertEquals(2, listing.getFiles().size());
        Assertions.assertEquals("data/", listing.getPrefix());
        Mockito.verify(mockStorage).listObjects(
                ArgumentMatchers.eq("s3://bucket/data/"), ArgumentMatchers.isNull());
        Mockito.verify(mockStorage, Mockito.never()).listObjects(
                ArgumentMatchers.eq("s3://bucket/data/a"), ArgumentMatchers.any());
        Mockito.verify(mockStorage, Mockito.never()).listObjects(
                ArgumentMatchers.eq("s3://bucket/data/b"), ArgumentMatchers.any());
    }

    @Test
    void globListWithLimit_rejectsDirectoryBucketKeyCursorPagination() throws IOException {
        S3FileSystemProperties properties = S3FileSystemProperties.of(Map.of(
                "s3.endpoint", "https://s3express-usw2-az1.us-west-2.amazonaws.com",
                "s3.region", "us-west-2"));
        S3FileSystem directoryBucketFs = new S3FileSystem(properties, mockStorage);
        Location path = Location.of("s3://bucket/data/*.csv");

        IOException resumed = Assertions.assertThrows(IOException.class,
                () -> directoryBucketFs.globListWithLimit(path, "data/a.csv", 0L, 0L));
        Assertions.assertTrue(resumed.getMessage().contains("directory bucket"));
        Assertions.assertThrows(IOException.class,
                () -> directoryBucketFs.globListWithLimit(path, null, 0L, 1L));
        Assertions.assertThrows(IOException.class,
                () -> directoryBucketFs.globListWithLimit(path, null, 10L, 0L));

        Mockito.verify(mockStorage, Mockito.never()).listObjectsWithOptions(
                ArgumentMatchers.anyString(), ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_listsExpandedDatePrefixesInsteadOfBroadDatePrefix() throws IOException {
        Mockito.when(mockStorage.listObjects(ArgumentMatchers.anyString(), ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(List.of(), false, null));
        Mockito.when(mockStorage.listObjects(
                        ArgumentMatchers.eq("s3://bucket/asin_trend/sale/month/"
                                + "date=2025-03-01/mp_id=8/0/0/436/"),
                        ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(
                        List.of(new RemoteObject(
                                "asin_trend/sale/month/date=2025-03-01/mp_id=8/0/0/436/a.parquet",
                                "a.parquet", null, 11L, 0L)),
                        false, null));
        Mockito.when(mockStorage.listObjects(
                        ArgumentMatchers.eq("s3://bucket/asin_trend/sale/month/"
                                + "date=2025-10-01/mp_id=8/0/0/436/"),
                        ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(
                        List.of(new RemoteObject(
                                "asin_trend/sale/month/date=2025-10-01/mp_id=8/0/0/436/b.parquet",
                                "b.parquet", null, 12L, 0L)),
                        false, null));

        GlobListing listing = fs.globListWithLimit(Location.of("s3://bucket/asin_trend/sale/month/"
                + "date=2025-{0[3-9],1[0-2]}-01/mp_id=8/0/0/436/*"), null, 0L, 0L);

        Assertions.assertEquals(2, listing.getFiles().size());
        Assertions.assertEquals("asin_trend/sale/month/date=2025-", listing.getPrefix());

        ArgumentCaptor<String> pathCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(mockStorage, Mockito.atLeastOnce()).listObjects(
                pathCaptor.capture(), ArgumentMatchers.isNull());
        java.util.Set<String> listedPaths = new java.util.HashSet<>(pathCaptor.getAllValues());
        Assertions.assertFalse(listedPaths.contains("s3://bucket/asin_trend/sale/month/date=2025-"));
        Assertions.assertTrue(listedPaths.contains("s3://bucket/asin_trend/sale/month/"
                + "date=2025-03-01/mp_id=8/0/0/436/"));
        Assertions.assertTrue(listedPaths.contains("s3://bucket/asin_trend/sale/month/"
                + "date=2025-12-01/mp_id=8/0/0/436/"));
    }

    @Test
    void globListWithLimit_findsNextMatchAcrossExpandedPrefixesAfterLimit() throws IOException {
        Mockito.when(mockStorage.listObjects(
                        ArgumentMatchers.eq("s3://bucket/date=2025-01/file"),
                        ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(
                        List.of(
                                new RemoteObject("date=2025-01/file-a.csv",
                                        "file-a.csv", null, 10L, 0L),
                                new RemoteObject("date=2025-01/file-b.csv",
                                        "file-b.csv", null, 20L, 0L)),
                        false, null));
        Mockito.when(mockStorage.listObjects(
                        ArgumentMatchers.eq("s3://bucket/date=2025-02/file"),
                        ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(
                        List.of(new RemoteObject("date=2025-02/file-c.csv",
                                "file-c.csv", null, 30L, 0L)),
                        false, null));

        GlobListing listing = fs.globListWithLimit(
                Location.of("s3://bucket/date=2025-0[12]/file*.csv"), null, 0L, 2L);

        Assertions.assertEquals(2, listing.getFiles().size());
        Assertions.assertEquals("date=2025-02/file-c.csv", listing.getMaxFile());
        Mockito.verify(mockStorage).listObjects(
                ArgumentMatchers.eq("s3://bucket/date=2025-02/file"), ArgumentMatchers.isNull());
    }

    // ------------------------------------------------------------------
    // globListWithLimit() - deterministic path HEAD fast path
    // ------------------------------------------------------------------

    @Test
    void globListWithLimit_headPreservesDirectoryBucketPrefix() throws IOException {
        S3FileSystemProperties properties = S3FileSystemProperties.of(Map.of(
                "s3.endpoint", "https://s3express-usw2-az1.us-west-2.amazonaws.com",
                "s3.region", "us-west-2"));
        S3FileSystem directoryBucketFs = new S3FileSystem(properties, mockStorage);
        Mockito.when(mockStorage.headObject("s3://bucket/data/file.csv"))
                .thenReturn(new RemoteObject("data/file.csv", "file.csv", null, 7L, 0L));

        GlobListing listing = directoryBucketFs.globListWithLimit(
                Location.of("s3://bucket/data/file.csv"), null, 0L, 0L);

        Assertions.assertEquals("data/", listing.getPrefix());
        Assertions.assertEquals("data/file.csv", listing.getMaxFile());
        Assertions.assertEquals(1, listing.getFiles().size());
        verifyNoListObjectsWithOptions();
    }

    @ParameterizedTest
    @ValueSource(strings = {"{/,a}foo.csv", "{//,a}foo.csv", "[/a]foo.csv"})
    void globListWithLimit_slashPrefixedExpansionUsesListWithoutSelectingRootFile(String pattern)
            throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        List<RemoteObject> objects = List.of(
                new RemoteObject("foo.csv", "foo.csv", null, 1L, 0L),
                new RemoteObject("afoo.csv", "afoo.csv", null, 2L, 0L));
        // Model the real storage adapter's URI parsing: a HEAD for //foo.csv resolves to foo.csv.
        Mockito.when(mockStorage.headObject(ArgumentMatchers.anyString())).thenAnswer(invocation -> {
            String key = ObjectStorageUri.parse(invocation.getArgument(0), false, Set.of("s3")).key();
            return objects.stream().filter(obj -> obj.getKey().equals(key)).findFirst().orElseThrow();
        });
        Mockito.doAnswer(invocation -> {
            String prefix = ObjectStorageUri.parse(invocation.getArgument(0), false, Set.of("s3")).key();
            return new RemoteObjects(objects.stream()
                    .filter(obj -> obj.getKey().startsWith(prefix)).toList(), false, null);
        }).when(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.anyString(), ArgumentMatchers.<ObjectListOptions>any());

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/" + pattern), null, 0L, 0L);

        Assertions.assertEquals(List.of("s3://bucket/afoo.csv"), listing.getFiles().stream()
                .map(entry -> entry.location().uri()).toList());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
    }

    @Test
    void globListWithLimit_runtimeOptionsChangesReuseStorageAndSnapshotEachCall() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        AtomicReference<DeterministicHeadOptions> optionsRef = new AtomicReference<>(
                new DeterministicHeadOptions(true, 2));
        deterministicFs.setDeterministicHeadOptionsSupplier(optionsRef::get);
        Mockito.when(mockStorage.headObject(ArgumentMatchers.anyString())).thenAnswer(invocation -> {
            // A change during the first HEAD must not change the rest of this listing.
            optionsRef.set(new DeterministicHeadOptions(false, 2));
            String key = ObjectStorageUri.parse(invocation.getArgument(0), false, Set.of("s3")).key();
            return new RemoteObject(key, key, null, 7L, 0L);
        });
        mockSingleObjectListWithStartAfter("s3://bucket/a.csv", "a.csv", 7L);
        mockSingleObjectListWithStartAfter("s3://bucket/b.csv", "b.csv", 7L);
        Location path = Location.of("s3://bucket/{a,b}.csv");

        Assertions.assertEquals(2, deterministicFs.globListWithLimit(path, null, 0L, 0L).getFiles().size());
        Mockito.verify(mockStorage, Mockito.times(2)).headObject(ArgumentMatchers.anyString());
        verifyNoListObjectsWithOptions();

        for (DeterministicHeadOptions options : List.of(
                new DeterministicHeadOptions(false, 2), new DeterministicHeadOptions(true, 1),
                new DeterministicHeadOptions(true, 0), new DeterministicHeadOptions(true, -1))) {
            optionsRef.set(options);
            Assertions.assertEquals(2, deterministicFs.globListWithLimit(path, null, 0L, 0L).getFiles().size());
        }
        optionsRef.set(null);
        Assertions.assertEquals(2, deterministicFs.globListWithLimit(path, null, 0L, 0L).getFiles().size());
        Mockito.verify(mockStorage, Mockito.times(2)).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage, Mockito.times(10)).listObjectsWithOptions(
                ArgumentMatchers.anyString(), ArgumentMatchers.<ObjectListOptions>any());

        optionsRef.set(new DeterministicHeadOptions(true, 2));
        Assertions.assertEquals(2, deterministicFs.globListWithLimit(path, null, 0L, 0L).getFiles().size());
        Mockito.verify(mockStorage, Mockito.times(4)).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage, Mockito.never()).close();
    }

    @Test
    void globListWithLimit_deterministicKeysUseUtf8Order() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        String bmpChar = Character.toString(0xE000);
        String supplementaryChar = Character.toString(0x10000);
        String bmpKey = "dir/" + bmpChar + ".csv";
        String supplementaryKey = "dir/" + supplementaryChar + ".csv";
        for (String key : List.of(bmpKey, supplementaryKey)) {
            Mockito.when(mockStorage.headObject("s3://bucket/" + key))
                    .thenReturn(new RemoteObject(key, key, null, 1L, 0L));
        }
        Location pattern = Location.of("s3://bucket/dir/{" + supplementaryChar + "," + bmpChar + "}.csv");
        GlobListing listing = deterministicFs.globListWithLimit(pattern, null, 0L, 0L);
        Assertions.assertEquals(2, listing.getFiles().size());
        Assertions.assertEquals("s3://bucket/" + bmpKey, listing.getFiles().get(0).location().uri());
        Assertions.assertEquals("s3://bucket/" + supplementaryKey, listing.getFiles().get(1).location().uri());
        Assertions.assertEquals(supplementaryKey, listing.getMaxFile());
        verifyNoListObjectsWithOptions();
    }

    @Test
    void globListWithLimit_headPreservesPaddedNumericKeys() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        for (String key : List.of("dir/file01.csv", "dir/file02.csv", "dir/file03.csv")) {
            Mockito.when(mockStorage.headObject("s3://bucket/" + key))
                    .thenReturn(new RemoteObject(key, key, null, 1L, 0L));
        }

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file{01..03}.csv"), null, 0L, 0L);

        Assertions.assertEquals(List.of("s3://bucket/dir/file01.csv", "s3://bucket/dir/file02.csv",
                "s3://bucket/dir/file03.csv"), listing.getFiles().stream().map(entry -> entry.location().uri()).toList());
        Mockito.verify(mockStorage, Mockito.times(3)).headObject(ArgumentMatchers.anyString());
        verifyNoListObjectsWithOptions();
    }

    @Test
    void globListWithLimit_headLimitCanExceedListPrefixLimit() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 300, false);
        Mockito.when(mockStorage.headObject(ArgumentMatchers.anyString())).thenAnswer(invocation -> {
            String uri = invocation.getArgument(0);
            String key = uri.substring("s3://bucket/".length());
            return new RemoteObject(key, key, null, 1L, 0L);
        });
        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/{1..300}.csv"), null, 0L, 0L);
        Assertions.assertEquals(300, listing.getFiles().size());
        Mockito.verify(mockStorage, Mockito.times(300)).headObject(ArgumentMatchers.anyString());
        verifyNoListObjectsWithOptions();
    }

    @Test
    void globListWithLimit_exactPathUsesHeadInsteadOfListObjects() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        Mockito.when(mockStorage.headObject("s3://bucket/dir/file.csv"))
                .thenReturn(new RemoteObject("dir/file.csv", "file.csv", null, 7L, 11L));

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file.csv"), null, 0L, 0L);

        Assertions.assertEquals("bucket", listing.getBucket());
        Assertions.assertEquals("dir/file.csv", listing.getPrefix());
        Assertions.assertEquals("dir/file.csv", listing.getMaxFile());
        Assertions.assertEquals(1, listing.getFiles().size());
        FileEntry file = listing.getFiles().get(0);
        Assertions.assertEquals("s3://bucket/dir/file.csv", file.location().uri());
        Assertions.assertEquals(7L, file.length());
        Assertions.assertEquals(11L, file.modificationTime());
        verifyNoListObjectsWithOptions();
    }

    @Test
    void globListWithLimit_exactPathNotFoundFallsBackToListToConfirmBucketExists() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        Mockito.when(mockStorage.headObject("s3://bucket/dir/missing.csv"))
                .thenThrow(new FileNotFoundException("missing"));
        Mockito.doReturn(new RemoteObjects(List.of(), false, null))
                .when(mockStorage).listObjectsWithOptions(
                        ArgumentMatchers.eq("s3://bucket/dir/missing.csv"),
                        ArgumentMatchers.<ObjectListOptions>any());

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/missing.csv"), null, 0L, 0L);

        Assertions.assertTrue(listing.getFiles().isEmpty());
        Assertions.assertEquals("bucket", listing.getBucket());
        Assertions.assertEquals("dir/missing.csv", listing.getPrefix());
        Assertions.assertEquals("", listing.getMaxFile());
        Mockito.verify(mockStorage).headObject("s3://bucket/dir/missing.csv");
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://bucket/dir/missing.csv"),
                ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_missingBucketAmbiguousHead404PropagatesListError() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        // AWS SDK translates HeadObject 404 (including missing buckets) into NoSuchKeyException -> FileNotFoundException.
        Mockito.when(mockStorage.headObject("s3://missing-bucket/dir/file.csv"))
                .thenThrow(new FileNotFoundException("Object not found"));
        IOException listFailure = new IOException("NoSuchBucket");
        Mockito.doThrow(listFailure).when(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://missing-bucket/dir/file.csv"),
                ArgumentMatchers.<ObjectListOptions>any());

        IOException thrown = Assertions.assertThrows(IOException.class, () -> deterministicFs.globListWithLimit(
                Location.of("s3://missing-bucket/dir/file.csv"), null, 0L, 0L));

        Assertions.assertSame(listFailure, thrown.getCause());
        Mockito.verify(mockStorage).headObject("s3://missing-bucket/dir/file.csv");
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://missing-bucket/dir/file.csv"),
                ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_surrogateCrossingRangeUsesListObjects() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 2100, false);
        Mockito.doReturn(new RemoteObjects(
                        List.of(new RemoteObject("dir/file?.csv", "file?.csv", null, 5L, 0L)), false, null))
                .when(mockStorage).listObjectsWithOptions(
                        ArgumentMatchers.eq("s3://bucket/dir/file"),
                        ArgumentMatchers.<ObjectListOptions>any());

        String surrogateCrossingUri = "s3://bucket/dir/file["
                + Character.toString(0xD7FF) + "-" + Character.toString(0xE000) + "].csv";
        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of(surrogateCrossingUri), null, 0L, 0L);

        Assertions.assertTrue(listing.getFiles().isEmpty());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://bucket/dir/file"),
                ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_exactPathBeforeStartAfterUsesListObjects() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        mockSingleObjectListWithStartAfter("s3://bucket/dir/file.csv", "dir/file.csv", 7L);

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file.csv"), "dir/file.csv", 0L, 0L);

        Assertions.assertTrue(listing.getFiles().isEmpty());
        Assertions.assertEquals("dir/file.csv", listing.getPrefix());
        Assertions.assertEquals("", listing.getMaxFile());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage).listObjectsWithOptions(ArgumentMatchers.eq("s3://bucket/dir/file.csv"),
                ArgumentMatchers.argThat(options -> "dir/file.csv".equals(options.startAfter())));
    }

    @Test
    void globListWithLimit_exactPathKeepsPathStyleUriForListObjects() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, true);
        mockSingleObjectListWithStartAfter("https://minio.local/bucket/dir/file.csv", "dir/file.csv", 3L);

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("https://minio.local/bucket/dir/file.csv"), null, 0L, 0L);

        Assertions.assertEquals(1, listing.getFiles().size());
        Assertions.assertEquals("https://minio.local/bucket/dir/file.csv",
                listing.getFiles().get(0).location().uri());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("https://minio.local/bucket/dir/file.csv"),
                ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_pathStyleDoesNotHideListFailureBehindSuccessfulHead() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, true);
        // A virtual-hosted URI interpreted as path-style can HEAD a different, existing object.
        Mockito.when(mockStorage.headObject(ArgumentMatchers.anyString()))
                .thenReturn(new RemoteObject("file.csv", "file.csv", null, 3L, 5L));
        IOException listFailure = new IOException("NoSuchBucket");
        Mockito.doThrow(listFailure).when(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.anyString(), ArgumentMatchers.<ObjectListOptions>any());

        IOException thrown = Assertions.assertThrows(IOException.class,
                () -> deterministicFs.globListWithLimit(
                        Location.of("https://bucket.minio.local/dir/file.csv"), null, 0L, 0L));

        Assertions.assertSame(listFailure, thrown.getCause());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.anyString(), ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_bracePatternUsesHeadsInsteadOfListObjects() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        Mockito.when(mockStorage.headObject("s3://bucket/dir/filea.csv"))
                .thenReturn(new RemoteObject("dir/filea.csv", "filea.csv", null, 1L, 2L));
        Mockito.when(mockStorage.headObject("s3://bucket/dir/fileb.csv"))
                .thenReturn(new RemoteObject("dir/fileb.csv", "fileb.csv", null, 3L, 4L));

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file{b,a}.csv"), null, 0L, 0L);

        Assertions.assertEquals("dir/file", listing.getPrefix());
        Assertions.assertEquals("dir/fileb.csv", listing.getMaxFile());
        Assertions.assertEquals(2, listing.getFiles().size());
        Assertions.assertEquals("s3://bucket/dir/filea.csv", listing.getFiles().get(0).location().uri());
        Assertions.assertEquals("s3://bucket/dir/fileb.csv", listing.getFiles().get(1).location().uri());
        verifyNoListObjectsWithOptions();
    }

    @Test
    void globListWithLimit_bracketPatternUsesHeadsInsteadOfListObjects() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        Mockito.when(mockStorage.headObject("s3://bucket/dir/filea.csv"))
                .thenReturn(new RemoteObject("dir/filea.csv", "filea.csv", null, 1L, 2L));
        Mockito.when(mockStorage.headObject("s3://bucket/dir/fileb.csv"))
                .thenReturn(new RemoteObject("dir/fileb.csv", "fileb.csv", null, 3L, 4L));

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file[ab].csv"), null, 0L, 0L);

        Assertions.assertEquals(2, listing.getFiles().size());
        Assertions.assertEquals("s3://bucket/dir/filea.csv", listing.getFiles().get(0).location().uri());
        Assertions.assertEquals("s3://bucket/dir/fileb.csv", listing.getFiles().get(1).location().uri());
        verifyNoListObjectsWithOptions();
    }

    @Test
    void globListWithLimit_characterClassIntersectionUsesConservativeListPrefix() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        List<RemoteObject> objects = List.of(
                new RemoteObject("dir/filea.csv", "filea.csv", null, 1L, 0L),
                new RemoteObject("dir/fileb.csv", "fileb.csv", null, 3L, 4L),
                new RemoteObject("dir/file&.csv", "file&.csv", null, 5L, 0L),
                new RemoteObject("dir/filec.csv", "filec.csv", null, 7L, 0L));
        Mockito.doReturn(new RemoteObjects(objects, false, null))
                .when(mockStorage).listObjectsWithOptions(
                        ArgumentMatchers.eq("s3://bucket/dir/file"), ArgumentMatchers.<ObjectListOptions>any());
        Location path = Location.of("s3://bucket/dir/file[ab&&bc].csv");

        GlobListing headListing = deterministicFs.globListWithLimit(path, null, 0L, 0L);

        Assertions.assertEquals(List.of("s3://bucket/dir/fileb.csv"), headListing.getFiles().stream()
                .map(entry -> entry.location().uri()).toList());
        Assertions.assertEquals("dir/fileb.csv", headListing.getMaxFile());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://bucket/dir/file"), ArgumentMatchers.<ObjectListOptions>any());

        S3FileSystem listFs = newFileSystemWithDeterministicHeadOptions(false, 100, false);
        GlobListing listListing = listFs.globListWithLimit(path, null, 0L, 0L);
        Assertions.assertEquals(headListing.getFiles().stream().map(entry -> entry.location().uri()).toList(),
                listListing.getFiles().stream().map(entry -> entry.location().uri()).toList());
    }

    @Test
    void globListWithLimit_escapedWildcardLiteralUsesListObjects() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        mockSingleObjectListWithStartAfter("s3://bucket/dir/file*.csv", "dir/file*.csv", 1L);

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file\\*.csv"), null, 0L, 0L);

        Assertions.assertEquals("dir/file", listing.getPrefix());
        Assertions.assertEquals("dir/file*.csv", listing.getMaxFile());
        Assertions.assertEquals(1, listing.getFiles().size());
        Assertions.assertEquals("s3://bucket/dir/file*.csv", listing.getFiles().get(0).location().uri());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://bucket/dir/file*.csv"), ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_escapedBraceLiteralUsesListObjects() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        mockSingleObjectListWithStartAfter("s3://bucket/dir/file{a,b}.csv", "dir/file{a,b}.csv", 1L);

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file\\{a,b\\}.csv"), null, 0L, 0L);

        Assertions.assertEquals(1, listing.getFiles().size());
        Assertions.assertEquals("s3://bucket/dir/file{a,b}.csv",
                listing.getFiles().get(0).location().uri());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://bucket/dir/file{a,b}.csv"), ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_escapedBracketLiteralUsesListObjects() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        mockSingleObjectListWithStartAfter("s3://bucket/dir/file[ab].csv", "dir/file[ab].csv", 1L);

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file\\[ab\\].csv"), null, 0L, 0L);

        Assertions.assertEquals(1, listing.getFiles().size());
        Assertions.assertEquals("s3://bucket/dir/file[ab].csv",
                listing.getFiles().get(0).location().uri());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://bucket/dir/file[ab].csv"), ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_numericRangeUsesHeadsAndSkipsMissingObjects() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        Mockito.when(mockStorage.headObject("s3://bucket/dir/file1.csv"))
                .thenReturn(new RemoteObject("dir/file1.csv", "file1.csv", null, 1L, 2L));
        Mockito.when(mockStorage.headObject("s3://bucket/dir/file2.csv"))
                .thenThrow(new FileNotFoundException("missing"));
        Mockito.when(mockStorage.headObject("s3://bucket/dir/file3.csv"))
                .thenReturn(new RemoteObject("dir/file3.csv", "file3.csv", null, 3L, 4L));

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file{1..3}.csv"), null, 0L, 0L);

        Assertions.assertEquals(2, listing.getFiles().size());
        Assertions.assertEquals("s3://bucket/dir/file1.csv", listing.getFiles().get(0).location().uri());
        Assertions.assertEquals("s3://bucket/dir/file3.csv", listing.getFiles().get(1).location().uri());
        Assertions.assertEquals("dir/file3.csv", listing.getMaxFile());
        verifyNoListObjectsWithOptions();
    }

    @Test
    void globListWithLimit_deterministicPathStartAfterUsesListObjects() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        mockSingleObjectListWithStartAfter("s3://bucket/dir/filea.csv", "dir/filea.csv", 1L);
        mockSingleObjectListWithStartAfter("s3://bucket/dir/fileb.csv", "dir/fileb.csv", 3L);

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file{a,b}.csv"), "dir/filea.csv", 0L, 0L);

        Assertions.assertEquals(1, listing.getFiles().size());
        Assertions.assertEquals("s3://bucket/dir/fileb.csv", listing.getFiles().get(0).location().uri());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage, Mockito.times(2)).listObjectsWithOptions(ArgumentMatchers.anyString(),
                ArgumentMatchers.argThat(options -> "dir/filea.csv".equals(options.startAfter())));
    }

    @Test
    void globListWithLimit_deterministicPathAllSkippedByStartAfterStillUsesListObjects()
            throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        mockSingleObjectListWithStartAfter("s3://bucket/dir/filea.csv", "dir/filea.csv", 1L);
        mockSingleObjectListWithStartAfter("s3://bucket/dir/fileb.csv", "dir/fileb.csv", 3L);

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file{a,b}.csv"), "dir/fileb.csv", 0L, 0L);

        Assertions.assertTrue(listing.getFiles().isEmpty());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage, Mockito.times(2)).listObjectsWithOptions(ArgumentMatchers.anyString(),
                ArgumentMatchers.argThat(options -> "dir/fileb.csv".equals(options.startAfter())));
    }

    @Test
    void globListWithLimit_emptyCursorUsesHead() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        Mockito.when(mockStorage.headObject("s3://bucket/dir/file.csv"))
                .thenReturn(new RemoteObject("dir/file.csv", "file.csv", null, 7L, 11L));

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file.csv"), "", 0L, 0L);

        Assertions.assertEquals(1, listing.getFiles().size());
        Assertions.assertEquals("s3://bucket/dir/file.csv", listing.getFiles().get(0).location().uri());
        Mockito.verify(mockStorage).headObject("s3://bucket/dir/file.csv");
        verifyNoListObjectsWithOptions();
    }

    @ParameterizedTest
    @CsvSource({"1, 0", "0, 1", "1, 1"})
    void globListWithLimit_deterministicPathWithLimitsUsesListObjects(long maxBytes, long maxFiles)
            throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        mockSingleObjectListWithStartAfter("s3://bucket/dir/filea.csv", "dir/filea.csv", 7L);
        mockSingleObjectListWithStartAfter("s3://bucket/dir/fileb.csv", "dir/fileb.csv", 9L);

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file{a,b}.csv"), null, maxBytes, maxFiles);

        Assertions.assertEquals(1, listing.getFiles().size());
        Assertions.assertEquals("s3://bucket/dir/filea.csv", listing.getFiles().get(0).location().uri());
        Assertions.assertEquals("dir/fileb.csv", listing.getMaxFile());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage, Mockito.times(2)).listObjectsWithOptions(
                ArgumentMatchers.anyString(), ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_headFailureDiscardsPartialResultsAndFallsBackToListObjects() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        Mockito.when(mockStorage.headObject("s3://bucket/dir/filea.csv"))
                .thenReturn(new RemoteObject("dir/filea.csv", "filea.csv", null, 1L, 2L));
        Mockito.when(mockStorage.headObject("s3://bucket/dir/fileb.csv"))
                .thenThrow(new IOException("AccessDenied"));
        mockSingleObjectListWithStartAfter("s3://bucket/dir/filea.csv", "dir/filea.csv", 7L);
        mockSingleObjectListWithStartAfter("s3://bucket/dir/fileb.csv", "dir/fileb.csv", 9L);

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file{a,b}.csv"), null, 0L, 0L);

        Assertions.assertEquals(2, listing.getFiles().size());
        Assertions.assertEquals("s3://bucket/dir/filea.csv", listing.getFiles().get(0).location().uri());
        Assertions.assertEquals(7L, listing.getFiles().get(0).length());
        Assertions.assertEquals("s3://bucket/dir/fileb.csv", listing.getFiles().get(1).location().uri());
        Assertions.assertEquals(9L, listing.getFiles().get(1).length());
        Mockito.verify(mockStorage, Mockito.times(2)).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage, Mockito.times(2)).listObjectsWithOptions(
                ArgumentMatchers.anyString(), ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_headRuntimeFailureFallsBackToListObjects() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        Mockito.when(mockStorage.headObject("s3://bucket/dir/file.csv"))
                .thenThrow(new IllegalStateException("HEAD unavailable"));
        mockSingleObjectListWithStartAfter("s3://bucket/dir/file.csv", "dir/file.csv", 7L);

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file.csv"), null, 0L, 0L);

        Assertions.assertEquals(1, listing.getFiles().size());
        Assertions.assertEquals(7L, listing.getFiles().get(0).length());
        Mockito.verify(mockStorage).headObject("s3://bucket/dir/file.csv");
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://bucket/dir/file.csv"), ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_headAndListFailuresReportListFailure() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        Mockito.when(mockStorage.headObject("s3://bucket/dir/file.csv"))
                .thenThrow(new IOException("HEAD unavailable"));
        IOException listFailure = new IOException("LIST denied");
        Mockito.doThrow(listFailure).when(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://bucket/dir/file.csv"), ArgumentMatchers.<ObjectListOptions>any());

        IOException thrown = Assertions.assertThrows(IOException.class,
                () -> deterministicFs.globListWithLimit(Location.of("s3://bucket/dir/file.csv"), null, 0L, 0L));

        Assertions.assertSame(listFailure, thrown.getCause());
        Mockito.verify(mockStorage).headObject("s3://bucket/dir/file.csv");
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://bucket/dir/file.csv"), ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_deterministicPathFallsBackToListObjectsWhenHeadLimitExceeded()
            throws IOException {
        S3FileSystem listFs = newFileSystemWithDeterministicHeadOptions(true, 2, false);
        Mockito.doReturn(new RemoteObjects(List.of(), false, null))
                .when(mockStorage).listObjectsWithOptions(
                        ArgumentMatchers.anyString(),
                        ArgumentMatchers.<ObjectListOptions>any());

        GlobListing listing = listFs.globListWithLimit(
                Location.of("s3://bucket/dir/file{a,b,c}.csv"), null, 0L, 0L);

        Assertions.assertTrue(listing.getFiles().isEmpty());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage, Mockito.times(3)).listObjectsWithOptions(
                ArgumentMatchers.anyString(),
                ArgumentMatchers.<ObjectListOptions>any());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "s3://bucket/dir/file?.csv",
            "s3://bucket/dir/*.csv",
            "s3://bucket/dir/file\\",
            "s3://bucket/dir/file{a,*.csv}",
            "s3://bucket/dir/file[*].csv",
            "s3://bucket/dir/file[?].csv",
            "s3://bucket/dir/file[!a].csv",
            "s3://bucket/dir/file[^a].csv"
    })
    void globListWithLimit_globLikePathFallsBackToListObjects(String uri) throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        Mockito.doReturn(new RemoteObjects(List.of(), false, null))
                .when(mockStorage).listObjectsWithOptions(
                        ArgumentMatchers.anyString(), ArgumentMatchers.<ObjectListOptions>any());

        GlobListing listing = deterministicFs.globListWithLimit(Location.of(uri), null, 0L, 0L);

        Assertions.assertTrue(listing.getFiles().isEmpty());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.anyString(), ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_characterClassIntersectionFallsBackToListAndKeepsAllMatches() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        List<RemoteObject> objects = List.of(
                new RemoteObject("dir/data+", "data+", null, 1L, 0L),
                new RemoteObject("dir/data-", "data-", null, 2L, 0L));
        Mockito.doReturn(new RemoteObjects(objects, false, null))
                .when(mockStorage).listObjectsWithOptions(
                        ArgumentMatchers.eq("s3://bucket/dir/"), ArgumentMatchers.<ObjectListOptions>any());

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/{data,data[&&-+]}"), null, 0L, 0L);

        Assertions.assertEquals(List.of("s3://bucket/dir/data+", "s3://bucket/dir/data-"),
                listing.getFiles().stream().map(entry -> entry.location().uri()).toList());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://bucket/dir/"), ArgumentMatchers.<ObjectListOptions>any());

        S3FileSystemProperties directoryProps = S3FileSystemProperties.of(Map.of(
                "s3.endpoint", "https://s3express-usw2-az1.us-west-2.amazonaws.com",
                "s3.region", "us-west-2"));
        S3FileSystem directoryBucketFs = new S3FileSystem(directoryProps, mockStorage);
        Mockito.doReturn(new RemoteObjects(List.of(
                new RemoteObject("dir/file+.csv", "file+.csv", null, 1L, 0L),
                new RemoteObject("dir/file-.csv", "file-.csv", null, 2L, 0L)), false, null))
                .when(mockStorage).listObjectsWithOptions(
                        ArgumentMatchers.eq("s3://bucket/dir/"), ArgumentMatchers.<ObjectListOptions>any());

        GlobListing dirListing = directoryBucketFs.globListWithLimit(
                Location.of("s3://bucket/dir/file[&&-+].csv"), null, 0L, 0L);

        Assertions.assertEquals(List.of("s3://bucket/dir/file+.csv", "s3://bucket/dir/file-.csv"),
                dirListing.getFiles().stream().map(entry -> entry.location().uri()).toList());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
    }

    @Test
    void globListWithLimit_unsignedRangeBeyondLongMaxUsesHead() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        for (String key : List.of("dir/file18446744073709551614.csv", "dir/file18446744073709551615.csv")) {
            Mockito.when(mockStorage.headObject("s3://bucket/" + key))
                    .thenReturn(new RemoteObject(key, key, null, 1L, 0L));
        }
        Mockito.doThrow(new IOException("ListBucket denied")).when(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.anyString(), ArgumentMatchers.<ObjectListOptions>any());

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/file{18446744073709551614..18446744073709551615}.csv"), null, 0L, 0L);

        Assertions.assertEquals(
                List.of("s3://bucket/dir/file18446744073709551614.csv",
                        "s3://bucket/dir/file18446744073709551615.csv"),
                listing.getFiles().stream().map(entry -> entry.location().uri()).toList());
        Mockito.verify(mockStorage, Mockito.times(2)).headObject(ArgumentMatchers.anyString());
        verifyNoListObjectsWithOptions();
    }

    @Test
    void globListWithLimit_literalBraceArmContainingRangeTextUsesHead() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        for (String key : List.of("dir/snapshot-2024..2025.csv", "dir/current.csv")) {
            Mockito.when(mockStorage.headObject("s3://bucket/" + key))
                    .thenReturn(new RemoteObject(key, key, null, 1L, 0L));
        }
        Mockito.doThrow(new IOException("ListBucket denied")).when(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.anyString(), ArgumentMatchers.<ObjectListOptions>any());

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/{snapshot-2024..2025,current}.csv"), null, 0L, 0L);

        Assertions.assertEquals(
                List.of("s3://bucket/dir/current.csv", "s3://bucket/dir/snapshot-2024..2025.csv"),
                listing.getFiles().stream().map(entry -> entry.location().uri()).toList());
        Mockito.verify(mockStorage, Mockito.times(2)).headObject(ArgumentMatchers.anyString());
        verifyNoListObjectsWithOptions();
    }

    @Test
    void globListWithLimit_dotSegmentKeyFallsBackToListToAvoidNormalizedAliases() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        Mockito.doReturn(new RemoteObjects(List.of(
                new RemoteObject("dir/part.csv", "part.csv", null, 1L, 0L),
                new RemoteObject("dir/snapshot-2024..2025.csv", "snapshot-2024..2025.csv", null, 2L, 0L)),
                false, null))
                .when(mockStorage).listObjectsWithOptions(
                        ArgumentMatchers.eq("s3://bucket/dir/"), ArgumentMatchers.<ObjectListOptions>any());

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/dir/{./part,snapshot-2024..2025}.csv"), null, 0L, 0L);

        Assertions.assertEquals(List.of("s3://bucket/dir/snapshot-2024..2025.csv"),
                listing.getFiles().stream().map(entry -> entry.location().uri()).toList());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://bucket/dir/"), ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_slashPrefixedOverflowUsesBucketRootListWithoutDuplicatingKeys() throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        Mockito.doReturn(new RemoteObjects(List.of(
                new RemoteObject("/a1.csv", "/a1.csv", null, 1L, 0L),
                new RemoteObject("a1.csv", "a1.csv", null, 2L, 0L)), false, null))
                .when(mockStorage).listObjectsWithOptions(
                        ArgumentMatchers.eq("s3://bucket/"), ArgumentMatchers.<ObjectListOptions>any());

        GlobListing listing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/{/a,a}{1..129}.csv"), null, 0L, 0L);

        Assertions.assertEquals(List.of("s3://bucket//a1.csv", "s3://bucket/a1.csv"),
                listing.getFiles().stream().map(entry -> entry.location().uri()).toList());

        GlobListing wildcardListing = deterministicFs.globListWithLimit(
                Location.of("s3://bucket/{/a,a}*"), null, 0L, 0L);

        Assertions.assertEquals(List.of("s3://bucket//a1.csv", "s3://bucket/a1.csv"),
                wildcardListing.getFiles().stream().map(entry -> entry.location().uri()).toList());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage, Mockito.times(2)).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://bucket/"), ArgumentMatchers.<ObjectListOptions>any());
    }

    @Test
    void globListWithLimit_listPrefixOverflowUsesSingleParentList() throws IOException {
        S3FileSystem listFs = newFileSystemWithDeterministicHeadOptions(false, 100, false);
        Mockito.doReturn(new RemoteObjects(List.of(
                new RemoteObject("dir/001/a.csv", "001/a.csv", null, 1L, 0L)), false, null))
                .when(mockStorage).listObjectsWithOptions(
                        ArgumentMatchers.eq("s3://bucket/dir/"), ArgumentMatchers.<ObjectListOptions>any());

        GlobListing listing = listFs.globListWithLimit(
                Location.of("s3://bucket/dir/{001..256}/{a,b}.csv"), null, 0L, 0L);

        Assertions.assertEquals(List.of("s3://bucket/dir/001/a.csv"),
                listing.getFiles().stream().map(entry -> entry.location().uri()).toList());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq("s3://bucket/dir/"), ArgumentMatchers.<ObjectListOptions>any());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "s3://bucket/",
            "s3://bucket/dir/"
    })
    void globListWithLimit_directoryLikePathFallsBackToListObjects(String uri) throws IOException {
        S3FileSystem deterministicFs = newFileSystemWithDeterministicHeadOptions(true, 100, false);
        Mockito.doReturn(new RemoteObjects(List.of(), false, null))
                .when(mockStorage).listObjectsWithOptions(
                        ArgumentMatchers.eq(uri), ArgumentMatchers.<ObjectListOptions>any());

        GlobListing listing = deterministicFs.globListWithLimit(Location.of(uri), null, 0L, 0L);

        Assertions.assertTrue(listing.getFiles().isEmpty());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
        Mockito.verify(mockStorage).listObjectsWithOptions(
                ArgumentMatchers.eq(uri), ArgumentMatchers.<ObjectListOptions>any());
    }

    // ------------------------------------------------------------------
    // newOutputFile().create() / createOrOverwrite()
    // ------------------------------------------------------------------

    @Test
    void create_throwsFileAlreadyExistsWhenObjectExists() throws IOException {
        Mockito.when(mockStorage.headObject("s3://bucket/existing"))
                .thenReturn(new RemoteObject("existing", "existing", null, 100L, 0L));

        DorisOutputFile out = fs.newOutputFile(Location.of("s3://bucket/existing"));
        Assertions.assertThrows(FileAlreadyExistsException.class, out::create);
    }

    @Test
    void create_succeedsWhenObjectDoesNotExist() throws IOException {
        Mockito.when(mockStorage.headObject("s3://bucket/new"))
                .thenThrow(new FileNotFoundException("missing"));

        DorisOutputFile out = fs.newOutputFile(Location.of("s3://bucket/new"));
        // Should not throw; underlying stream constructor does no I/O.
        Assertions.assertNotNull(out.create());
    }

    @Test
    void create_propagatesNonNotFoundIOException() throws IOException {
        IOException io500 = new IOException("server error");
        Mockito.when(mockStorage.headObject("s3://bucket/err")).thenThrow(io500);

        DorisOutputFile out = fs.newOutputFile(Location.of("s3://bucket/err"));
        IOException thrown = Assertions.assertThrows(IOException.class, out::create);
        Assertions.assertEquals(io500, thrown);
    }

    @Test
    void createOrOverwrite_doesNotProbeForExistence() throws IOException {
        DorisOutputFile out = fs.newOutputFile(Location.of("s3://bucket/anything"));
        Assertions.assertNotNull(out.createOrOverwrite());
        Mockito.verify(mockStorage, Mockito.never()).headObject(ArgumentMatchers.anyString());
    }

    // ------------------------------------------------------------------
    // close()
    // ------------------------------------------------------------------

    @Test
    void close_delegatesToObjStorage() throws IOException {
        fs.close();
        Mockito.verify(mockStorage).close();
    }

    // ------------------------------------------------------------------
    // deleteFiles() override (#12)
    // ------------------------------------------------------------------

    @Test
    void deleteFiles_groupsByBucketAndCallsBatchDeleteOncePerBucket() throws IOException {
        fs.deleteFiles(List.of(
                Location.of("s3://b1/a.txt"),
                Location.of("s3://b1/b.txt"),
                Location.of("s3://b2/c.txt")));

        Mockito.verify(mockStorage).deleteObjectsByKeys(
                ArgumentMatchers.eq("b1"),
                ArgumentMatchers.eq(List.of("a.txt", "b.txt")));
        Mockito.verify(mockStorage).deleteObjectsByKeys(
                ArgumentMatchers.eq("b2"),
                ArgumentMatchers.eq(List.of("c.txt")));
        // No per-key DeleteObject calls.
        Mockito.verify(mockStorage, Mockito.never()).deleteObject(ArgumentMatchers.anyString());
    }

    @Test
    void deleteFiles_emptyInputIsNoOp() throws IOException {
        fs.deleteFiles(List.of());
        Mockito.verify(mockStorage, Mockito.never()).deleteObjectsByKeys(
                ArgumentMatchers.anyString(), ArgumentMatchers.anyList());
    }

    // ------------------------------------------------------------------
    // globToRegex() — glob → regex conversion (#15)
    // ------------------------------------------------------------------

    @Test
    void globToRegex_starDoesNotCrossSlash() {
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(
                S3FileSystem.globToRegex("*.csv"));
        Assertions.assertTrue(p.matcher("foo.csv").matches());
        Assertions.assertFalse(p.matcher("dir/foo.csv").matches(),
                "single * must not cross /");
    }

    @Test
    void globToRegex_singleStarBoundedToOneLevel() {
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(
                S3FileSystem.globToRegex("dir/*.csv"));
        Assertions.assertTrue(p.matcher("dir/a.csv").matches());
        Assertions.assertFalse(p.matcher("dir/sub/x.csv").matches());
    }

    @Test
    void globToRegex_doubleStarCrossesSlash() {
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(
                S3FileSystem.globToRegex("**/*.csv"));
        Assertions.assertTrue(p.matcher("dir/a.csv").matches());
        Assertions.assertTrue(p.matcher("dir/sub/a.csv").matches());
        Assertions.assertTrue(p.matcher("a/b/c/d.csv").matches());
        // Sanity: a non-csv name is rejected.
        Assertions.assertFalse(p.matcher("dir/a.txt").matches());
    }

    @Test
    void globToRegex_characterClass() {
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(
                S3FileSystem.globToRegex("file[abc].csv"));
        Assertions.assertTrue(p.matcher("filea.csv").matches());
        Assertions.assertTrue(p.matcher("filec.csv").matches());
        Assertions.assertFalse(p.matcher("filed.csv").matches());
    }

    @Test
    void globToRegex_braceAlternation() {
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(
                S3FileSystem.globToRegex("file_{x,y}.csv"));
        Assertions.assertTrue(p.matcher("file_x.csv").matches());
        Assertions.assertTrue(p.matcher("file_y.csv").matches());
        Assertions.assertFalse(p.matcher("file_z.csv").matches());
    }

    @Test
    void globToRegex_oversizedNumericRangeKeepsRangeSemantics() {
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(
                S3FileSystem.globToRegex("date={1..10000000}/*"));
        Assertions.assertTrue(p.matcher("date=123/file.csv").matches());
        Assertions.assertTrue(p.matcher("date=10000000/file.csv").matches());
        Assertions.assertFalse(p.matcher("date=0/file.csv").matches());
        Assertions.assertFalse(p.matcher("date=10000001/file.csv").matches());
    }

    @Test
    void globToRegex_keysWithSpaceAreLiteral() {
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(
                S3FileSystem.globToRegex("file with space.csv"));
        Assertions.assertTrue(p.matcher("file with space.csv").matches());
    }

    @Test
    void globToRegex_keysWithColonAndBackslash() {
        // Glob "foo:bar/*" must accept S3 keys that contain ':' (illegal in Windows paths).
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(
                S3FileSystem.globToRegex("foo:bar/*"));
        Assertions.assertTrue(p.matcher("foo:bar/qux").matches());
        // Backslash in the key is not special; literal match still works.
        java.util.regex.Pattern p2 = java.util.regex.Pattern.compile(
                S3FileSystem.globToRegex("data/*.csv"));
        Assertions.assertTrue(p2.matcher("data/has\\backslash.csv").matches());
    }

    @Test
    void globToRegex_questionMarkMatchesSingleChar() {
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(
                S3FileSystem.globToRegex("file?.csv"));
        Assertions.assertTrue(p.matcher("fileA.csv").matches());
        Assertions.assertFalse(p.matcher("file.csv").matches());
        Assertions.assertFalse(p.matcher("fileAB.csv").matches());
    }

    @Test
    void globToRegex_escapedSpecialChars() {
        java.util.regex.Pattern p = java.util.regex.Pattern.compile(
                S3FileSystem.globToRegex("file\\*.csv"));
        Assertions.assertTrue(p.matcher("file*.csv").matches());
        Assertions.assertFalse(p.matcher("filea.csv").matches());
    }

    @Test
    void globListWithLimit_preservesOversizedNumericRangeAfterPrefixFallback()
            throws IOException {
        Mockito.when(mockStorage.listObjects(
                        ArgumentMatchers.eq("s3://bucket/date="),
                        ArgumentMatchers.any()))
                .thenReturn(new RemoteObjects(
                        List.of(
                                new RemoteObject("date=123/file.parquet",
                                        "file.parquet", null, 10L, 0L),
                                new RemoteObject("date=10000000/file.parquet",
                                        "file.parquet", null, 20L, 0L),
                                new RemoteObject("date=0/file.parquet",
                                        "file.parquet", null, 30L, 0L),
                                new RemoteObject("date=10000001/file.parquet",
                                        "file.parquet", null, 40L, 0L)),
                        false, null));

        GlobListing listing = fs.globListWithLimit(
                Location.of("s3://bucket/date={1..10000000}/*"), null, 0L, 0L);

        Assertions.assertEquals("date=", listing.getPrefix());
        Assertions.assertEquals(2, listing.getFiles().size());
        Assertions.assertEquals("s3://bucket/date=123/file.parquet",
                listing.getFiles().get(0).location().uri());
        Assertions.assertEquals("s3://bucket/date=10000000/file.parquet",
                listing.getFiles().get(1).location().uri());
        Mockito.verify(mockStorage).listObjects(
                ArgumentMatchers.eq("s3://bucket/date="), ArgumentMatchers.any());
    }

    @Test
    void globListWithLimit_usesSlashTerminatedPrefixForDirectoryBucket()
            throws IOException {
        S3FileSystemProperties properties = S3FileSystemProperties.of(Map.of(
                S3FileSystemProperties.ENDPOINT,
                "https://s3express-control.us-west-2.amazonaws.com"));
        S3FileSystem directoryBucketFs = new S3FileSystem(properties, mockStorage);
        Mockito.when(mockStorage.listObjects(
                        ArgumentMatchers.eq("s3://bucket/data/"),
                        ArgumentMatchers.any()))
                .thenReturn(new RemoteObjects(
                        List.of(
                                new RemoteObject("data/file1.csv",
                                        "file1.csv", null, 10L, 0L),
                                new RemoteObject("data/file10.csv",
                                        "file10.csv", null, 20L, 0L)),
                        false, null));

        GlobListing listing = directoryBucketFs.globListWithLimit(
                Location.of("s3://bucket/data/file?.csv"), null, 0L, 0L);

        Assertions.assertEquals("data/", listing.getPrefix());
        Assertions.assertEquals(1, listing.getFiles().size());
        Assertions.assertEquals("s3://bucket/data/file1.csv",
                listing.getFiles().get(0).location().uri());
        Mockito.verify(mockStorage).listObjects(
                ArgumentMatchers.eq("s3://bucket/data/"), ArgumentMatchers.any());
        Mockito.verify(mockStorage, Mockito.never()).listObjects(
                ArgumentMatchers.eq("s3://bucket/data/file"), ArgumentMatchers.any());
    }

    // ------------------------------------------------------------------
    // containsGlob() — only '*' and '?' are glob metacharacters (#17)
    // ------------------------------------------------------------------

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "s3://bucket/dir/has[brackets]/file.csv",
            "s3://bucket/dir/has{braces}/file.csv",
            "s3://bucket/dir/plain/file.csv",
            "s3://bucket/dir/has-dash_under.csv",
            "s3://bucket/dir/has(parens).csv"
    })
    void listFiles_doesNotTreatBracketsOrBracesAsGlob(String uri) throws IOException {
        // S3 keys may legally contain '[' and '{'; listFiles must NOT route them
        // through the glob path (which would prefix-truncate at the metacharacter
        // and almost certainly return zero matches). Verify by asserting that
        // listObjectsNonRecursive (the non-glob branch) is used.
        Mockito.when(mockStorage.listObjectsNonRecursive(
                ArgumentMatchers.anyString(), ArgumentMatchers.any()))
                .thenReturn(new RemoteObjects(List.of(), false, null));

        fs.listFiles(Location.of(uri));

        Mockito.verify(mockStorage).listObjectsNonRecursive(
                ArgumentMatchers.anyString(), ArgumentMatchers.any());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "s3://bucket/*/file.csv",
            "s3://bucket/dir?/file.csv"
    })
    void listFiles_crossSegmentGlobRoutesThroughRecursiveScan(String uri) throws IOException {
        // Cross-segment globs (wildcards in non-last segments) cannot be answered by a
        // single delimiter-mode listing, so they must fall back to the recursive
        // globListWithLimit path and must NOT touch listObjectsNonRecursive.
        try {
            fs.listFiles(Location.of(uri));
        } catch (Exception ignored) {
            // globListWithLimit may fail in-mock; routing assertion is below.
        }
        Mockito.verify(mockStorage, Mockito.never()).listObjectsNonRecursive(
                ArgumentMatchers.anyString(), ArgumentMatchers.any());
    }

    // ------------------------------------------------------------------
    // listFiles() cross-segment glob branch passes 0L (unlimited) per FileSystem contract (#18)
    // ------------------------------------------------------------------

    @Test
    void listFiles_crossSegmentGlobBranchRequestsUnlimitedByteAndFileCount() throws IOException {
        // Spy on the FileSystem so we can intercept globListWithLimit without
        // executing the real S3 listing. Verify that listFiles forwards 0L/0L
        // (unlimited) rather than the legacy -1L/-1L sentinel.
        S3FileSystem spyFs = Mockito.spy(fs);
        Mockito.doReturn(new org.apache.doris.filesystem.GlobListing(
                        List.of(), "bucket", "", ""))
                .when(spyFs).globListWithLimit(
                        ArgumentMatchers.any(Location.class),
                        ArgumentMatchers.any(),
                        ArgumentMatchers.anyLong(),
                        ArgumentMatchers.anyLong());

        spyFs.listFiles(Location.of("s3://bucket/*/file.csv"));

        Mockito.verify(spyFs).globListWithLimit(
                ArgumentMatchers.eq(Location.of("s3://bucket/*/file.csv")),
                ArgumentMatchers.isNull(),
                ArgumentMatchers.eq(0L),
                ArgumentMatchers.eq(0L));
    }

    // ------------------------------------------------------------------
    // S3InputFile caches HEAD across length()/exists()/newStream() (#21)
    // ------------------------------------------------------------------

    @Test
    void s3InputFile_singleHeadAcrossLengthExistsAndNewStream() throws IOException {
        Mockito.when(mockStorage.headObject("s3://bucket/file.bin"))
                .thenReturn(new RemoteObject("file.bin", "file.bin", "etag", 4242L, 12345L));

        org.apache.doris.filesystem.DorisInputFile in = fs.newInputFile(Location.of("s3://bucket/file.bin"));
        Assertions.assertEquals(4242L, in.length());
        Assertions.assertTrue(in.exists());
        Assertions.assertEquals(12345L, in.lastModifiedTime());
        in.newStream().close();

        // Exactly one HEAD across all four metadata-using calls.
        Mockito.verify(mockStorage, Mockito.times(1)).headObject("s3://bucket/file.bin");
        // No separate headObjectLastModified round-trip.
        Mockito.verify(mockStorage, Mockito.never()).headObjectLastModified(ArgumentMatchers.anyString());
    }

    @Test
    void s3InputFile_existsCachedAsFalseOnNotFound() throws IOException {
        Mockito.when(mockStorage.headObject("s3://bucket/missing"))
                .thenThrow(new FileNotFoundException("nope"));

        org.apache.doris.filesystem.DorisInputFile in = fs.newInputFile(Location.of("s3://bucket/missing"));
        Assertions.assertFalse(in.exists());
        Assertions.assertFalse(in.exists());

        Mockito.verify(mockStorage, Mockito.times(1)).headObject("s3://bucket/missing");
    }

    // ------------------------------------------------------------------
    // S3SeekableInputStream read-ahead (#24)
    // ------------------------------------------------------------------

    /**
     * #24: a sequence of single-byte {@code read()} calls within the read-ahead window must
     * trigger only ONE underlying {@code openInputStreamAt} call, because the
     * {@code BufferedInputStream} wrapper serves subsequent reads from its in-memory buffer.
     */
    @Test
    void s3SeekableInputStream_singleByteReadsServedFromBuffer() throws IOException {
        byte[] payload = new byte[256];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) i;
        }
        Mockito.when(mockStorage.headObject("s3://bucket/file"))
                .thenReturn(new RemoteObject("file", "file", null, (long) payload.length, 0L));
        Mockito.when(mockStorage.openInputStreamAt(ArgumentMatchers.eq("s3://bucket/file"),
                        ArgumentMatchers.eq(0L)))
                .thenReturn(new java.io.ByteArrayInputStream(payload));

        org.apache.doris.filesystem.DorisInputFile in = fs.newInputFile(Location.of("s3://bucket/file"));
        try (org.apache.doris.filesystem.DorisInputStream is = in.newStream()) {
            for (int i = 0; i < payload.length; i++) {
                Assertions.assertEquals(payload[i] & 0xFF, is.read(),
                        "byte " + i + " mismatch");
            }
        }

        // Exactly one GET despite 256 single-byte reads.
        Mockito.verify(mockStorage, Mockito.times(1))
                .openInputStreamAt(ArgumentMatchers.eq("s3://bucket/file"),
                        ArgumentMatchers.eq(0L));
    }

    /**
     * #24: a {@code seek()} past the buffered window must invalidate the buffer and trigger
     * a fresh {@code openInputStreamAt} call at the new offset.
     */
    @Test
    void s3SeekableInputStream_seekTriggersNewGetObject() throws IOException {
        byte[] payload = new byte[256];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) i;
        }
        Mockito.when(mockStorage.headObject("s3://bucket/file"))
                .thenReturn(new RemoteObject("file", "file", null, (long) payload.length, 0L));
        // Each invocation returns a fresh stream so seek/re-open works.
        Mockito.when(mockStorage.openInputStreamAt(ArgumentMatchers.eq("s3://bucket/file"),
                        ArgumentMatchers.anyLong()))
                .thenAnswer(inv -> {
                    long off = inv.getArgument(1);
                    return new java.io.ByteArrayInputStream(payload, (int) off,
                            payload.length - (int) off);
                });

        org.apache.doris.filesystem.DorisInputFile in = fs.newInputFile(Location.of("s3://bucket/file"));
        try (org.apache.doris.filesystem.DorisInputStream is = in.newStream()) {
            Assertions.assertEquals(0, is.read());
            is.seek(128);
            Assertions.assertEquals(128, is.read());
        }

        Mockito.verify(mockStorage, Mockito.times(1))
                .openInputStreamAt(ArgumentMatchers.eq("s3://bucket/file"), ArgumentMatchers.eq(0L));
        Mockito.verify(mockStorage, Mockito.times(1))
                .openInputStreamAt(ArgumentMatchers.eq("s3://bucket/file"), ArgumentMatchers.eq(128L));
    }

    /**
     * #24: {@code close()} must release the underlying buffered stream.
     */
    @Test
    void s3SeekableInputStream_closeReleasesBuffer() throws IOException {
        byte[] payload = new byte[]{1, 2, 3};
        Mockito.when(mockStorage.headObject("s3://bucket/file"))
                .thenReturn(new RemoteObject("file", "file", null, (long) payload.length, 0L));
        java.util.concurrent.atomic.AtomicBoolean closed = new java.util.concurrent.atomic.AtomicBoolean(false);
        Mockito.when(mockStorage.openInputStreamAt(ArgumentMatchers.eq("s3://bucket/file"),
                        ArgumentMatchers.eq(0L)))
                .thenReturn(new java.io.ByteArrayInputStream(payload) {
                    @Override
                    public void close() throws IOException {
                        closed.set(true);
                        super.close();
                    }
                });

        org.apache.doris.filesystem.DorisInputFile in = fs.newInputFile(Location.of("s3://bucket/file"));
        org.apache.doris.filesystem.DorisInputStream is = in.newStream();
        Assertions.assertEquals(1, is.read()); // forces open
        is.close();

        Assertions.assertTrue(closed.get(),
                "Underlying input stream must be closed when seekable stream closes");
        Assertions.assertThrows(IOException.class, is::read,
                "read() after close() must throw");
    }

    // ------------------------------------------------------------------
    // listFiles() — single-level glob (HDFS-aligned semantics)
    // ------------------------------------------------------------------

    @Test
    void listFiles_singleLevelGlobMatchesBasenameAndSkipsSubdirs() throws IOException {
        // Parent prefix listing (delimiter mode) returns:
        //   - the parent directory marker (skipped)
        //   - 2 matching files: data_2024_01.csv, data_2024_02.csv
        //   - 1 non-matching file: notes.txt
        //   - 1 sub-directory marker: sub/ (skipped)
        // CommonPrefixes (sub/) won't appear in Contents at all because of delimiter.
        // A file that lives one level deeper (sub/inner.csv) must NOT be returned —
        // delimiter-mode listing wouldn't surface it; we double-check the non-recursion.
        Mockito.when(mockStorage.listObjectsNonRecursive(
                ArgumentMatchers.eq("s3://bucket/dir/"), ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(
                        List.of(
                                new RemoteObject("dir/", "", null, 0L, 0L),
                                new RemoteObject("dir/data_2024_01.csv", "data_2024_01.csv",
                                        null, 11L, 0L),
                                new RemoteObject("dir/data_2024_02.csv", "data_2024_02.csv",
                                        null, 12L, 0L),
                                new RemoteObject("dir/notes.txt", "notes.txt", null, 5L, 0L),
                                new RemoteObject("dir/sub/", "sub/", null, 0L, 0L)),
                        false, null));

        List<org.apache.doris.filesystem.FileEntry> files =
                fs.listFiles(Location.of("s3://bucket/dir/data_2024_*.csv"));

        Assertions.assertEquals(2, files.size());
        java.util.Set<String> uris = new java.util.HashSet<>();
        for (org.apache.doris.filesystem.FileEntry e : files) {
            uris.add(e.location().uri());
            Assertions.assertFalse(e.isDirectory());
        }
        Assertions.assertTrue(uris.contains("s3://bucket/dir/data_2024_01.csv"));
        Assertions.assertTrue(uris.contains("s3://bucket/dir/data_2024_02.csv"));
        // Recursive flat list MUST NOT have been used.
        Mockito.verify(mockStorage, Mockito.never()).listObjects(
                ArgumentMatchers.anyString(), ArgumentMatchers.any());
    }

    @Test
    void listFiles_singleLevelGlobReturnsEmptyWhenNoMatches() throws IOException {
        Mockito.when(mockStorage.listObjectsNonRecursive(
                ArgumentMatchers.eq("s3://bucket/dir/"), ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(
                        List.of(
                                new RemoteObject("dir/notes.txt", "notes.txt", null, 5L, 0L),
                                new RemoteObject("dir/readme.md", "readme.md", null, 7L, 0L)),
                        false, null));

        List<org.apache.doris.filesystem.FileEntry> files =
                fs.listFiles(Location.of("s3://bucket/dir/data_*.csv"));

        Assertions.assertTrue(files.isEmpty());
    }

    @Test
    void listFiles_singleLevelGlobIsNonRecursive() throws IOException {
        // Even if the underlying mock returns a deeper key (which a real S3 delimiter
        // listing would not), the basename matcher must reject "parent/2024/foo/bar.parquet"
        // for glob "s3://b/parent/2024_*" because cross-prefix recursion is forbidden
        // for single-level globs.
        Mockito.when(mockStorage.listObjectsNonRecursive(
                ArgumentMatchers.eq("s3://bucket/parent/"), ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(
                        List.of(
                                new RemoteObject("parent/2024_jan.parquet", "2024_jan.parquet",
                                        null, 10L, 0L),
                                new RemoteObject("parent/2024/foo/bar.parquet",
                                        "2024/foo/bar.parquet", null, 20L, 0L)),
                        false, null));

        List<org.apache.doris.filesystem.FileEntry> files =
                fs.listFiles(Location.of("s3://bucket/parent/2024_*"));

        Assertions.assertEquals(1, files.size());
        Assertions.assertEquals("s3://bucket/parent/2024_jan.parquet",
                files.get(0).location().uri());
    }

    @Test
    void listFiles_singleLevelGlobPaginatesAcrossContinuationTokens() throws IOException {
        Mockito.when(mockStorage.listObjectsNonRecursive(
                ArgumentMatchers.eq("s3://bucket/dir/"), ArgumentMatchers.isNull()))
                .thenReturn(new RemoteObjects(
                        List.of(new RemoteObject("dir/a.csv", "a.csv", null, 1L, 0L)),
                        true, "tok1"));
        Mockito.when(mockStorage.listObjectsNonRecursive(
                ArgumentMatchers.eq("s3://bucket/dir/"), ArgumentMatchers.eq("tok1")))
                .thenReturn(new RemoteObjects(
                        List.of(new RemoteObject("dir/b.csv", "b.csv", null, 2L, 0L)),
                        false, null));

        List<org.apache.doris.filesystem.FileEntry> files =
                fs.listFiles(Location.of("s3://bucket/dir/*.csv"));

        Assertions.assertEquals(2, files.size());
    }

    @Test
    void listFiles_crossSegmentGlobStillRecursive() throws IOException {
        // A cross-segment glob must NOT call listObjectsNonRecursive on the parent;
        // the recursive globListWithLimit path runs instead. Use a spy to assert
        // dispatch without executing the real S3 scan.
        S3FileSystem spyFs = Mockito.spy(fs);
        Mockito.doReturn(new org.apache.doris.filesystem.GlobListing(
                        List.of(), "bucket", "", ""))
                .when(spyFs).globListWithLimit(
                        ArgumentMatchers.any(Location.class), ArgumentMatchers.any(),
                        ArgumentMatchers.anyLong(), ArgumentMatchers.anyLong());

        spyFs.listFiles(Location.of("s3://bucket/a/*/b.parquet"));

        Mockito.verify(spyFs).globListWithLimit(
                ArgumentMatchers.eq(Location.of("s3://bucket/a/*/b.parquet")),
                ArgumentMatchers.isNull(),
                ArgumentMatchers.eq(0L), ArgumentMatchers.eq(0L));
        Mockito.verify(mockStorage, Mockito.never()).listObjectsNonRecursive(
                ArgumentMatchers.anyString(), ArgumentMatchers.any());
    }

    // ------------------------------------------------------------------
    // isSingleLevelGlob() — package-visible static
    // ------------------------------------------------------------------

    @Test
    void isSingleLevelGlob_lastSegmentWildcardIsTrue() {
        Assertions.assertTrue(S3FileSystem.isSingleLevelGlob("s3://bucket/dir/*.csv"));
        Assertions.assertTrue(S3FileSystem.isSingleLevelGlob("s3://bucket/dir/file?.csv"));
        Assertions.assertTrue(S3FileSystem.isSingleLevelGlob("s3://bucket/2024_*"));
    }

    @Test
    void isSingleLevelGlob_noWildcardIsFalse() {
        Assertions.assertFalse(S3FileSystem.isSingleLevelGlob("s3://bucket/dir/file.csv"));
        Assertions.assertFalse(S3FileSystem.isSingleLevelGlob("s3://bucket/dir/has[brackets].csv"));
        Assertions.assertFalse(S3FileSystem.isSingleLevelGlob("s3://bucket/dir/has{braces}.csv"));
    }

    @Test
    void isSingleLevelGlob_wildcardInNonLastSegmentIsFalse() {
        Assertions.assertFalse(S3FileSystem.isSingleLevelGlob("s3://bucket/*/file.csv"));
        Assertions.assertFalse(S3FileSystem.isSingleLevelGlob("s3://bucket/a/*/b.parquet"));
        Assertions.assertFalse(S3FileSystem.isSingleLevelGlob("s3://bucket/a/b?/c.parquet"));
    }

    @Test
    void isSingleLevelGlob_wildcardInBothSegmentsIsFalse() {
        Assertions.assertFalse(S3FileSystem.isSingleLevelGlob("s3://bucket/a*b/c*d.csv"));
    }
}
