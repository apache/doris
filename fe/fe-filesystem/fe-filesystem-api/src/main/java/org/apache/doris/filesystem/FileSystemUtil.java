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

package org.apache.doris.filesystem;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class FileSystemUtil {
    private static final Pattern SCHEME = Pattern.compile("^([a-zA-Z][a-zA-Z0-9+.-]*):/");

    public static void asyncRenameFiles(FileSystem fs,
                                        Executor executor,
                                        List<CompletableFuture<?>> renameFileFutures,
                                        AtomicBoolean cancelled,
                                        String origFilePath,
                                        String destFilePath,
                                        List<String> fileNames) {
        for (String fileName : fileNames) {
            String source = joinPath(origFilePath, fileName);
            String target = joinPath(destFilePath, fileName);
            renameFileFutures.add(CompletableFuture.runAsync(() -> {
                if (cancelled.get()) {
                    return;
                }
                try {
                    fs.rename(Location.of(source), Location.of(target));
                } catch (java.io.IOException e) {
                    throw new RuntimeException(e.getMessage(), e);
                }
            }, executor));
        }
    }

    public static void asyncRenameDir(FileSystem fs,
                                      Executor executor,
                                      List<CompletableFuture<?>> renameFileFutures,
                                      AtomicBoolean cancelled,
                                      String origFilePath,
                                      String destFilePath,
                                      Runnable runWhenPathNotExist) {
        renameFileFutures.add(CompletableFuture.runAsync(() -> {
            if (cancelled.get()) {
                return;
            }
            try {
                fs.renameDirectory(Location.of(origFilePath), Location.of(destFilePath), runWhenPathNotExist);
            } catch (java.io.IOException e) {
                throw new RuntimeException(e.getMessage(), e);
            }
        }, executor));
    }

    /**
     * Extract the root without parsing the filename. A writer prefix can contain literal spaces,
     * percent signs and fragments. A missing authority selects the default ViewFS mount table.
     */
    public static String fileSystemRoot(String path) {
        Matcher scheme = SCHEME.matcher(path);
        if (!scheme.find()) {
            return null;
        }
        int delimiter = scheme.end(1);
        int authorityStart = delimiter + 3;
        if (!path.startsWith("://", delimiter) || path.length() == authorityStart
                || path.charAt(authorityStart) == '/') {
            return path.substring(0, delimiter) + ":///";
        }
        int slash = path.indexOf('/', authorityStart);
        return slash < 0 ? path : path.substring(0, slash);
    }

    /** A recursive cleanup needs a directory below the filesystem root, even after resolving dot segments. */
    public static String outputDirectoryForDeletion(String path) {
        String root = fileSystemRoot(path);
        int start = 0;
        if (root != null) {
            start = root.endsWith(":///") ? path.indexOf(':') + 1 : root.length();
        }
        int end = path.lastIndexOf('/');
        String error = "delete_existing_files requires a non-root output directory";
        if (end <= start) {
            throw new IllegalArgumentException(error);
        }
        boolean hasDirectory = false;
        for (String part : path.substring(start, end).split("/")) {
            // Do not let a parent reference change the directory selected for recursive deletion.
            if ("..".equals(part)) {
                throw new IllegalArgumentException(error);
            }
            if (!part.isBlank() && !".".equals(part)) {
                hasDirectory = true;
            }
        }
        if (!hasDirectory) {
            throw new IllegalArgumentException(error);
        }
        return path.substring(0, end + 1);
    }

    private static String joinPath(String parent, String child) {
        return parent.endsWith("/") ? parent + child : parent + "/" + child;
    }

    /**
     * Returns the parent directory of the given path (including the trailing slash).
     * If the path contains no slash, returns the path unchanged.
     *
     * <p>Examples:
     * <pre>
     *   "hdfs://nn/a/b/file.csv"  →  "hdfs://nn/a/b/"
     *   "hdfs://nn/file.csv"      →  "hdfs://nn/"
     *   "file.csv"                →  "file.csv"
     * </pre>
     */
    public static String extractParentDirectory(String path) {
        int lastSlash = path.lastIndexOf('/');
        if (lastSlash >= 0) {
            return path.substring(0, lastSlash + 1);
        }
        return path;
    }
}
