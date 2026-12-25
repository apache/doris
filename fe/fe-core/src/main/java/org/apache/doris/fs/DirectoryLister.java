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
// This file is copied from
// https://github.com/trinodb/trino/blob/438/plugin/trino-hive/src/main/java/io/trino/plugin/hive/fs/DirectoryLister.java
// and modified by Doris

package org.apache.doris.fs;

import org.apache.doris.catalog.TableIf;
import org.apache.doris.fs.remote.RemoteFile;

import java.util.function.BooleanSupplier;

public interface DirectoryLister {
    default RemoteIterator<RemoteFile> listFilesUncached(FileSystem fs, boolean recursive, TableIf table,
            String location, BooleanSupplier cancelled) throws FileSystemIOException {
        return listFiles(fs, recursive, table, location);
    }

    RemoteIterator<RemoteFile> listFiles(FileSystem fs, boolean recursive, TableIf table, String location)
            throws FileSystemIOException;

    default RemoteIterator<RemoteFile> listFiles(FileSystem fs, boolean recursive, TableIf table, String location,
            Runnable checkCancelled) throws FileSystemIOException {
        checkCancelled.run();
        return listFiles(fs, recursive, table, location);
    }
}
