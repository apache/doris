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

import org.apache.doris.backup.Status;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.fs.remote.RemoteFile;

import java.util.ArrayList;
import java.util.List;

public class FileSystemDirectoryLister implements DirectoryLister {
    @Override
    public RemoteIterator<RemoteFile> listFilesUncached(FileSystem fs, boolean recursive, TableIf table,
            String location, java.util.function.BooleanSupplier cancelled) throws FileSystemIOException {
        return fs.listFilesIterator(location, recursive, cancelled);
    }

    public RemoteIterator<RemoteFile> listFiles(FileSystem fs, boolean recursive, TableIf table, String location)
            throws FileSystemIOException {
        return listFiles(fs, recursive, table, location, null);
    }

    @Override
    public RemoteIterator<RemoteFile> listFiles(FileSystem fs, boolean recursive, TableIf table, String location,
            Runnable checkCancelled) throws FileSystemIOException {
        List<RemoteFile> result = new ArrayList<>();
        Status status = checkCancelled == null ? fs.listFiles(location, recursive, result)
                : fs.listFiles(location, recursive, result, checkCancelled);
        if (!status.ok()) {
            throw new FileSystemIOException(status.getErrCode(), status.getErrMsg());
        }
        return new RemoteFileRemoteIterator(result);
    }
}
