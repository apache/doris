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

import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.defaults.engine.DefaultJsonHandler;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.engine.ParquetHandler;
import io.delta.kernel.utils.CloseableIterator;

import java.io.IOException;

/** Default Kernel services with connector-owned Parquet publication and checksum compatibility. */
class DeltaLakeEngine extends DefaultEngine {
    private final ParquetHandler parquet;
    private final DeltaLakeFileIO fileIO;

    static DeltaLakeEngine create(DeltaLakeFileIO io) {
        return new DeltaLakeEngine(io);
    }

    DeltaLakeEngine(DeltaLakeFileIO io) {
        super(io);
        fileIO = io;
        parquet = new DeltaLakeParquetHandler(io);
    }

    DeltaLakeFileIO fileIO() {
        return fileIO;
    }

    @Override
    public JsonHandler getJsonHandler() {
        return new DefaultJsonHandler(fileIO) {
            @Override
            public void writeJsonFileAtomically(String path, CloseableIterator<Row> rows, boolean overwrite)
                    throws IOException {
                super.writeJsonFileAtomically(path, DeltaKernelCompat.jsonWriteRows(path, rows), overwrite);
            }
        };
    }

    @Override
    public ParquetHandler getParquetHandler() {
        return parquet;
    }
}
