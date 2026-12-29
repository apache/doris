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

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.ExpressionHandler;
import io.delta.kernel.engine.FileReadResult;
import io.delta.kernel.engine.FileSystemClient;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.engine.MetricsReporter;
import io.delta.kernel.engine.ParquetHandler;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;
import io.delta.kernel.utils.FileStatus;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/** Extend only checkpoint replay projections, preserving the catalog engine and its publication handlers. */
record DeltaCheckpointEngine(Engine delegate) implements Engine, JsonHandler, ParquetHandler {
    @Override
    public JsonHandler getJsonHandler() {
        return this;
    }

    @Override
    public ParquetHandler getParquetHandler() {
        return this;
    }

    @Override
    public CloseableIterator<ColumnarBatch> readJsonFiles(CloseableIterator<FileStatus> files,
            StructType schema, Optional<Predicate> predicate) throws IOException {
        return delegate.getJsonHandler().readJsonFiles(
                files, DeltaKernelCompat.checkpointProjection(schema), predicate);
    }

    @Override
    public CloseableIterator<FileReadResult> readParquetFiles(CloseableIterator<FileStatus> files,
            StructType schema, Optional<Predicate> predicate) throws IOException {
        return delegate.getParquetHandler().readParquetFiles(
                files, DeltaKernelCompat.checkpointProjection(schema), predicate);
    }

    @Override
    public ColumnarBatch parseJson(ColumnVector json, StructType schema, Optional<ColumnVector> selection) {
        return delegate.getJsonHandler().parseJson(json, schema, selection);
    }

    @Override
    public void writeJsonFileAtomically(String path, CloseableIterator<Row> rows, boolean overwrite)
            throws IOException {
        delegate.getJsonHandler().writeJsonFileAtomically(path, rows, overwrite);
    }

    @Override
    public void writeParquetFileAtomically(String path, CloseableIterator<FilteredColumnarBatch> data)
            throws IOException {
        delegate.getParquetHandler().writeParquetFileAtomically(path, data);
    }

    @Override
    public CloseableIterator<DataFileStatus> writeParquetFiles(String path,
            CloseableIterator<FilteredColumnarBatch> data, List<Column> statsColumns) throws IOException {
        return delegate.getParquetHandler().writeParquetFiles(path, data, statsColumns);
    }

    @Override
    public ExpressionHandler getExpressionHandler() {
        return delegate.getExpressionHandler();
    }

    @Override
    public FileSystemClient getFileSystemClient() {
        return delegate.getFileSystemClient();
    }

    @Override
    public List<MetricsReporter> getMetricsReporters() {
        return delegate.getMetricsReporters();
    }
}
