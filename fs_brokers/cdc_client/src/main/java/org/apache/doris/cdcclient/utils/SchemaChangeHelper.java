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

package org.apache.doris.cdcclient.utils;

import org.apache.doris.cdcclient.source.factory.DataSource;
import org.apache.doris.cdcclient.source.schema.CdcSourceColumn;
import org.apache.doris.job.cdc.CdcColumn;
import org.apache.doris.job.cdc.request.AlterTableRequest;

import io.debezium.relational.Column;

public final class SchemaChangeHelper {
    private SchemaChangeHelper() {}

    public static AlterTableRequest addColumn(
            CdcTypeMapper mapper, String table, CdcSourceColumn column) {
        String type = mapper.map(column, false);
        // Existing target rows are not backfilled with source defaults, so ADD stays nullable.
        return AlterTableRequest.addColumn(
                table,
                new CdcColumn(
                        column.getName(), column.getNativeType(), type, true, column.getComment()));
    }

    public static CdcSourceColumn sourceColumn(DataSource source, Column column) {
        String type = column.typeName();
        Integer scale = column.scale().orElse(null);
        if (source == DataSource.POSTGRES
                && scale != null
                && ("numeric".equalsIgnoreCase(type) || "_numeric".equalsIgnoreCase(type))) {
            scale = PostgresNumericUtils.normalizeScale(scale);
        }
        return CdcSourceColumn.builder()
                .name(column.name())
                .comment(column.comment())
                .nativeType(type)
                .length(column.length() < 0 ? null : column.length())
                .precision(column.length() < 0 ? null : column.length())
                .scale(scale)
                .build();
    }
}
