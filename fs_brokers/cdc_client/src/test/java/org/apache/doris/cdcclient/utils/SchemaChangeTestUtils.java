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

import org.apache.doris.cdcclient.source.deserialize.DeserializeResult;
import org.apache.doris.job.cdc.CdcColumn;
import org.apache.doris.job.cdc.request.AlterTableRequest;

import java.util.List;

public final class SchemaChangeTestUtils {
    private SchemaChangeTestUtils() {}

    public static List<String> describeChanges(DeserializeResult result) {
        return result.getSchemaChanges() == null ? null : result.getSchemaChanges().stream()
                .map(request -> describe(request, "doris_db")).toList();
    }

    public static String describe(AlterTableRequest request, String db) {
        String prefix = "ALTER TABLE `" + db + "`.`" + request.getTableName() + "` ";
        if (request.getOperation() == AlterTableRequest.Operation.DROP) {
            return prefix + "DROP COLUMN `" + request.getColumnName() + "`";
        }
        CdcColumn column = request.getColumn();
        return prefix + "ADD COLUMN `" + column.getName() + "` " + column.getDorisType()
                + (column.getComment() == null || column.getComment().isEmpty() ? ""
                : " COMMENT '" + column.getComment().replace("'", "''") + "'");
    }

}
