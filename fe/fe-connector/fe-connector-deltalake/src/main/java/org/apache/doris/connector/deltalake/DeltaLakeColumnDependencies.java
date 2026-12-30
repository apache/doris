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

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;

import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;

import java.util.List;

/** Resolve logical paths on the snapshot being edited, including after an ALTER conflict. */
final class DeltaLakeColumnDependencies {
    private DeltaLakeColumnDependencies() {
    }

    static void checkChange(StructType schema, ConnectorColumnPath path) {
        check(schema, path, false);
    }

    static void checkParentShape(StructType schema, ConnectorColumnPath path) {
        // Adding or moving a field changes a whole-struct value, but leaves individual siblings intact.
        check(schema, path.getParentPath(), true);
    }

    private static void check(StructType schema, ConnectorColumnPath path, boolean wholeStruct) {
        for (StructField field : schema.fields()) {
            if (!field.getMetadata().contains(DeltaLakeWriteRules.GENERATION)) {
                continue;
            }
            if (field.getName().equalsIgnoreCase(path.getTopLevelName())) {
                throw new DorisConnectorException("Cannot change generated Delta Lake column " + path);
            }
            String sql = field.getMetadata().getString(DeltaLakeWriteRules.GENERATION);
            for (ConnectorColumnPath ref : DeltaLakeGenerationExpressions.references(schema, sql)) {
                if ((!wholeStruct || ref.getParts().size() <= path.getParts().size())
                        && overlaps(ref.getParts(), path.getParts())) {
                    throw new DorisConnectorException("Cannot change Delta Lake column " + path
                            + " referenced by generated column " + field.getName());
                }
            }
        }
    }

    // A reference to an entire struct covers its children. Dropping a parent also destroys its children.
    private static boolean overlaps(List<String> left, List<String> right) {
        for (int i = 0; i < Math.min(left.size(), right.size()); i++) {
            if (!left.get(i).equalsIgnoreCase(right.get(i))) {
                return false;
            }
        }
        return true;
    }
}
