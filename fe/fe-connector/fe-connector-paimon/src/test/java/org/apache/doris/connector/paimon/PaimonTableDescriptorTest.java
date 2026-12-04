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

package org.apache.doris.connector.paimon;

import org.apache.doris.thrift.TPaimonTableDesc;

import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class PaimonTableDescriptorTest {
    @Test
    public void testCommonDescriptorPreservesPreparedSchema() {
        Map<String, String> options = new HashMap<>();
        options.put("branch", "audit");
        options.put("read.batch-size", "37");
        TableSchema schema = new TableSchema(7,
                Arrays.asList(DataTypes.FIELD(3, "id", DataTypes.INT()),
                        DataTypes.FIELD(8, "value", DataTypes.STRING())),
                12, Collections.emptyList(), Collections.emptyList(), options, "schema comment");
        Map<String, String> storage = s3Properties();
        Map<String, String> original = new HashMap<>(storage);

        TPaimonTableDesc descriptor = PaimonTableDescriptor.describe(
                "s3://bucket/db.db/t", schema, "db", "t", storage);
        TableSchema restored = JsonSerdeUtil.fromJson(descriptor.getSchemaJson(), TableSchema.class);
        Assertions.assertEquals(schema.id(), restored.id());
        Assertions.assertEquals(schema.highestFieldId(), restored.highestFieldId());
        Assertions.assertEquals(schema.fields(), restored.fields());
        Assertions.assertEquals(schema.options(), restored.options());
        Assertions.assertEquals("audit", descriptor.getBranch());
        Assertions.assertEquals("db", descriptor.getDatabaseName());
        Assertions.assertEquals("t", descriptor.getTableName());
        Assertions.assertEquals("s3://bucket/db.db/t", descriptor.getTablePath());
        Assertions.assertFalse(descriptor.isSetCatalogContext());
        Assertions.assertFalse(restored.options().containsKey("write.parquet-buffer-size"));
        Assertions.assertEquals(original, storage);
        Assertions.assertEquals(original, descriptor.getStorageOptions());
    }

    private static Map<String, String> s3Properties() {
        Map<String, String> storage = new HashMap<>();
        storage.put("AWS_ACCESS_KEY", "access");
        storage.put("AWS_SECRET_KEY", "secret");
        storage.put("AWS_TOKEN", "token");
        storage.put("AWS_ENDPOINT", "https://endpoint");
        storage.put("AWS_REGION", "region");
        storage.put("use_path_style", "true");
        return storage;
    }
}
