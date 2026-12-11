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

package org.apache.doris.connector.lance;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;
import org.lance.namespace.model.AddColumnsEntry;
import org.lance.namespace.model.AlterColumnsEntry;

import java.io.IOException;

/** The scalar namespace mutations admitted by LanceDdl, with their on-wire JSON values. */
final class LanceDdlRequests {
    private LanceDdlRequests() {
    }

    static AddColumnsEntry added(String name, String expression) {
        return new AddedColumn(name, expression);
    }

    static AlterColumnsEntry altered(String path) {
        return new AlteredColumn(path);
    }

    // DirectoryNamespace 12.0.0 omits JsonNullableModule from its private mapper. The generated
    // model otherwise sends {"expression":{"present":true}} instead of the required string.
    // Request-local serializers also work with the REST mapper and never modify SDK-global state.
    @JsonSerialize(using = AddColumnSerializer.class)
    private static final class AddedColumn extends AddColumnsEntry {
        private AddedColumn(String name, String expression) {
            name(name);
            expression(expression);
        }
    }

    @JsonSerialize(using = AlterColumnSerializer.class)
    private static final class AlteredColumn extends AlterColumnsEntry {
        private AlteredColumn(String path) {
            path(path);
        }
    }

    public static final class AddColumnSerializer extends StdSerializer<AddColumnsEntry> {
        public AddColumnSerializer() {
            super(AddColumnsEntry.class);
        }

        @Override
        public void serialize(AddColumnsEntry value, JsonGenerator output, SerializerProvider provider)
                throws IOException {
            output.writeStartObject();
            output.writeStringField("name", value.getName());
            output.writeStringField("expression", value.getExpression());
            output.writeEndObject();
        }
    }

    public static final class AlterColumnSerializer extends StdSerializer<AlterColumnsEntry> {
        public AlterColumnSerializer() {
            super(AlterColumnsEntry.class);
        }

        @Override
        public void serialize(AlterColumnsEntry value, JsonGenerator output, SerializerProvider provider)
                throws IOException {
            output.writeStartObject();
            output.writeStringField("path", value.getPath());
            if (value.getDataType() != null) {
                output.writeObjectField("data_type", value.getDataType());
            }
            if (value.getRename() != null) {
                output.writeStringField("rename", value.getRename());
            }
            if (value.getNullable() != null) {
                output.writeBooleanField("nullable", value.getNullable());
            }
            output.writeEndObject();
        }
    }
}
