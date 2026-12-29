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

package org.apache.doris.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.serializer.InternalArraySerializer;
import org.apache.paimon.mergetree.compact.aggregate.FieldMergeMapAgg;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldMergeMapAggFactory;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.MapType;

/** JNI fallback for merge_map with constructed keys on columnar files. */
public final class PaimonJniMapFactory extends FieldMergeMapAggFactory {
    static final String IDENTIFIER = "doris_merge_map";

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public FieldMergeMapAgg create(DataType type, CoreOptions options, String field) {
        return new BinaryKeyMerge((MapType) type);
    }

    private static final class BinaryKeyMerge extends FieldMergeMapAgg {
        private static final long serialVersionUID = 1L;

        private final InternalArraySerializer serializer;

        BinaryKeyMerge(MapType type) {
            super("merge_map", type);
            serializer = new InternalArraySerializer(type.getKeyType());
        }

        @Override
        public Object agg(Object accumulator, Object input) {
            if (accumulator == null || input == null) {
                return accumulator == null ? input : accumulator;
            }
            return super.agg(normalize(accumulator), normalize(input));
        }

        @Override
        public Object retract(Object accumulator, Object input) {
            if (accumulator == null || input == null) {
                return accumulator;
            }
            return super.retract(normalize(accumulator), normalize(input));
        }

        private Object normalize(Object value) {
            // Columnar nested keys either reject hashCode or use object identity. Paimon's
            // binary keys compare by value, including across different Parquet batches.
            if (value == null) {
                return null;
            }
            InternalMap map = (InternalMap) value;
            // The serializer reuses its buffer. Keep independent keys but never copy values.
            InternalArray keys = serializer.toBinaryArray(map.keyArray()).copy();
            return new InternalMap() {
                @Override
                public int size() {
                    return keys.size();
                }

                @Override
                public InternalArray keyArray() {
                    return keys;
                }

                @Override
                public InternalArray valueArray() {
                    return map.valueArray();
                }
            };
        }
    }
}
