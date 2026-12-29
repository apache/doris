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

package com.github.shyiko.mysql.binlog.event.deserialization;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventMetadata;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;

class PolarDbTableMapEventDataDeserializerTest {

    @ParameterizedTest
    @ValueSource(ints = {7, 8, 9, 53})
    void decodesPolarDbVectorDimensionsRegardlessOfTableWidth(int columns) throws IOException {
        TableMapEventData tableMap = new TableMapEventDataDeserializer(true).deserialize(
                tableMapBody(columns, new byte[] {12, 1, 4}));

        assertEquals(columns, tableMap.getColumnTypes().length);
        assertEquals(Collections.singletonList(4),
                tableMap.getEventMetadata().getVectorDimensionality());
        assertNull(tableMap.getEventMetadata().getVisibility());
    }

    @Test
    void consumesAllPackedDimensionsBeforeNextMetadataField() throws IOException {
        TableMapEventMetadata metadata = new TableMapEventMetadataDeserializer(true).deserialize(
                new ByteArrayInputStream(new byte[] {12, 4, 4, (byte) 0xfc, 0, 1, 4, 2, 1, 'v'}),
                53, 0);

        assertEquals(Arrays.asList(4, 256), metadata.getVectorDimensionality());
        assertEquals(Collections.singletonList("v"), metadata.getColumnNames());
        assertNull(metadata.getVisibility());
    }

    @Test
    void decodesEnumAndSetColumnCharsetsWithoutVisibility() throws IOException {
        byte[] data = {11, 2, 8, 33};
        TableMapEventMetadata metadata = new TableMapEventMetadataDeserializer().deserialize(
                new ByteArrayInputStream(data), 2, 0);

        assertEquals(Arrays.asList(8, 33), metadata.getEnumAndSetColumnCharsets());
        assertNull(metadata.getVisibility());
    }

    @Test
    void readsVisibilityAfterEnumAndSetColumnCharsets() throws IOException {
        // Collation IDs 8 and 255, followed by a bitmap with only the first column visible.
        byte[] data = {11, 4, 8, (byte) 0xfc, (byte) 0xff, 0, 12, 1, (byte) 0x80};
        TableMapEventMetadata metadata = new TableMapEventMetadataDeserializer().deserialize(
                new ByteArrayInputStream(data), 2, 0);

        assertEquals(Arrays.asList(8, 255), metadata.getEnumAndSetColumnCharsets());
        assertEquals(1, metadata.getVisibility().cardinality());
        assertEquals(0, metadata.getVisibility().nextSetBit(0));
    }

    @Test
    void preservesDefaultMySqlVisibilityAndVectorDimensions() throws IOException {
        byte[] metadataBytes = {12, 7, (byte) 0xff, (byte) 0xff, (byte) 0xff,
            (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xf8, 13, 1, 4};
        TableMapEventData tableMap = new TableMapEventDataDeserializer().deserialize(
                tableMapBody(53, metadataBytes));
        TableMapEventMetadata metadata = tableMap.getEventMetadata();

        assertEquals(53, metadata.getVisibility().cardinality());
        assertEquals(53, metadata.getVisibility().nextClearBit(0));
        assertEquals(Collections.singletonList(4), metadata.getVectorDimensionality());
    }

    @Test
    void rejectsTruncatedPackedDimension() {
        assertThrows(IOException.class,
                () -> new TableMapEventMetadataDeserializer(true).deserialize(
                        new ByteArrayInputStream(new byte[] {12, 2, (byte) 0xfc, 0}), 53, 0));
    }

    @Test
    void doesNotGuessPolarDbFormatOnMySqlVisibilityFailure() {
        assertThrows(IOException.class,
                () -> new TableMapEventDataDeserializer().deserialize(
                        tableMapBody(53, new byte[] {12, 1, 4})));
    }

    private static ByteArrayInputStream tableMapBody(int columns, byte[] metadata)
            throws IOException {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        output.write(new byte[] {1, 0, 0, 0, 0, 0, 0, 0});
        output.write(new byte[] {1, 'd', 0, 1, 't', 0});
        output.write(columns);
        byte[] types = new byte[columns];
        Arrays.fill(types, (byte) 3);
        types[columns - 1] = (byte) 242;
        output.write(types);
        output.write(new byte[] {1, 2});
        output.write(new byte[(columns + 7) / 8]);
        output.write(metadata);
        return new ByteArrayInputStream(output.toByteArray());
    }
}
