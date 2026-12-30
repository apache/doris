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

import java.io.File;
import java.io.FileOutputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;

// Generate with Apache Avro, then independently read back every fixture before checking it in.
public class CreateAvroLoadFixtures {
    public static void main(String[] args) throws Exception {
        Schema schema = new Schema.Parser().parse("""
                {"type":"record","name":"load_row","fields":[
                  {"name":"id","type":"long"},
                  {"name":"items","type":{"type":"array","items":"string"}},
                  {"name":"array_bytes","type":{"type":"array","items":"bytes"}},
                  {"name":"fixed_tokens","type":{"type":"array","items":{"type":"fixed","name":"token","size":2}}},
                  {"name":"nested_record","type":{"type":"record","name":"payload","fields":[
                    {"name":"raw","type":"bytes"},{"name":"label","type":"string"}]}},
                  {"name":"map_tokens","type":{"type":"map","values":"bytes"}}
                ]}
                """);
        File output = new File(args[0], "nested_views.avro");
        Files.createDirectories(output.toPath().getParent());
        try (DataFileWriter<GenericData.Record> writer = new DataFileWriter<>(new GenericDatumWriter<>(schema));
                FileOutputStream stream = new FileOutputStream(output)) {
            writer.create(schema, stream, "avro-load-views!".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            for (long id : new long[] {1, 2}) {
                GenericData.Record row = new GenericData.Record(schema);
                row.put("id", id);
                row.put("items", Arrays.asList("O'Reilly", "a\u0000\n\"b"));
                row.put("array_bytes", Arrays.asList(ByteBuffer.wrap(new byte[] {(byte) 0xab, 0}), ByteBuffer.wrap(new byte[0])));
                row.put("fixed_tokens", Collections.singletonList(new GenericData.Fixed(schema.getField("fixed_tokens").schema().getElementType(), new byte[] {0, (byte) 0xff})));
                GenericData.Record nested = new GenericData.Record(schema.getField("nested_record").schema());
                nested.put("raw", ByteBuffer.wrap(new byte[] {(byte) 0xfe, 0}));
                nested.put("label", "O'Reilly");
                row.put("nested_record", nested);
                row.put("map_tokens", Collections.singletonMap("key", ByteBuffer.wrap(new byte[] {0, (byte) 0x80})));
                writer.append(row);
                writer.sync();
            }
        }
        try (DataFileReader<GenericData.Record> reader = new DataFileReader<>(output, new GenericDatumReader<>(schema))) {
            int rows = 0;
            while (reader.hasNext()) {
                GenericData.Record row = reader.next();
                if (((Long) row.get("id")) != ++rows) { throw new IllegalStateException("Fixture id mismatch"); }
                List<?> items = (List<?>) row.get("items");
                if (items.size() != 2 || !items.get(0).toString().equals("O'Reilly")
                        || !items.get(1).toString().equals("a\u0000\n\"b")) {
                    throw new IllegalStateException("Fixture string mismatch");
                }
                List<?> bytes = (List<?>) row.get("array_bytes");
                if (bytes.size() != 2 || !Arrays.equals(raw(bytes.get(0)), new byte[] {(byte) 0xab, 0})
                        || raw(bytes.get(1)).length != 0) { throw new IllegalStateException("Fixture bytes mismatch"); }
                List<?> fixed = (List<?>) row.get("fixed_tokens");
                if (fixed.size() != 1 || !Arrays.equals(((GenericData.Fixed) fixed.get(0)).bytes(), new byte[] {0, (byte) 0xff})) {
                    throw new IllegalStateException("Fixture fixed mismatch");
                }
                GenericData.Record nested = (GenericData.Record) row.get("nested_record");
                if (!Arrays.equals(raw(nested.get("raw")), new byte[] {(byte) 0xfe, 0})
                        || !nested.get("label").toString().equals("O'Reilly")) {
                    throw new IllegalStateException("Fixture record mismatch");
                }
                Map<?, ?> map = (Map<?, ?>) row.get("map_tokens");
                if (map.size() != 1 || !map.keySet().iterator().next().toString().equals("key")
                        || !Arrays.equals(raw(map.values().iterator().next()), new byte[] {0, (byte) 0x80})) {
                    throw new IllegalStateException("Fixture map mismatch");
                }
                System.out.println(row);
            }
            if (rows != 2) { throw new IllegalStateException("Expected two rows"); }
        }
        createReviewFixture(args[0]);
        createScalarFixture(args[0]);
    }

    private static void createScalarFixture(String directory) throws Exception {
        Schema schema = new Schema.Parser().parse("""
                {"type":"record","name":"scalar_row","fields":[
                  {"name":"id","type":"long"},
                  {"name":"raw_bytes","type":["null","bytes"]},
                  {"name":"raw_flag","type":"boolean"}
                ]}
                """);
        File output = new File(directory, "scalar_views.avro");
        byte[][] values = {{(byte) 0xab, 0}, {}, null};
        try (DataFileWriter<GenericData.Record> writer = new DataFileWriter<>(new GenericDatumWriter<>(schema));
                FileOutputStream stream = new FileOutputStream(output)) {
            writer.create(schema, stream, "avro-load-scalar".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            for (int i = 0; i < values.length; i++) {
                GenericData.Record row = new GenericData.Record(schema);
                row.put("id", i + 1L);
                row.put("raw_bytes", values[i] == null ? null : ByteBuffer.wrap(values[i]));
                row.put("raw_flag", i == 0);
                writer.append(row);
                writer.sync();
            }
        }
        try (DataFileReader<GenericData.Record> reader = new DataFileReader<>(output, new GenericDatumReader<>(schema))) {
            for (int i = 0; i < values.length; i++) {
                GenericData.Record row = reader.next();
                Object bytes = row.get("raw_bytes");
                if (!row.get("id").equals(i + 1L) || !row.get("raw_flag").equals(i == 0)
                        || !Arrays.equals(values[i], bytes == null ? null : raw(bytes))) {
                    throw new IllegalStateException("Scalar fixture mismatch");
                }
            }
            if (reader.hasNext()) { throw new IllegalStateException("Unexpected scalar row"); }
        }
    }

    private static void createReviewFixture(String directory) throws Exception {
        Schema schema = new Schema.Parser().parse("""
                {"type":"record","name":"review_row","fields":[
                  {"name":"id","type":"long"},
                  {"name":"items","type":["null",{"type":"array","items":"string"}]},
                  {"name":"raw_bool","type":{"type":"array","items":"boolean"}},
                  {"name":"raw_float","type":{"type":"array","items":"float"}},
                  {"name":"raw_double","type":{"type":"array","items":"double"}},
                  {"name":"raw_record","type":{"type":"record","name":"review_payload","fields":[
                    {"name":"blob","type":"bytes"},{"name":"n","type":"int"}]}}
                ]}
                """);
        File output = new File(directory, "review_views.avro");
        try (DataFileWriter<GenericData.Record> writer = new DataFileWriter<>(new GenericDatumWriter<>(schema));
                FileOutputStream stream = new FileOutputStream(output)) {
            writer.create(schema, stream, "avro-load-review".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            for (long id : new long[] {1, 2}) {
                GenericData.Record row = new GenericData.Record(schema);
                row.put("id", id);
                row.put("items", id == 1 ? Collections.singletonList("O'Reilly") : null);
                row.put("raw_bool", Arrays.asList(true, false));
                row.put("raw_float", Arrays.asList(1.5f, Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY));
                row.put("raw_double", Arrays.asList(1.5d, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY));
                GenericData.Record record = new GenericData.Record(schema.getField("raw_record").schema());
                record.put("blob", ByteBuffer.wrap(new byte[] {(byte) 0xab, 0}));
                record.put("n", Integer.MAX_VALUE);
                row.put("raw_record", record);
                writer.append(row);
                writer.sync();
            }
        }
        try (DataFileReader<GenericData.Record> reader = new DataFileReader<>(output, new GenericDatumReader<>(schema))) {
            int rows = 0;
            while (reader.hasNext()) {
                GenericData.Record row = reader.next();
                if (((Long) row.get("id")) != ++rows) { throw new IllegalStateException("Review id mismatch"); }
                if (rows == 1 ? !((List<?>) row.get("items")).get(0).toString().equals("O'Reilly")
                        : row.get("items") != null) { throw new IllegalStateException("Review items mismatch"); }
                if (!row.get("raw_bool").equals(Arrays.asList(true, false))) {
                    throw new IllegalStateException("Review boolean mismatch");
                }
                for (String field : Arrays.asList("raw_float", "raw_double")) {
                    List<?> values = (List<?>) row.get(field);
                    if (values.size() != 4 || ((Number) values.get(0)).doubleValue() != 1.5d
                            || !Double.isNaN(((Number) values.get(1)).doubleValue())
                            || ((Number) values.get(2)).doubleValue() != Double.POSITIVE_INFINITY
                            || ((Number) values.get(3)).doubleValue() != Double.NEGATIVE_INFINITY) {
                        throw new IllegalStateException("Review floating mismatch");
                    }
                }
                GenericData.Record record = (GenericData.Record) row.get("raw_record");
                if (!Arrays.equals(raw(record.get("blob")), new byte[] {(byte) 0xab, 0})
                        || ((Integer) record.get("n")) != Integer.MAX_VALUE) {
                    throw new IllegalStateException("Review record mismatch");
                }
                System.out.println(row);
            }
            if (rows != 2) { throw new IllegalStateException("Expected two review rows"); }
        }
    }

    private static byte[] raw(Object value) {
        ByteBuffer bytes = ((ByteBuffer) value).duplicate();
        byte[] result = new byte[bytes.remaining()];
        bytes.get(result);
        return result;
    }
}
