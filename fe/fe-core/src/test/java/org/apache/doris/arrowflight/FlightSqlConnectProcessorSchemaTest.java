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

package org.apache.doris.arrowflight;

import org.apache.doris.analysis.Expr;
import org.apache.doris.arrowflight.results.FlightSqlEndpointsLocation;
import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.MapType;
import org.apache.doris.catalog.StructField;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.Type;
import org.apache.doris.proto.InternalService.PFetchArrowFlightSchemaRequest;
import org.apache.doris.proto.InternalService.PFetchArrowFlightSchemaResult;
import org.apache.doris.proto.Types.PStatus;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TUniqueId;

import com.google.protobuf.ByteString;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiFunction;

class FlightSqlConnectProcessorSchemaTest {
    private static final String DATE_KEY = "doris.date.encoding";
    private static final String DATE_ENCODING = "proleptic-gregorian-v1";

    private static Field field(String name, ArrowType type, boolean nullable, String marker, Field... children) {
        Map<String, String> metadata = marker == null ? Collections.emptyMap()
                : Collections.singletonMap("doris_type", marker);
        return new Field(name, new FieldType(nullable, type, null, metadata), Arrays.asList(children));
    }

    private static Schema schema(Field... fields) {
        return new Schema(Arrays.asList(fields), Collections.singletonMap("schema_key", "schema_value"));
    }

    private static Schema nestedSchema(boolean annotated) {
        return schema(
                field("a", new ArrowType.List(), true, null,
                        field("item", new ArrowType.Utf8(), true, annotated ? "LARGEINT" : null)),
                field("m", new ArrowType.Map(false), true, null,
                        field("entries", new ArrowType.Struct(), false, null,
                                field("key", new ArrowType.Utf8(), false, annotated ? "LARGEINT" : null),
                                field("value", new ArrowType.Struct(), true, null,
                                        field("ip4", new ArrowType.Int(32, true), true, annotated ? "IPV4" : null),
                                        field("ip6", new ArrowType.Utf8(), true, annotated ? "IPV6" : null),
                                        field("json", new ArrowType.Utf8(), true, annotated ? "JSON" : null),
                                        field("uuid", org.apache.arrow.vector.extension.UuidType.INSTANCE,
                                                true, annotated ? "UUID" : null),
                                        field("text", new ArrowType.Utf8(), true, null)))),
                field("json", new ArrowType.Utf8(), true, annotated ? "JSON" : null));
    }

    private static List<Type> resultTypes() {
        return Arrays.asList(new ArrayType(Type.LARGEINT),
                new MapType(Type.LARGEINT, new StructType(
                        new StructField("ip4", Type.IPV4), new StructField("ip6", Type.IPV6),
                        new StructField("json", Type.JSONB), new StructField("uuid", Type.UUID),
                        new StructField("text", Type.STRING))), Type.JSONB);
    }

    private static Schema fetch(List<Type> types, Schema... schemas) throws Exception {
        return fetch(types, schemas.length, (index, request) -> schemas[index]);
    }

    private static Schema fetch(List<Type> types, int count,
            BiFunction<Integer, PFetchArrowFlightSchemaRequest, Schema> provider) throws Exception {
        List<FlightSqlEndpointsLocation> endpoints = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            ArrayList<Expr> exprs = new ArrayList<>();
            for (Type type : types) {
                Expr expr = Mockito.mock(Expr.class);
                Mockito.when(expr.getType()).thenReturn(type);
                exprs.add(expr);
            }
            endpoints.add(new FlightSqlEndpointsLocation(new TUniqueId(1, i),
                    new TNetworkAddress("localhost", 10000 + i),
                    new TNetworkAddress("localhost", 11000 + i), exprs));
        }
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Mockito.when(context.getFlightSqlEndpointsLocations()).thenReturn(endpoints);
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.fetchArrowFlightSchema(Mockito.any(), Mockito.any()))
                .thenAnswer(invocation -> {
                    PFetchArrowFlightSchemaRequest request = invocation.getArgument(1);
                    Schema selected = provider.apply((int) request.getFinstId().getLo(), request);
                    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                    MessageSerializer.serialize(new WriteChannel(Channels.newChannel(bytes)), selected);
                    return CompletableFuture.completedFuture(PFetchArrowFlightSchemaResult.newBuilder()
                            .setStatus(PStatus.newBuilder().setStatusCode(0))
                            .setSchema(ByteString.copyFrom(bytes.toByteArray())).build());
                });
        try (MockedStatic<BackendServiceProxy> singleton = Mockito.mockStatic(BackendServiceProxy.class);
                FlightSqlConnectProcessor processor = new FlightSqlConnectProcessor(context)) {
            singleton.when(BackendServiceProxy::getInstance).thenReturn(proxy);
            processor.fetchArrowFlightSchema(1000);
            return processor.getArrowSchema();
        }
    }

    private static Schema dateSchema(boolean nested, String encoding) {
        Field date = field(nested ? "d" : "value", new ArrowType.Date(
                org.apache.arrow.vector.types.DateUnit.DAY), true, null);
        Schema plain = nested ? schema(field("value", new ArrowType.Struct(), true, null, date)) : schema(date);
        if (encoding == null) {
            return plain;
        }
        Map<String, String> metadata = new LinkedHashMap<>(plain.getCustomMetadata());
        metadata.put(DATE_KEY, encoding);
        return new Schema(plain.getFields(), metadata);
    }

    private static final class DateBackend {
        private final Schema plain;
        private final boolean supportsNegotiation;
        private final List<Boolean> policies = new ArrayList<>();
        private Schema selected;
        private boolean downgraded;

        private DateBackend(Schema plain, boolean supportsNegotiation) {
            this.plain = plain;
            this.supportsNegotiation = supportsNegotiation;
            this.selected = plain;
        }

        private Schema fetch(PFetchArrowFlightSchemaRequest request) {
            policies.add(request.hasIncludeDorisDateEncoding() ? request.getIncludeDorisDateEncoding() : null);
            if (supportsNegotiation && request.hasIncludeDorisDateEncoding()) {
                downgraded |= !request.getIncludeDorisDateEncoding();
                Map<String, String> metadata = new LinkedHashMap<>(plain.getCustomMetadata());
                if (request.getIncludeDorisDateEncoding() && !downgraded) {
                    metadata.put(DATE_KEY, DATE_ENCODING);
                }
                selected = new Schema(plain.getFields(), metadata);
            }
            return selected;
        }
    }

    private static Schema fetchDates(boolean nested, DateBackend... backends) throws Exception {
        Type type = nested ? new StructType(new StructField("d", Type.DATEV2)) : Type.DATEV2;
        return fetch(Collections.singletonList(type), backends.length,
                (index, request) -> backends[index].fetch(request));
    }

    @Test
    void mixedDateEndpointsNegotiateTheActualCommonStreamSchema() throws Exception {
        for (boolean nested : new boolean[] {false, true}) {
            for (boolean oldFirst : new boolean[] {false, true}) {
                Schema plain = dateSchema(nested, null);
                DateBackend oldBackend = new DateBackend(plain, false);
                DateBackend newBackend = new DateBackend(plain, true);
                DateBackend[] backends = oldFirst ? new DateBackend[] {oldBackend, newBackend}
                        : new DateBackend[] {newBackend, oldBackend};
                Assertions.assertEquals(plain, fetchDates(nested, backends));
                for (DateBackend backend : backends) {
                    Assertions.assertEquals(Arrays.asList(true, false), backend.policies);
                    // Tickets must describe each backend's subsequent stream, not a synthetic FE-only schema.
                    Assertions.assertEquals(plain, backend.selected);
                }
            }
        }
    }

    @Test
    void homogeneousDateEndpointsRetainTheirNegotiatedContract() throws Exception {
        for (boolean upgraded : new boolean[] {false, true}) {
            for (int count : new int[] {1, 2}) {
                DateBackend[] backends = new DateBackend[count];
                Arrays.setAll(backends, i -> new DateBackend(dateSchema(false, null), upgraded));
                Assertions.assertEquals(dateSchema(false, upgraded ? DATE_ENCODING : null),
                        fetchDates(false, backends));
                for (DateBackend backend : backends) {
                    Assertions.assertEquals(Collections.singletonList(true), backend.policies);
                }
            }
        }
    }

    @Test
    void dateFreeEndpointsDoNotNeedFallback() throws Exception {
        List<Integer> requests = new ArrayList<>();
        Schema expected = nestedSchema(true);
        Assertions.assertEquals(expected, fetch(resultTypes(), 2, (index, request) -> {
            requests.add(index);
            return nestedSchema(index == 1);
        }));
        Assertions.assertEquals(Arrays.asList(0, 1), requests);
    }

    @Test
    void dateFallbackStillRejectsUnrelatedMetadataAndFutureEncoding() {
        Schema plain = dateSchema(false, null);
        Map<String, String> metadata = new LinkedHashMap<>(plain.getCustomMetadata());
        metadata.put("other", "incompatible");
        DateBackend oldBackend = new DateBackend(plain, false);
        DateBackend newBackend = new DateBackend(new Schema(plain.getFields(), metadata), true);
        Assertions.assertThrows(RuntimeException.class, () -> fetchDates(false, oldBackend, newBackend));
        Assertions.assertEquals(Arrays.asList(true, false), newBackend.policies);

        DateBackend future = new DateBackend(dateSchema(false, "future-encoding"), false);
        DateBackend current = new DateBackend(plain, true);
        Assertions.assertThrows(RuntimeException.class,
                () -> fetchDates(false, future, current, new DateBackend(plain, false)));
        Assertions.assertEquals(Collections.singletonList(true), current.policies);
        Assertions.assertEquals(Collections.singletonList(true), future.policies);
    }

    @Test
    void mixedVersionsAdvertiseCompleteMetadataInEitherOrder() throws Exception {
        Schema oldSchema = nestedSchema(false);
        Schema newSchema = nestedSchema(true);
        Assertions.assertEquals(newSchema, fetch(resultTypes(), oldSchema, newSchema));
        Assertions.assertEquals(newSchema, fetch(resultTypes(), newSchema, oldSchema));
    }

    @Test
    void oldOnlyAndNewOnlyAdvertiseTheSameSchema() throws Exception {
        Assertions.assertEquals(nestedSchema(true), fetch(resultTypes(), nestedSchema(false)));
        Assertions.assertEquals(nestedSchema(true), fetch(resultTypes(), nestedSchema(true), nestedSchema(true)));
    }

    private static void assertSchemaMismatch(Schema first, Schema second) {
        RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                () -> fetch(Collections.singletonList(Type.JSONB), first, second));
        Assertions.assertTrue(failure.getCause().getMessage()
                .startsWith("The schema returned by results BE is different"));
    }

    @Test
    void stillRejectsPhysicalDifferences() {
        Schema expected = schema(field("value", new ArrowType.Utf8(), true, "JSON"));
        for (Field incompatible : Arrays.asList(
                field("value", new ArrowType.Int(32, true), true, "JSON"),
                field("renamed", new ArrowType.Utf8(), true, "JSON"),
                field("value", new ArrowType.Utf8(), false, "JSON"))) {
            assertSchemaMismatch(expected, schema(incompatible));
        }
    }

    @Test
    void stillRejectsConflictingOrUnrelatedMetadata() {
        Schema expected = schema(field("value", new ArrowType.Utf8(), true, "JSON"));
        Schema wrongMarker = schema(field("value", new ArrowType.Utf8(), true, "VARIANT"));
        Field extraMetadata = new Field("value", new FieldType(true, new ArrowType.Utf8(), null,
                Collections.singletonMap("other_key", "other_value")), Collections.emptyList());
        assertSchemaMismatch(expected, wrongMarker);
        assertSchemaMismatch(expected, schema(extraMetadata));
        assertSchemaMismatch(expected, new Schema(expected.getFields()));
    }
}
