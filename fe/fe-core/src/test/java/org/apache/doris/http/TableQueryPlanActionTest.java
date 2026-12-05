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

package org.apache.doris.http;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.httpv2.rest.TableQueryPlanAction;
import org.apache.doris.rpc.BackendServiceProxy;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TQueryPlanInfo;
import org.apache.doris.thrift.TScanRangeLocation;
import org.apache.doris.thrift.TScanRangeLocations;

import com.google.common.util.concurrent.Futures;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import org.apache.thrift.TDeserializer;
import org.json.simple.JSONArray;
import org.json.simple.JSONObject;
import org.json.simple.JSONValue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;

public class TableQueryPlanActionTest extends DorisHttpTestCase {

    private static String PATH_URI = "/_query_plan";

    private BackendServiceProxy[] proxies;
    private BackendServiceProxy[] savedProxies;

    @BeforeEach
    void acknowledgeTestWorkers() throws Exception {
        // This HTTP fixture has synthetic workers. Admission behavior is exercised by
        // the client tests; keep this suite focused on SELECT authorization and opaque bytes.
        Class<?> holder = Class.forName("org.apache.doris.rpc.BackendServiceProxy$Holder");
        java.lang.reflect.Field field = holder.getDeclaredField("proxies");
        field.setAccessible(true);
        proxies = (BackendServiceProxy[]) field.get(null);
        savedProxies = proxies.clone();
        BackendServiceProxy proxy = Mockito.mock(BackendServiceProxy.class);
        Mockito.when(proxy.awaitExecutionAuthority(Mockito.any(TNetworkAddress.class), Mockito.anyLong()))
                .thenReturn(Futures.immediateVoidFuture());
        java.util.Arrays.fill(proxies, proxy);
    }

    @AfterEach
    void restoreTestWorkers() {
        System.arraycopy(savedProxies, 0, proxies, 0, proxies.length);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    public void scannerKeepsAdmittedReplicasWhenOneBrpcEndpointFails(boolean synchronous) throws Exception {
        BackendServiceProxy proxy = proxies[0];
        java.util.Set<TNetworkAddress> unavailable = java.util.concurrent.ConcurrentHashMap.newKeySet();
        Mockito.when(proxy.awaitExecutionAuthority(Mockito.any(TNetworkAddress.class), Mockito.anyLong())).thenAnswer(invocation -> {
            TNetworkAddress address = invocation.getArgument(0);
            if (unavailable.isEmpty() || unavailable.contains(address)) {
                unavailable.add(address);
                if (synchronous) {
                    throw new IllegalStateException("Backend dropped during admission");
                }
                return Futures.immediateFailedFuture(new IOException("BRPC unavailable"));
            }
            return Futures.immediateVoidFuture();
        });
        JSONObject data = exportPlan();
        Assertions.assertEquals(200L, data.get("status"));
        JSONObject partitions = (JSONObject) data.get("partitions");
        Assertions.assertFalse(partitions.isEmpty());
        for (Object value : partitions.values()) {
            Assertions.assertEquals(2, ((JSONArray) ((JSONObject) value).get("routings")).size());
        }
        Assertions.assertNotNull(data.get("opaqued_query_plan"));
        Mockito.verify(proxy, Mockito.times(1)).awaitExecutionAuthority(
                Mockito.eq(unavailable.iterator().next()), Mockito.anyLong());
    }

    @Test
    public void scannerAdmissionAttemptsFailedEndpointOnce() throws Exception {
        var backend = Env.getCurrentSystemInfo().getAllClusterBackendsNoException().values().iterator().next();
        TNetworkAddress endpoint = new TNetworkAddress(backend.getHost(), backend.getBrpcPort());
        Mockito.when(proxies[0].awaitExecutionAuthority(endpoint, backend.getId()))
                .thenThrow(new IllegalStateException("Backend dropped during admission"));
        TScanRangeLocation location = new TScanRangeLocation().setBackendId(backend.getId())
                .setServer(new TNetworkAddress(backend.getHost(), backend.getBePort()));
        TScanRangeLocations range = new TScanRangeLocations().setLocations(List.of(location));
        // Repeated tablet ranges must not retry a synchronously failed replica.
        Deencapsulation.invoke(new TableQueryPlanAction(), "admitScannerReplicas",
                List.of(range, range, range), new HashMap<>());
        Mockito.verify(proxies[0], Mockito.times(1)).awaitExecutionAuthority(endpoint, backend.getId());
    }

    @Test
    public void scannerRejectsExportWhenATabletHasNoAdmittedReplica() throws Exception {
        Mockito.when(proxies[0].awaitExecutionAuthority(Mockito.any(TNetworkAddress.class), Mockito.anyLong()))
                .thenReturn(Futures.immediateFailedFuture(new IOException("BRPC unavailable")));
        JSONObject data = exportPlan();
        Assertions.assertEquals("1", data.get("status"));
        Assertions.assertFalse(data.containsKey("partitions"));
        Assertions.assertFalse(data.containsKey("opaqued_query_plan"));
        Assertions.assertTrue(data.get("exception").toString().contains("admitted replica"));
    }

    private JSONObject exportPlan() throws IOException {
        RequestBody body = RequestBody.create(
                "{ \"sql\" : \"select k1,k2 from " + DB_NAME + "." + TABLE_NAME + "\" }", JSON);
        Request request = new Request.Builder().post(body).addHeader("Authorization", rootAuth)
                .url(URI + PATH_URI).build();
        try (Response response = networkClient.newCall(request).execute()) {
            return (JSONObject) ((JSONObject) JSONValue.parse(response.body().string())).get("data");
        }
    }

    @Test
    public void testQueryPlanAction() throws Exception {
        RequestBody body = RequestBody.create(
                "{ \"sql\" :  \" select k1,k2 from " + DB_NAME + "." + TABLE_NAME + " \" }", JSON);
        Request request = new Request.Builder()
                .post(body)
                .addHeader("Authorization", rootAuth)
                .url(URI + PATH_URI)
                .build();
        Response response = networkClient.newCall(request).execute();
        Assertions.assertNotNull(response.body());
        String respStr = response.body().string();
        JSONObject jsonObject = (JSONObject) JSONValue.parse(respStr);
        Assertions.assertEquals(200, (long) ((JSONObject) jsonObject.get("data")).get("status"));

        JSONObject partitionsObject = (JSONObject) ((JSONObject) jsonObject.get("data")).get("partitions");
        Assertions.assertNotNull(partitionsObject);
        for (Object tabletKey : partitionsObject.keySet()) {
            JSONObject tabletObject = (JSONObject) partitionsObject.get(tabletKey);
            Assertions.assertNotNull(tabletObject.get("routings"));
            Assertions.assertEquals(3, ((JSONArray) tabletObject.get("routings")).size());
            Assertions.assertEquals(testStartVersion, (long) tabletObject.get("version"));
        }
        String queryPlan = (String) ((JSONObject) jsonObject.get("data")).get("opaqued_query_plan");
        Assertions.assertNotNull(queryPlan);
        byte[] binaryPlanInfo = Base64.getDecoder().decode(queryPlan);
        TDeserializer deserializer = new TDeserializer();
        TQueryPlanInfo tQueryPlanInfo = new TQueryPlanInfo();
        deserializer.deserialize(tQueryPlanInfo, binaryPlanInfo);
        expectThrowsNoException(() -> deserializer.deserialize(tQueryPlanInfo, binaryPlanInfo));
        assertAuthorizedPlan(binaryPlanInfo, tQueryPlanInfo);
    }

    @Test
    public void testQueryPlanActionEmptyRelation() throws Exception {
        RequestBody body = RequestBody.create(
                "{ \"sql\" :  \" select k1,k2 from " + DB_NAME + "." + TABLE_NAME + " where false \" }", JSON);
        Request request = new Request.Builder()
                .post(body)
                .addHeader("Authorization", rootAuth)
                .url(URI + PATH_URI)
                .build();
        Response response = networkClient.newCall(request).execute();
        Assertions.assertNotNull(response.body());
        String respStr = response.body().string();
        JSONObject jsonObject = (JSONObject) JSONValue.parse(respStr);
        Assertions.assertEquals(200, (long) ((JSONObject) jsonObject.get("data")).get("status"));

        JSONObject partitionsObject = (JSONObject) ((JSONObject) jsonObject.get("data")).get("partitions");
        Assertions.assertNotNull(partitionsObject);
        for (Object tabletKey : partitionsObject.keySet()) {
            JSONObject tabletObject = (JSONObject) partitionsObject.get(tabletKey);
            Assertions.assertNotNull(tabletObject.get("routings"));
            Assertions.assertEquals(3, ((JSONArray) tabletObject.get("routings")).size());
            Assertions.assertEquals(testStartVersion, (long) tabletObject.get("version"));
        }
        String queryPlan = (String) ((JSONObject) jsonObject.get("data")).get("opaqued_query_plan");
        Assertions.assertNotNull(queryPlan);
        byte[] binaryPlanInfo = Base64.getDecoder().decode(queryPlan);
        TDeserializer deserializer = new TDeserializer();
        TQueryPlanInfo tQueryPlanInfo = new TQueryPlanInfo();
        deserializer.deserialize(tQueryPlanInfo, binaryPlanInfo);
        expectThrowsNoException(() -> deserializer.deserialize(tQueryPlanInfo, binaryPlanInfo));
        assertAuthorizedPlan(binaryPlanInfo, tQueryPlanInfo);
    }

    private static void assertAuthorizedPlan(byte[] bytes, TQueryPlanInfo plan) throws Exception {
        Assertions.assertFalse(plan.isSetAuthorization());
        org.apache.thrift.transport.TMemoryInputTransport input =
                new org.apache.thrift.transport.TMemoryInputTransport(bytes);
        TQueryPlanInfo legacy = new TQueryPlanInfo();
        legacy.read(new org.apache.thrift.protocol.TBinaryProtocol(input));
        byte[] prefix = java.util.Arrays.copyOf(bytes, input.getBufferPosition());
        Assertions.assertEquals(plan, legacy);
        java.nio.ByteBuffer trailer = java.nio.ByteBuffer.wrap(bytes, prefix.length, bytes.length - prefix.length);
        byte[] domain = "DORIS-SCAN-AUTH\u0001".getBytes(StandardCharsets.US_ASCII);
        byte[] actualDomain = new byte[domain.length];
        trailer.get(actualDomain);
        Assertions.assertArrayEquals(domain, actualDomain);
        String[] fields = new String[3];
        for (int i = 0; i < fields.length; i++) {
            byte[] field = new byte[Short.toUnsignedInt(trailer.getShort())];
            trailer.get(field);
            fields[i] = new String(field, StandardCharsets.US_ASCII);
        }
        Assertions.assertFalse(trailer.hasRemaining());
        MessageDigest hash = MessageDigest.getInstance("SHA-256");
        hash.update(domain);
        hash.update(bytes, 0, prefix.length);
        String signed = "doris-rpc-v1\nopen_scanner\n0\n" + Env.getCurrentEnv().getClusterId() + "\n" + fields[1] + "\n"
                + Base64.getEncoder().encodeToString(hash.digest());
        Signature verifier = Signature.getInstance("Ed25519");
        verifier.initVerify(KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(
                Base64.getDecoder().decode(fields[0]))));
        verifier.update(signed.getBytes(StandardCharsets.UTF_8));
        Assertions.assertTrue(verifier.verify(Base64.getDecoder().decode(fields[2])));
    }

    @Test
    public void testNoSqlFailure() throws IOException {
        RequestBody body = RequestBody.create(JSON, "{}");
        Request request = new Request.Builder()
                .post(body)
                .addHeader("Authorization", rootAuth)
                .url(URI + PATH_URI)
                .build();
        Response response = networkClient.newCall(request).execute();
        Assertions.assertNotNull(response.body());
        String respStr = response.body().string();
        JSONObject jsonObject = (JSONObject) JSONValue.parse(respStr);
        Assertions.assertEquals(403, (long) jsonObject.get("code"));
        String exception = (String) jsonObject.get("data");
        Assertions.assertNotNull(exception);
        Assertions.assertEquals("POST body must contains [sql] root object", exception);
    }

    @Test
    public void testEmptySqlFailure() throws IOException {
        RequestBody body = RequestBody.create(JSON, "{ \"sql\" :  \"\" }");
        Request request = new Request.Builder()
                .post(body)
                .addHeader("Authorization", rootAuth)
                .url(URI + PATH_URI)
                .build();
        Response response = networkClient.newCall(request).execute();
        Assertions.assertNotNull(response.body());
        String respStr = response.body().string();
        Assertions.assertNotNull(respStr);
        JSONObject jsonObject = (JSONObject) JSONValue.parse(respStr);
        Assertions.assertEquals(403, (long) jsonObject.get("code"));
        String exception = (String) jsonObject.get("data");
        Assertions.assertNotNull(exception);
        Assertions.assertEquals("POST body must contains [sql] root object", exception);
    }

    @Test
    public void testInconsistentResource() throws IOException {
        RequestBody body = RequestBody.create(JSON,
                "{ \"sql\" :  \" select k1,k2 from " + DB_NAME + "." + TABLE_NAME + 1 + " \" }");
        Request request = new Request.Builder()
                .post(body)
                .addHeader("Authorization", rootAuth)
                .url(URI + PATH_URI)
                .build();
        Response response = networkClient.newCall(request).execute();
        Assertions.assertNotNull(response.body());
        String respStr = response.body().string();
        Assertions.assertNotNull(respStr);
        JSONObject jsonObject = (JSONObject) JSONValue.parse(respStr);
        Assertions.assertEquals(400, (long) ((JSONObject) jsonObject.get("data")).get("status"));
        String exception = (String) ((JSONObject) jsonObject.get("data")).get("exception");
        Assertions.assertNotNull(exception);
        Assertions.assertTrue(exception.startsWith("requested database and table must consistent with sql"));
    }

    @Test
    public void testMalformedJson() throws IOException {
        RequestBody body = RequestBody.create(JSON,
                "{ \"sql\" :  \" select k1,k2 from " + DB_NAME + "." + TABLE_NAME + " \"");
        Request request = new Request.Builder()
                .post(body)
                .addHeader("Authorization", rootAuth)
                .url(URI + PATH_URI)
                .build();
        Response response = networkClient.newCall(request).execute();
        String respStr = response.body().string();
        Assertions.assertNotNull(respStr);
        JSONObject jsonObject = (JSONObject) JSONValue.parse(respStr);
        Assertions.assertEquals(403, (long) jsonObject.get("code"));
        String exception = (String) jsonObject.get("data");
        Assertions.assertNotNull(exception);
        Assertions.assertTrue(exception.startsWith("malformed json"));
    }



    @Test
    public void testHasAggFailure() throws IOException {
        RequestBody body = RequestBody.create(
                "{ \"sql\" :  \" select k1,k2 from " + DB_NAME + "." + TABLE_NAME + " group by k1, k2 \" }", JSON);
        Request request = new Request.Builder()
                .post(body)
                .addHeader("Authorization", rootAuth)
                .url(URI + PATH_URI)
                .build();
        Response response = networkClient.newCall(request).execute();
        Assertions.assertNotNull(response.body());
        String respStr = response.body().string();
        Assertions.assertNotNull(respStr);
        JSONObject jsonObject = (JSONObject) JSONValue.parse(respStr);
        String exception = jsonObject.get("data").toString();
        Assertions.assertTrue(exception.contains("only support single table filter-prune-scan"));
    }
}
