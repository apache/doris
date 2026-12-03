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

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.memory.RootAllocator
import org.apache.arrow.driver.jdbc.shaded.org.apache.arrow.vector.ipc.ArrowStreamReader
import org.apache.doris.regression.util.Http
import org.apache.doris.thrift.BackendService
import org.apache.doris.thrift.TQueryPlanInfo
import org.apache.doris.thrift.TScanCloseParams
import org.apache.doris.thrift.TScanNextBatchParams
import org.apache.doris.thrift.TScanOpenParams
import org.apache.doris.thrift.TStatusCode
import org.apache.thrift.TDeserializer
import org.apache.thrift.TSerializer
import org.apache.thrift.protocol.TBinaryProtocol
import org.apache.thrift.transport.TSocket

suite("test_internal_rpc_request_auth", "p0") {
    sql "DROP TABLE IF EXISTS rpc_auth_validation"
    sql """CREATE TABLE rpc_auth_validation (id INT, value STRING)
           UNIQUE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
           PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true")"""
    sql "INSERT INTO rpc_auth_validation VALUES (1, 'one'), (2, 'two')"
    qt_scan "SELECT id, value FROM rpc_auth_validation ORDER BY id"
    sql "SET enable_short_circuit_query=true"
    qt_point "SELECT value FROM rpc_auth_validation WHERE id=1"
    sql "SET enable_fold_constant_by_be=true"
    qt_constant "SELECT reverse('auth'), abs(-7)"
    qt_two_phase "SELECT number FROM numbers('number'='3') ORDER BY number"
    sql "SET group_commit='sync_mode'"
    sql "INSERT INTO rpc_auth_validation VALUES (3, 'three')"
    sql "SET group_commit='off_mode'"
    qt_group_commit "SELECT id, value FROM rpc_auth_validation ORDER BY id"

    def backend = sql_return_maparray("SHOW BACKENDS").find { it.Alive.toString().equalsIgnoreCase("true") }
    assertNotNull(backend, "The authentication regression needs a live backend")
    def rpc = { String method, Map payload ->
        // BRPC's JSON transport invokes the same service methods as FE's gRPC channel.
        def connection = new URL("http://${backend.Host}:${backend.BrpcPort}/doris.PBackendService/${method}")
                .openConnection(Proxy.NO_PROXY)
        connection.requestMethod = "POST"
        connection.connectTimeout = 5000
        connection.readTimeout = 5000
        connection.doOutput = true
        connection.setRequestProperty("Content-Type", "application/json")
        try {
            connection.outputStream.withCloseable { it.write(JsonOutput.toJson(payload).getBytes("UTF-8")) }
            assertEquals(200, connection.responseCode, method)
            connection.inputStream.withCloseable { return new JsonSlurper().parse(it) }
        } finally {
            connection.disconnect()
        }
    }
    def registration = rpc("hand_shake", [frontend_public_key: "unregistered public key"])
    assertEquals(false, registration.frontend_key_registered,
            "Run this default-on authentication regression against an enforcing BE")
    [exec_plan_fragment: [request: ""], exec_plan_fragment_prepare: [request: ""],
     exec_plan_fragment_start: [query_id: [hi: 1, lo: 2]],
     test_jdbc_connection: [jdbc_table: "AA=="], tablet_fetch_data: [tablet_id: 1],
     fold_constant_expr: [request: ""],
     group_commit_insert: [load_id: [hi: 1, lo: 2], exec_plan_fragment_request: [request: ""]]].each { method, request ->
        def response = rpc(method, request)
        assertEquals(TStatusCode.NOT_AUTHORIZED.getValue(), response.status.status_code as int, method)
    }

    String db = context.dbName
    def exported = Http.POST("http://${context.config.feHttpAddress}/api/${db}/rpc_auth_validation/_query_plan",
            [sql: "SELECT id, value FROM ${db}.rpc_auth_validation WHERE id <= 2"], true,
            context.config.feHttpUser, context.config.feHttpPassword)
    assertEquals(0, exported.code, exported.toString())
    assertEquals(200, exported.data.status, exported.data.toString())
    def tablets = exported.data.partitions.keySet().collect { it as long }
    String route = exported.data.partitions.values().first().routings.first()
    String host = route.substring(0, route.lastIndexOf(':')).replace('[', '').replace(']', '')
    int port = route.substring(route.lastIndexOf(':') + 1) as int
    byte[] capability = Base64.decoder.decode(exported.data.opaqued_query_plan)
    def input = new org.apache.thrift.transport.TMemoryInputTransport(capability)
    def plan = new TQueryPlanInfo()
    plan.read(new TBinaryProtocol(input))
    int prefixSize = input.getBufferPosition()
    byte[] trailer = Arrays.copyOfRange(capability, prefixSize, capability.length)
    assertFalse(plan.isSetAuthorization())
    assertTrue(trailer.length <= 1024)
    assertEquals("DORIS-SCAN-AUTH\u0001", new String(trailer, 0, 16, "US-ASCII"))
    def socket = new TSocket(host, port, 10000)
    socket.open()
    def allocator = new RootAllocator()
    try {
        def client = new BackendService.Client(new TBinaryProtocol(socket))
        def open = { byte[] candidate ->
            def params = new TScanOpenParams().setCluster("default_cluster").setDatabase(db)
                    .setTable("rpc_auth_validation").setTabletIds(tablets)
                    .setOpaquedQueryPlan(Base64.encoder.encodeToString(candidate))
                    .setUser(context.config.feHttpUser).setPasswd(context.config.feHttpPassword ?: "")
            client.openScanner(params)
        }
        assertEquals(TStatusCode.NOT_AUTHORIZED, open(Arrays.copyOf(capability, prefixSize)).status.statusCode)
        def modified = plan.deepCopy()
        modified.query_id.hi = modified.query_id.hi ^ 1L
        byte[] changedPrefix = new TSerializer().serialize(modified)
        def modifiedBytes = new ByteArrayOutputStream()
        modifiedBytes.write(changedPrefix)
        modifiedBytes.write(trailer)
        assertEquals(TStatusCode.NOT_AUTHORIZED, open(modifiedBytes.toByteArray()).status.statusCode)
        byte[] unknownVersion = capability.clone()
        unknownVersion[prefixSize + 15] = 2
        assertTrue(open(unknownVersion).status.statusCode != TStatusCode.OK)
        def opened = open(capability)
        assertEquals(TStatusCode.OK, opened.status.statusCode, opened.toString())
        assertEquals(2, opened.selectedColumns.size())
        long rows = 0
        try {
            while (true) {
                def batch = client.getNext(new TScanNextBatchParams().setContextId(opened.contextId).setOffset(rows))
                assertEquals(TStatusCode.OK, batch.status.statusCode, batch.toString())
                if (batch.eos) { break }
                def reader = new ArrowStreamReader(new ByteArrayInputStream(batch.rows), allocator)
                try {
                    while (reader.loadNextBatch()) { rows += reader.vectorSchemaRoot.rowCount }
                } finally { reader.close() }
            }
        } finally { client.closeScanner(new TScanCloseParams().setContextId(opened.contextId)) }
        assertEquals(2L, rows)
    } finally {
        allocator.close()
        socket.close()
    }
}
