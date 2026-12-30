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

package org.apache.doris.regression.util

import com.sun.net.httpserver.HttpServer
import groovy.json.JsonOutput
import org.apache.doris.regression.Config
import org.apache.doris.regression.suite.ScriptContext
import org.apache.doris.regression.suite.Suite
import org.apache.doris.regression.suite.SuiteContext
import org.junit.jupiter.api.Test

import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

import static org.junit.jupiter.api.Assertions.*

class HttpAuthenticationTest {
    @Test
    void credentialsAreRequestScopedAndLegacyCallsStillUseEmptyRootPassword() {
        def server = HttpServer.create(new InetSocketAddress('127.0.0.1', 0), 0)
        def serverThreads = Executors.newCachedThreadPool()
        def callers = Executors.newFixedThreadPool(6)
        boolean originalTls = Http.enableTls
        String originalToken = Http.opsHttpToken
        server.executor = serverThreads
        server.createContext('/') { exchange ->
            def response = [authorization: exchange.requestHeaders.getFirst('Authorization'),
                            query: exchange.requestURI.rawQuery,
                            body: exchange.requestBody.getText('UTF-8')]
            byte[] bytes = JsonOutput.toJson(response).getBytes('UTF-8')
            if (exchange.requestURI.path == '/') {
                exchange.responseHeaders.set('Content-Type', 'application/json; charset=UTF-8')
            }
            exchange.sendResponseHeaders(200, bytes.length)
            exchange.responseBody.withCloseable { it.write(bytes) }
        }
        try {
            Http.enableTls = false
            Http.opsHttpToken = ''
            server.start()
            String url = "http://127.0.0.1:${server.address.port}/"
            def passwords = ['', null, 'test-password', '密碼 \\" :#; $()`\\\\\n']
            def futures = (0..<24).collect { index ->
                callers.submit({ ->
                    String user = "user${index}"
                    String password = passwords[index % passwords.size()]
                    def response = index % 2 == 0
                            ? Http.GET(url, true, false, user, password)
                            : Http.POST(url, [index: index], true, user, password)
                    String decoded = new String(Base64.decoder.decode(response.authorization.substring(6)), 'UTF-8')
                    assertEquals(user + ':' + (password ?: ''), decoded)
                    if (index % 2 != 0) assertEquals(JsonOutput.toJson([index: index]), response.body)
                } as Runnable)
            }
            futures.each { it.get(10, TimeUnit.SECONDS) }
            assertEquals('Basic cm9vdDo=', Http.GET(url, true, false).authorization)
            assertEquals('Basic cm9vdDo=', Http.POST(url, null, true).authorization)
            def response = Http.opsGet(url + 'api/show_config?conf_item=threads', true, false)
            assertEquals('conf_item=threads', response.query)
            assertEquals('Basic cm9vdDo=', response.authorization)
            def explicit = Http.opsGet(url + 'api/profile?query_id=a%2Bb', true, false, 'reader', 'pass')
            assertEquals('query_id=a%2Bb', explicit.query)
            assertEquals('Basic cmVhZGVyOnBhc3M=', explicit.authorization)
            def anonymous = Http.opsGet(url + 'api/meta/header/42', true, false, '')
            assertNull(anonymous.authorization)
            assertNull(anonymous.query)
            assertNull(Http.GET(url + 'api/show_config', true, false).query)

            Http.opsHttpToken = 'a+b&c='
            for (String path : ['api/meta/header/42', 'api/compaction/show?tablet_id=42', 'pprof/symbol',
                    'api/show_config?conf_item=threads', 'api/_set_config?k=v',
                    'api/profile/text?query_id=42', 'api/profile/text/?query_id=42',
                    'api/fe_version_info', 'api/show_proc?path=/backends', 'rest/v2/api/cluster_overview',
                    'rest/v2/manager/node/set_config/fe', 'rest/v2/manager/node/set_config/be',
                    'rest/v2/manager/cluster/cluster_info/conn_info',
                    'rest/v2/manager/cluster/compute_group_info/conn_info',
                    'rest/v2/manager/compute_group/cluster_info/conn_info',
                    'rest/v2/manager/compute_group/compute_group_info/conn_info/']) {
                def shared = Http.opsRequest(url + path, 'reader', 'pass')
                assertEquals(url + path, shared.url)
                assertEquals('reader', shared.user)
                assertEquals('pass', shared.password)
            }
            assertTrue(Http.opsRequest('/rest/v2/manager/node/add/be').url.contains('?token='))
            assertTrue(Http.opsRequest('/api/compaction/run?tablet_id=42').url.contains('&token='))
            assertTrue(Http.opsRequest('/api/compaction/run_status').url.contains('?token='))
            assertTrue(Http.opsRequest('/api/update_config?k=v').url.contains('&token='))
            def ops = Http.opsGet(url + 'api/profile?query_id=a%2Bb', true, false, 'reader', 'pass')
            assertEquals('query_id=a%2Bb&token=a%2Bb%26c%3D', ops.query)
            assertNull(ops.authorization)
            assertEquals('/dump?token=a%2Bb%26c%3D', Http.opsRequest('/dump').url)
            assertEquals('/dump?token=explicit', Http.opsRequest('/dump?token=explicit').url)
            assertEquals('/dump?token=******', Http.redactOpsToken(Http.opsRequest('/dump').url))
            assertNull(Http.GET(url + 'api/show_config', true, false).query)
        } finally {
            Http.opsHttpToken = originalToken
            Http.enableTls = originalTls
            server.stop(0)
            callers.shutdownNow()
            serverThreads.shutdownNow()
        }
    }

    @Test
    void debugPointsUseSuiteHttpCredentials() {
        def config = new Config(suitePath: new File('suites').absolutePath, dataPath: 'data',
                realDataPath: 'real-data', defaultDb: 'regression_test',
                feHttpUser: 'debug_user', feHttpPassword: 'nonempty')
        def file = new File(config.suitePath, 'debug/auth.groovy')
        def script = new ScriptContext(file, null, null, config, [], { true })
        def context = new SuiteContext(file, 'auth', 'nonConcurrent', script, null, null, null, config)
        def points = new Suite('auth', 'nonConcurrent', context, null).debugPoint

        def server = HttpServer.create(new InetSocketAddress('127.0.0.1', 0), 0)
        int port = server.address.port
        points.metaClass.getFEHostAndHTTPPort = { ["127.0.0.1:${port}"] }
        points.metaClass.getBEHostAndHTTPPort = { [[1: '127.0.0.1'], [1: port]] }
        def requests = Collections.synchronizedList([])
        server.createContext('/api/debug_point/') { exchange ->
            def authorized = exchange.requestHeaders.getFirst('Authorization') ==
                    Http.basicAuthorization('debug_user', 'nonempty')
            requests.add(exchange.requestURI.path)
            byte[] body = (authorized ? '{"code":0,"status":"OK"}' : '{"code":401,"status":"DENIED"}').bytes
            exchange.responseHeaders.set('Content-Type', 'application/json')
            exchange.sendResponseHeaders(200, body.length)
            exchange.responseBody.withCloseable { it.write(body) }
        }
        try {
            server.start()
            points.clearDebugPointsForAllFEs()
            points.enableDebugPointForAllFEs('test')
            points.disableDebugPointForAllFEs('test')
            points.clearDebugPointsForAllBEs()
            points.enableDebugPointForAllBEs('test')
            points.disableDebugPointForAllBEs('test')
            assertEquals(['/api/debug_point/clear', '/api/debug_point/add/test', '/api/debug_point/remove/test'] * 2,
                    requests)
        } finally {
            server.stop(0)
        }
    }
}
