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

import com.sun.net.httpserver.HttpHandler
import com.sun.net.httpserver.HttpServer
import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import java.net.InetAddress
import java.net.InetSocketAddress
import java.util.concurrent.atomic.AtomicInteger

suite("test_ai_rerank", "p0") {
    def original = sql("SELECT @@short_circuit_evaluation, @@default_ai_resource")[0]
    def calls = new AtomicInteger()
    def dashscope = "/api/v1/services/rerank/text-rerank/text-rerank"
    def resources = [
        test_ai_rerank_resource: ["local", "/v1/rerank", "BAAI/bge-reranker-v2-m3"],
        test_ai_rerank_qwen: ["qwen", dashscope, "qwen3.7-text-rerank"],
        test_ai_rerank_vl: ["qwen", dashscope, "qwen3-vl-rerank"],
        test_ai_rerank_voyage: ["voyageai", "/v1/voyage/rerank", "rerank-3"],
        test_ai_rerank_nim: ["local", "/v1/ranking", "nvidia/llama-3.2-nv-rerankqa-1b-v2"]
    ]
    def server = HttpServer.create(new InetSocketAddress("0.0.0.0", 0), 0)
    def serve = { path, respond ->
        server.createContext(path, { exchange ->
            try {
                calls.incrementAndGet()
                def request = new JsonSlurper().parseText(exchange.requestBody.getText("UTF-8"))
                def valid = exchange.requestMethod == "POST" && exchange.requestURI.path == path &&
                        exchange.requestHeaders.getFirst("Authorization") == "Bearer test-key"
                def payload = valid ? respond(request) : null
                byte[] response = JsonOutput.toJson(payload ?: [error: "Unexpected request", request: request])
                        .getBytes("UTF-8")
                exchange.responseHeaders.add("Content-Type", "application/json")
                exchange.sendResponseHeaders(payload ? 200 : 400, response.length)
                exchange.responseBody.write(response)
            } finally {
                exchange.close()
            }
        } as HttpHandler)
    }
    serve("/v1/rerank") { request ->
        if (request.model != "BAAI/bge-reranker-v2-m3" || request.query != "q" ||
                request.documents != ["a", "b"] || !(request.top_n in [null, 1])) {
            return null
        }
        def results = [
            [index: 1, document: [text: "b"], relevance_score: 0.9334521178273196],
            [index: 0, document: [text: "a"], relevance_score: 0.34100082626411193]
        ]
        return [model: request.model, usage: [total_tokens: 84, prompt_tokens: 84],
                results: results.take(request.top_n ?: 2)]
    }
    serve(dashscope) { request ->
        def text = request.model == "qwen3.7-text-rerank" &&
                request.input == [query: "train", documents: ["train", "boat", "railway"]] &&
                request.parameters == [top_n: 2, instruct: "Retrieve relevant passages."]
        def multimodal = request.model == "qwen3-vl-rerank" &&
                request.input == [query: [image: "https://example.com/query.jpg"], documents: [
                    [text: "A train crossing a bridge"], [image: "https://example.com/bridge.jpg"],
                    [video: "https://example.com/train.mp4"]
                ]] && request.parameters == [top_n: 2, fps: 1.0]
        if (!text && !multimodal) {
            return null
        }
        return [output: [results: [
                    [index: 0, relevance_score: 0.9334521178273196],
                    [index: 2, relevance_score: 0.34100082626411193]
                ]],
                usage: [prompt_tokens: 79, total_tokens: 79],
                request_id: "85ba5752-1900-47d2-8896-23f99b13f6e1"]
    }
    serve("/v1/voyage/rerank") { request ->
        if (request != [model: "rerank-3", query: "train", documents: ["boat", "train", "railway"],
                        top_k: 2, return_documents: true]) {
            return null
        }
        return [object: "list", data: [
                    [index: 1, relevance_score: 0.9334521178273196, document: "train"],
                    [index: 2, relevance_score: 0.34100082626411193, document: "railway"]
                ], model: "rerank-3", usage: [total_tokens: 63]]
    }
    serve("/v1/ranking") { request ->
        if (request != [model: "nvidia/llama-3.2-nv-rerankqa-1b-v2", query: [text: "train"],
                        passages: [[text: "railway"], [text: "boat"]]]) {
            return null
        }
        return [rankings: [[index: 0, logit: -2.56640625], [index: 1, logit: -6.23046875]],
                usage: [prompt_tokens: 42, total_tokens: 42]]
    }
    server.start()
    try {
        def host = InetAddress.getLocalHost().getHostAddress()
        resources.each { name, config ->
            def (provider, path, model) = config
            sql "DROP RESOURCE IF EXISTS ${name}"
            sql """CREATE RESOURCE ${name} PROPERTIES (
                'type' = 'ai',
                'ai.provider_type' = '${provider}',
                'ai.endpoint' = 'http://${host}:${server.address.port}${path}',
                'ai.model_name' = '${model}',
                'ai.api_key' = 'test-key',
                'ai.max_retries' = '0',
                'ai.validity_check' = 'false'
            )"""
        }
        sql "SET default_ai_resource = 'test_ai_rerank_resource'"
        qt_ai_rerank_1 """SELECT ai_rerank('q', ['a','b'])"""
        qt_ai_rerank_2 """SELECT ai_rerank('test_ai_rerank_resource', 'q', [NULL,'a',NULL,'b'])"""
        qt_ai_rerank_3 """SELECT ai_rerank('q', ['a','b'], '{"top_n":1}')"""
        qt_ai_rerank_4 """SELECT ai_rerank(concat('test_ai_', 'rerank_vl'),
                CAST('{"image":"https://example.com/query.jpg"}' AS JSON),
                CAST(['{"text":"A train crossing a bridge"}', NULL,
                      '{"image":"https://example.com/bridge.jpg"}',
                      '{"video":"https://example.com/train.mp4"}'] AS ARRAY<JSON>),
                CAST('{"top_n":2,"fps":1.0}' AS JSON))"""
        qt_ai_rerank_5 """SELECT ai_rerank('q', []), ai_rerank('q', [NULL,NULL]),
                ai_rerank(NULL, 'q', ['a']), ai_rerank(NULL, ['a']), ai_rerank('q', NULL),
                ai_rerank('q', ['a'], NULL), ai_rerank('q', NULL, CAST('{}' AS JSON))"""

        sql "DROP TABLE IF EXISTS test_ai_rerank_rows"
        sql """CREATE TABLE test_ai_rerank_rows (
            id INT, q VARCHAR(32), docs ARRAY<VARCHAR(32)>, opt JSON
        ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES("replication_num" = "1")"""
        sql """INSERT INTO test_ai_rerank_rows VALUES
                (1, 'q', ['a', NULL, 'b'], '{}'), (2, NULL, ['a'], '{}'), (3, 'q', NULL, '{}'),
                (4, 'q', [], '{}'), (5, 'q', [NULL], '{}'), (6, 'q', [NULL, 'a', 'b'], '{}')"""
        qt_ai_rerank_6 """SELECT id, ai_rerank(q, docs, CAST('{"top_n":1}' AS JSON))
                           FROM test_ai_rerank_rows ORDER BY id"""
        qt_ai_rerank_7 """SELECT id, ai_rerank(q, ['a','b']) FROM test_ai_rerank_rows
                           WHERE id IN (1, 2) ORDER BY id"""
        test {
            sql """SELECT ai_rerank('q', ['a'], opt) FROM test_ai_rerank_rows"""
            exception "option must be a literal JSON object"
        }
        test {
            sql """SELECT ai_rerank(q, 'q', docs) FROM test_ai_rerank_rows"""
            exception "must accept literal for the resource name"
        }
        test {
            sql """SELECT ai_rerank('q', ['a'], '[]')"""
            exception "option must be a JSON object"
        }
        test {
            sql """SELECT ai_rerank('q', ['a'], '{"documents":[]}')"""
            exception "Reserved ai_rerank option"
        }
        assertEquals(7, calls.get())

        sql "SET short_circuit_evaluation = false"
        qt_ai_rerank_8 """SELECT ai_rerank('test_ai_rerank_resource', IF(id > 0, 'q', 'x'), ['a', 'b'])
                           FROM test_ai_rerank_rows WHERE id IN (1, 2) ORDER BY id"""
        assertEquals(9, calls.get())

        sql "SET short_circuit_evaluation = true"
        def beforeBranch = calls.get()
        qt_ai_rerank_9 """SELECT id, IF(id < 0, ai_rerank('test_ai_rerank_resource', 'q', ['a', 'b']), NULL)
                           FROM test_ai_rerank_rows ORDER BY id"""
        assertEquals(beforeBranch, calls.get())
        qt_ai_rerank_10 """SELECT ai_rerank('q', NULL, '{"top_n":1}'),
                                  ai_rerank('q', NULL, concat('{', '}')),
                                  ai_rerank('test_ai_rerank_resource', NULL, NULL)"""
        assertEquals(beforeBranch, calls.get())
        qt_ai_rerank_11 """SELECT ai_rerank('test_ai_rerank_resource', 'q', ['a','b'], concat('{', '}'))"""
        assertEquals(10, calls.get())

        qt_ai_rerank_dashscope """SELECT ai_rerank('test_ai_rerank_qwen', 'train',
                ['train', 'boat', 'railway'], '{"top_n":2,"instruct":"Retrieve relevant passages."}')"""
        qt_ai_rerank_voyage """SELECT ai_rerank('test_ai_rerank_voyage', 'train',
                ['boat', 'train', 'railway'], '{"top_k":2,"return_documents":true}')"""
        qt_ai_rerank_nim """SELECT ai_rerank('test_ai_rerank_nim', CAST('{"text":"train"}' AS JSON),
                CAST(['{"text":"railway"}', '{"text":"boat"}'] AS ARRAY<JSON>))"""
        assertEquals(13, calls.get())
    } finally {
        server.stop(0)
        sql "SET short_circuit_evaluation = ${original[0]}"
        sql "SET default_ai_resource = '${original[1]}'"
        sql "DROP TABLE IF EXISTS test_ai_rerank_rows"
        resources.keySet().each { name -> sql "DROP RESOURCE IF EXISTS ${name}" }
    }
}
