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

import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.databind.ObjectMapper
import com.sun.net.httpserver.HttpServer
import com.sun.net.httpserver.HttpHandler
import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import java.net.InetAddress
import java.net.InetSocketAddress
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

suite("test_ai_structured_output", "p0") {
    def expectStructured = new AtomicBoolean(true)
    def expectedFormat = new AtomicReference<String>("json_schema")
    def mapper = new ObjectMapper().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
    def original = sql("SELECT @@default_ai_resource, @@debug_skip_fold_constant")[0]
    def server = HttpServer.create(new InetSocketAddress("0.0.0.0", 0), 0)
    server.createContext("/v1/chat/completions", { exchange ->
        try {
            def request = mapper.readValue(exchange.requestBody, Map.class)
            def inputs = new JsonSlurper().parseText(request.messages[1].content)
            def structured = request.containsKey("response_format")
            def format = request.containsKey("seed") ? "text" : expectedFormat.get()
            def valid = structured == expectStructured.get() &&
                    (!structured || request.response_format.type == format) &&
                    request.messages[0].content.contains("results") && !request.containsKey("max_tokens")
            def content = JsonOutput.toJson([results: inputs.collect {
                request.containsKey("seed") ? request.seed.toString() : it.input
            }])
            valid = valid && (request.containsKey("seed")
                    ? request.temperature == 0.9 && request.model == "test-model" && request.stream == true
                    : !request.containsKey("temperature"))
            byte[] response = JsonOutput.toJson([choices: [[message: [content: content]]]]).getBytes("UTF-8")
            exchange.responseHeaders.add("Content-Type", "application/json")
            exchange.sendResponseHeaders(valid ? 200 : 400, response.length)
            exchange.responseBody.write(response)
        } finally {
            exchange.close()
        }
    } as HttpHandler)
    server.createContext("/v1/messages", { exchange ->
        try {
            def request = mapper.readValue(exchange.requestBody, Map.class)
            def content = JsonOutput.toJson([results: [request.max_tokens.toString()]])
            byte[] response = JsonOutput.toJson([content: [[type: "text", text: content]]]).getBytes("UTF-8")
            exchange.responseHeaders.add("Content-Type", "application/json")
            exchange.sendResponseHeaders(200, response.length)
            exchange.responseBody.write(response)
        } finally {
            exchange.close()
        }
    } as HttpHandler)
    server.start()
    try {
        def host = InetAddress.getLocalHost().getHostAddress()
        sql "DROP RESOURCE IF EXISTS test_ai_structured_output_resource"
        sql """CREATE RESOURCE test_ai_structured_output_resource PROPERTIES (
            'type' = 'ai',
            'ai.provider_type' = 'openai',
            'ai.endpoint' = 'http://${host}:${server.address.port}/v1/chat/completions',
            'ai.model_name' = 'test-model',
            'ai.api_key' = 'test-key',
            'ai.max_retries' = '0',
            'ai.validity_check' = 'false'
        )"""
        def query = """SELECT id, AI_SUMMARIZE('test_ai_structured_output_resource', text)
            FROM (SELECT 1 AS id, 'first row' AS text
                  UNION ALL SELECT 2, 'second row'
                  UNION ALL SELECT 3, NULL) t ORDER BY id"""
        qt_default_batch query
        sql "SET default_ai_resource = 'test_ai_structured_output_resource'"
        def resource = "test_ai_structured_output_resource"
        def option = '{"temperature":0.1,"temperature":0.9,"seed":1,"stream":true,"response_format":{"type":"text"}}'
        qt_generate_option """SELECT ai_generate('${resource}', 'hello', '${option}'),
                ai_generate('${resource}', 'hello', CAST('${option}' AS JSON)),
                ai_generate('${resource}', 'hello', concat('{', '}'))"""
        sql "SET debug_skip_fold_constant = true"
        qt_generate_be_cast """SELECT ai_generate('${resource}', 'hello', CAST('${option}' AS JSON))"""
        test {
            sql """SELECT ai_translate('${resource}', 'text', 'en', CAST('[]' AS JSON))"""
            exception "option must be a JSON object"
        }
        sql "SET debug_skip_fold_constant = ${original[1]}"
        qt_classify_option """SELECT ai_classify('${resource}', 'text', ['1', '2'], '${option}'),
                ai_classify('${resource}', 'text', ['1', '2'], CAST('${option}' AS JSON))"""
        qt_string_options """SELECT ai_translate('${resource}', 'text', 'en', CAST('${option}' AS JSON)),
                ai_filter('${resource}', 'text', '${option}'),
                ai_similarity('${resource}', 'a', 'b', '${option}')"""
        qt_null_options """SELECT ai_generate('${resource}', 'text', NULL),
                ai_classify('${resource}', 'text', ['a'], NULL), embed('${resource}', 'text', NULL)"""
        qt_null_agg_option """SELECT ai_agg('${resource}', 'text', 'summary', NULL)"""
        test {
            sql """SELECT ai_generate('${resource}', 'text', '{"model":"custom"}')"""
            exception "AI option conflicts with request field 'model'"
        }
        test {
            sql """SELECT ai_agg('${resource}', 'text', 'summary', '{"messages":[]}')"""
            exception "AI option conflicts with request field 'messages'"
        }
        test {
            sql """SELECT embed('${resource}', 'text', '{"input":[]}')"""
            exception "AI option conflicts with request field 'input'"
        }
        test {
            sql """SELECT ai_generate('${resource}', 'text', opt)
                   FROM (SELECT CAST('{}' AS JSON) opt UNION ALL SELECT CAST('{"seed":1}' AS JSON)) t"""
            exception "option must be constant"
        }
        test {
            sql """SELECT ai_agg('${resource}', 'text', 'summary', '[]')"""
            exception "option must be a JSON object"
        }
        sql """ALTER RESOURCE test_ai_structured_output_resource PROPERTIES ('ai.enable_structured_output' = 'false')"""
        expectStructured.set(false)
        qt_prompt_only_rows query
        qt_prompt_only_nul """SELECT HEX(AI_SUMMARIZE('test_ai_structured_output_resource',
                CONCAT('A', CHAR(0), 'B')))"""
        test {
            sql """ALTER RESOURCE test_ai_structured_output_resource PROPERTIES ('ai.enable_structured_output' = 'invalid')"""
            exception "[ai.enable_structured_output] must be true or false"
        }
        qt_invalid_alter_preserves_setting query
        sql """ALTER RESOURCE test_ai_structured_output_resource PROPERTIES ('ai.enable_structured_output' = 'true')"""
        expectStructured.set(true)
        qt_batch_restored query
        qt_batch_nul """SELECT HEX(AI_SUMMARIZE('test_ai_structured_output_resource',
                CONCAT('A', CHAR(0), 'B')))"""
        sql """ALTER RESOURCE test_ai_structured_output_resource PROPERTIES (
            'ai.provider_type' = 'baichuan', 'ai.model_name' = 'Baichuan4-Turbo')"""
        expectedFormat.set("json_object")
        qt_baichuan_batch query
        sql """ALTER RESOURCE test_ai_structured_output_resource PROPERTIES ('ai.enable_structured_output' = 'false')"""
        expectStructured.set(false)
        qt_baichuan_prompt_only query
        sql """ALTER RESOURCE test_ai_structured_output_resource PROPERTIES (
            'ai.provider_type' = 'anthropic', 'ai.endpoint' = 'http://${host}:${server.address.port}/v1/messages',
            'ai.enable_structured_output' = 'true')"""
        qt_anthropic_max_tokens """SELECT ai_generate('${resource}', 'hello'),
                ai_generate('${resource}', 'hello', '{"max_tokens":4096}')"""
    } finally {
        server.stop(0)
        sql "SET default_ai_resource = '${original[0]}'"
        sql "SET debug_skip_fold_constant = ${original[1]}"
    }
}
