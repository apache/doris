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
import org.apache.doris.regression.Config
import org.codehaus.groovy.runtime.IOGroovyMethods
import org.apache.doris.regression.suite.Suite
import org.slf4j.Logger
import org.slf4j.LoggerFactory

enum NodeType {
    FE,
    BE,
    // cloud
    MS,
    RECYCLER,
}

class DebugPoint {
    final static Logger logger = LoggerFactory.getLogger(this.class)

    Suite suite

    DebugPoint(Suite suite) {
        this.suite = suite
    }

    private static String buildDebugPointUrl(String host, int httpPort, String path) {
        String scheme = Http.enableTls ? "https" : "http"
        return "${scheme}://${host}:${httpPort}${path}"
    }

    private static void postDebugPoint(String url, NodeType type, Config config) {
        // Direct static callers without a suite keep the legacy HTTP defaults.
        def result = config == null ? Http.POST(url, null, true)
                : Http.POST(url, null, true, config.feHttpUser, config.feHttpPassword)
        Http.checkHttpResult(result, type)
    }

    /* Enable debug point in regression
     * Note: set BE config::enable_debug_points = true to take effect
     * Parameters:
     *    host:        hostname or ip of target node
     *    httpPort:    http port of target node
     *    type:        NodeType.BE or NodeType.FE
     *    name:        debug point name
     *    params:      timeout, execute, or other customized input params
     */
    static def enableDebugPoint(String host, int httpPort, NodeType type, String name,
                                 Map<String, String> params = null, Config config = null) {
        def url = buildDebugPointUrl(host, httpPort, '/api/debug_point/add/' + name)
        if (params != null && params.size() > 0) {
            url += '?' + params.collect((k, v) -> k + '=' + v).join('&')
        }
        postDebugPoint(url, type, config)
    }

    /* Disable debug point in regression
     * Parameters:
     *    host:        hostname or ip of target node
     *    httpPort:    http port of target node
     *    type:        NodeType.BE or NodeType.FE
     *    name:        debug point name
     */
    static def disableDebugPoint(String host, int httpPort, NodeType type, String name, Config config = null) {
        def url = buildDebugPointUrl(host, httpPort, '/api/debug_point/remove/' + name)
        postDebugPoint(url, type, config)
    }

    /* Disable all debug points in regression
     * Parameters:
     *    host:        hostname or ip of target node
     *    httpPort:    http port of target node
     *    type:        NodeType.BE or NodeType.FE
     */
    static def clearDebugPoints(String host, int httpPort, NodeType type, Config config = null) {
        def url = buildDebugPointUrl(host, httpPort, '/api/debug_point/clear')
        postDebugPoint(url, type, config)
    }

    def operateDebugPointForAllFEs(Closure closure) {
        getFEHostAndHTTPPort().each { httpAddr ->
            def pos = httpAddr.indexOf(':')
            def ip = httpAddr.substring(0, pos)
            def port = httpAddr.substring(pos + 1) as int
            closure.call(ip, port)
        }
    }

    def operateDebugPointForAllBEs(Closure closure) {
        def ipList = [:]
        def portList = [:]
        (ipList, portList) = getBEHostAndHTTPPort()
        ipList.each { beid, ip ->
            closure.call(ip, portList[beid] as int)
        }
    }

    /* Enable specific debug point for all BE node in cluster */
    def enableDebugPointForAllBEs(String name, Map<String, String> params = null) {
        operateDebugPointForAllBEs({ host, port ->
            logger.info("enable debug point ${name} with params ${params} for BE $host:$port")
            if (port == -1) {
                logger.info("skip for BE $host:$port")
                return
            }
            enableDebugPoint(host, port, NodeType.BE, name, params, suite.context.config)
        })
    }

    /* Enable specific debug point for major BE node in cluster */
    def enableDebugPointForMajorBEs(String name, Map<String, String> params = null) {
        def skip_flag = false
        operateDebugPointForAllBEs({ host, port ->
            logger.info("enable debug point ${name} with params ${params} for BE $host:$port")
            if (port == -1) {
                logger.info("skip for BE $host:$port")
                return
            }
            if (!skip_flag) {
                skip_flag = true
                logger.info("skip for BE $host:$port")
                return
            }
            enableDebugPoint(host, port, NodeType.BE, name, params, suite.context.config)
        })
    }

    /* Disable specific debug point for all BE node in cluster */
    def disableDebugPointForAllBEs(String name) {
        operateDebugPointForAllBEs { host, port ->
            logger.info("disable debug point ${name} for BE $host:$port")
            if (port == -1) {
                logger.info("skip for BE $host:$port")
                return
            }
            disableDebugPoint(host, port, NodeType.BE, name, suite.context.config)
        }
    }

    /* Disable all debug points for all BE node in cluster */
    def clearDebugPointsForAllBEs() {
        operateDebugPointForAllBEs { host, port ->
            logger.info("clear debug point for BE $host:$port")
            if (port == -1) {
                logger.info("skip for BE $host:$port")
                return
            }
            clearDebugPoints(host, port, NodeType.BE, suite.context.config)
        }
    }

    def getBEHostAndHTTPPort() {
        def ipList = [:]
        def portList = [:]
        suite.getBackendIpHttpPort(ipList, portList)
        return [ipList, portList]
    }

    def getFEHostAndHTTPPort() {
        return suite.getFrontendIpHttpPort()
    }

    def enableDebugPointForAllFEs(String name, Map<String, String> params = null) {
        operateDebugPointForAllFEs({ host, port ->
            logger.info("enable debug point ${name} with params ${params} for FE $host:$port")
            if (port == -1) {
                logger.info("skip for FE $host:$port")
                return
            }
            enableDebugPoint(host, port, NodeType.FE, name, params, suite.context.config)
        })
    }

    def disableDebugPointForAllFEs(String name) {
        operateDebugPointForAllFEs { host, port ->
            logger.info("disable debug point ${name} for FE $host:$port")
            if (port == -1) {
                logger.info("skip for FE $host:$port")
                return
            }
            disableDebugPoint(host, port, NodeType.FE, name, suite.context.config)
        }
    }

    def clearDebugPointsForAllFEs() {
        operateDebugPointForAllFEs { host, port ->
            logger.info("clear debug point for FE $host:$port")
            if (port == -1) {
                logger.info("skip for FE $host:$port")
                return
            }
            clearDebugPoints(host, port, NodeType.FE, suite.context.config)
        }
    }
}
