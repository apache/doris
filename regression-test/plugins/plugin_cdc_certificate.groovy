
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
import org.apache.doris.regression.suite.Suite

// CREATE FILE sends HEAD followed by GET. Serve the Docker fixture certificate through both methods.
Suite.metaClass.withCdcCertificateUrl = { String service, Closure action ->
    File ca = new File(System.getProperty("DORIS_HOME"), "docker/thirdparties/docker-compose/${service}/certs/root.crt")
    byte[] certificate = ca.bytes
    String host = delegate.getConf("httpTvfHost")
    if (!host) {
        host = delegate.getConf("externalEnvIp")
        if (!host || InetAddress.getByName(host).isLoopbackAddress()
                || InetAddress.getByName(host).isAnyLocalAddress()) {
            host = InetAddress.getLocalHost().getHostAddress()
        }
    }
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0)
    server.createContext("/root.crt", { exchange ->
        try {
            exchange.responseHeaders.set("Content-Length", Integer.toString(certificate.length))
            if (exchange.requestMethod == "HEAD") {
                exchange.sendResponseHeaders(200, -1)
            } else if (exchange.requestMethod == "GET") {
                exchange.sendResponseHeaders(200, certificate.length)
                exchange.responseBody.write(certificate)
            } else {
                exchange.sendResponseHeaders(405, -1)
            }
        } finally {
            exchange.close()
        }
    } as HttpHandler)
    server.start()
    try {
        action(new URI("http", null, host, server.address.port, "/root.crt", null, null).toASCIIString())
    } finally {
        server.stop(0)
    }
}
