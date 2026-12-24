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

import org.apache.doris.regression.suite.Suite

import java.sql.DriverManager

Suite.metaClass.flussJdbcUrl = { ->
    def url = delegate.context.getConnection().getMetaData().getURL()
    // Bound worker and cleanup calls even if the original session lost its connection.
    def base = url.split(/\?/, 2)
    def options = base.size() == 1 ? [] : base[1].split("&").findAll {
        !(it ==~ /(?i)(connectTimeout|socketTimeout)=.*/)
    }
    options.addAll(["connectTimeout=15000", "socketTimeout=60000"])
    return base[0] + "?" + options.join("&")
}

// Load the same client as the connector without introducing Fluss into the framework's global classpath.
Suite.metaClass.withFlussWriter = { String prefix, Closure body ->
    Suite suite = delegate
    def config = suite.context.config.otherConfigs
    String servers = "${config.externalEnvIp}:${config.fluss_coordinator_port}"
    File home = new File(System.getProperty("DORIS_HOME"))
    File lib = new File(home, "output/fe/plugins/connector/fluss/lib")
    File client = config.flussClientJar ? new File(config.flussClientJar) :
            lib.listFiles()?.find { it.name ==~ /fluss-client-[0-9].*\.jar/ }
    if (!client?.isFile()) {
        throw new IllegalStateException("Set flussClientJar to the Fluss client jar from the FE plugin")
    }

    new GroovyClassLoader(getClass().classLoader).withCloseable { loader ->
        loader.addURL(client.toURI().toURL())
        def writer = loader.parseClass(new File(home,
                "regression-test/script/external_table_p0/fluss/FlussWriter.groovy"))
        String catalog = prefix + "_" + UUID.randomUUID().toString().replace("-", "")
        // Guard CREATE as well, since the server can commit it before a JDBC timeout.
        suite.assertTrue(suite.sql("show catalogs like '${catalog}'").isEmpty())
        String url = suite.flussJdbcUrl()
        Throwable failure = null
        try {
            suite.sql """create catalog ${catalog} properties (
                "type" = "fluss", "fluss.bootstrap.servers" = "${servers}",
                "fluss.metadata.cache.ttl.sec" = "600", "fluss.partition.cache.ttl.sec" = "600"
            )"""
            writer.newInstance(servers, catalog).withCloseable { fixture -> body(fixture, catalog) }
        } catch (Throwable t) {
            failure = t
            throw t
        } finally {
            String drop = "drop catalog if exists ${catalog}"
            try {
                // Reuse the session so cleanup works even when the account has no spare connections.
                suite.sql(drop)
            } catch (Exception first) {
                try {
                    // CREATE may have committed before a transport failure invalidated the session.
                    def cfg = suite.context.config
                    DriverManager.getConnection(url, cfg.jdbcUser, cfg.jdbcPassword).withCloseable { conn ->
                        conn.createStatement().withCloseable { stmt -> stmt.execute(drop) }
                    }
                } catch (Throwable retry) {
                    first.addSuppressed(retry)
                    if (failure == null) {
                        throw first
                    }
                    failure.addSuppressed(first)
                }
            }
        }
    }
}
