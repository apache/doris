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
    suite.withFlussEndpoint(prefix, servers, client, body)
}

Suite.metaClass.withFlussEndpoint = { String prefix, String servers, File client, Closure body ->
    Suite suite = delegate
    File home = new File(System.getProperty("DORIS_HOME"))
    if (!client?.isFile()) {
        throw new IllegalStateException("Set flussClientJar to the Fluss client jar from the FE plugin")
    }

    new GroovyClassLoader(getClass().classLoader).withCloseable { loader ->
        loader.addURL(client.toURI().toURL())
        def source = new File(home, "regression-test/script/external_table_p0/fluss/FlussWriter.groovy")
        // A prebuilt case package may omit the source tree. Keep local edits usable on developer builds.
        def writer = source.isFile() ? loader.parseClass(source) :
                Suite.class.getResourceAsStream("/fluss-fixture/FlussWriter.groovy").withCloseable {
                    loader.parseClass(it.getText("UTF-8"), source.name)
                }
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

// The same checks run against a fresh RPC-only cluster and the external lane with real KV snapshots.
Suite.metaClass.checkFlussReads = { writer, String catalog, boolean snapshots ->
    Suite suite = delegate
    suite.sql "set fluss_union_read_mode = 'disabled'"
    def tables = [:]
    def expected = [FIRST_ROW: 10, VERSIONED: 30, AGGREGATION: 60]
    expected.each { engine, amount ->
        def path = writer.create(engine.toLowerCase(Locale.ROOT), true, false, [:], 1, engine)
        writer.write(path, [[1, 10]])
        tables[engine] = path
    }
    def partial = writer.create("partial", true)
    writer.addColumn(partial)
    writer.write(partial, [[1, 10, 12], [2, 20, 21]])
    if (snapshots) {
        def offsets = (tables.values().toList() + [partial]).collectEntries { [(it): writer.latest(it)] }
        suite.awaitUntil(90, 1) { offsets.every { path, offset -> writer.snapshotOffset(path) >= offset } }
    }
    tables.each { engine, path ->
        writer.write(path, [[1, 30], [1, 20], [2, 7]])
        def rows = [[1, expected[engine]], [2, 7]]
        suite.assertEquals(rows, writer.lookup(path, 1..3))
        suite.assertEquals(rows, suite.sql("select id, amount from ${catalog}.fluss.${path.tableName} order by id"))
    }
    writer.write(partial, [[1, null, 13], [2, null, null]], false, ["id", "extra"])
    String query = "select id, amount, extra from ${catalog}.fluss.${partial.tableName} order by id"
    suite.assertEquals([[1, 10, 13], [2, 20, null]], suite.sql(query))
    if (snapshots) {
        long stop = writer.latest(partial)
        suite.awaitUntil(90, 1) { writer.snapshotOffset(partial) >= stop }
    }
    writer.write(partial, [[1, 10, 13], [2, 20, null]], true)
    writer.write(partial, [[1, 40, 41]])
    suite.assertEquals([[1, 40, 41]], suite.sql(query))

    def path = writer.create("versions", false, false, [:], 3)
    String log = "${catalog}.fluss.${path.tableName}"
    writer.write(path, (1..12).collect { [it, it * 10] })
    suite.assertEquals([[12L]], suite.sql("select count(*) from ${log}"))
    writer.addTemporalColumns(path)
    writer.writeTemporal(path, 13, -1L)
    writer.writeTemporal(path, 14, 1L)
    suite.sql "refresh table ${log}"
    suite.sql "set time_zone = '+00:00'"
    suite.assertEquals([[12L]], suite.sql("select count(*) from ${log} where ts is null and items is null"))
    suite.assertEquals([[13, "1969-12-31 23:59:59.999999", "1969-12-31 23:59:59.999999+00:00", null, -13],
                        [14, "1970-01-01 00:00:00.000001", "1970-01-01 00:00:00.000001+00:00", null, -14]],
            suite.sql("select id, cast(ts as string), cast(ltz as string), items[2], items[3] from ${log} where id > 12 order by id"))

    // Keep the random sequence reproducible and check both missing and unexpected keys after every batch.
    def changes = writer.create("changes", true, false, [:], 4)
    def state = new TreeMap()
    def random = new Random(8137L)
    6.times { round ->
        def keys = (0..<32).toList()
        Collections.shuffle(keys, random)
        def removed = keys.take(8).findAll { state.containsKey(it) }
        if (removed) {
            writer.write(changes, removed.collect { [it, state.remove(it)] }, true)
        }
        def rows = keys.drop(8).take(16).collect { id ->
            state[id] = random.nextInt(2001) - 1000
            [id, state[id]]
        }
        writer.write(changes, rows)
        def expectedRows = state.collect { id, amount -> [id, amount] }
        suite.assertEquals(expectedRows, writer.lookup(changes, 0..<32))
        suite.assertEquals(expectedRows, suite.sql(
                "select id, amount from ${catalog}.fluss.${changes.tableName} order by id"), "round ${round}")
    }

    def parts = writer.create("partitioned", true, true, [:], 3)
    String table = "${catalog}.fluss.${parts.tableName}"
    ["a", "b"].each { name ->
        writer.partition(parts, name)
        suite.awaitUntil(60, 0.5) { writer.emptyPartitionReady(parts, name, 3, null) }
        writer.write(parts, (1..12).collect { [it, it * 10, name] })
    }
    suite.assertEquals([[24L]], suite.sql("select count(*) from ${table}"))
    writer.addColumn(parts)
    writer.write(parts, [[1, 17, "a", 5], [2, 29, "b", 7]])
    writer.write(parts, [[3, 30, "b", null]], true)
    suite.sql "refresh table ${table}"
    suite.assertEquals([["a", 1, 17, 5], ["a", 2, 20, null], ["a", 3, 30, null],
                        ["b", 1, 10, null], ["b", 2, 29, 7]],
            suite.sql("select dt, id, amount, extra from ${table} where id <= 3 order by dt, id"))
    suite.assertEquals([["a", 12L, 787L], ["b", 11L, 759L]],
            suite.sql("select dt, count(*), sum(amount) from ${table} group by dt order by dt"))
}
