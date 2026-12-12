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

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

suite("test_deltalake_delete_concurrent", "p0,external,deltalake,external_docker") {
    def cfg = context.config.otherConfigs
    if (!"true".equalsIgnoreCase(cfg.get("enableDeltaLakeTest"))) {
        return
    }
    def helpers = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy"))
    def support = helpers.newInstance(delegate)
    String warehouse = support.warehouse
    String db = "m4_concurrent"
    def modes = [same_file: true, disjoint: false, blind_append: true, compact: false,
                 self_read: true, cancelled: false]
    support.filesystem("delta_delete_seed", db)
    for (def scenario in modes) {
        String name = scenario.key
        sql "drop table if exists ${name}"
        sql """create table ${name} (id int,p string) partition by list(p) ()
               properties ('delta.enableDeletionVectors'='${scenario.value}','delta.enableChangeDataFeed'='true')"""
        sql "insert into ${name} values (1,'a'), (2,'a'), (3,'a'), (4,'b')"
    }
    sql "insert into compact values (6,'a')"

    boolean local = warehouse.startsWith("file:")
    String endpoint = "http://${cfg.get('externalEnvIp')}:${cfg.get('deltalakeMinioPort')}"
    S3Client s3 = local ? null : S3Client.builder().endpointOverride(URI.create(endpoint))
            .region(Region.US_EAST_1).forcePathStyle(true)
            .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("admin", "password")))
            .build()
    def inventory = { String location ->
        URI uri = URI.create(location)
        def paths
        if (local) {
            Path root = Path.of(uri)
            paths = Files.walk(root).withCloseable { stream ->
                stream.filter { Files.isRegularFile(it) }.map { root.relativize(it).toString() }.toList()
            }
        } else {
            String prefix = uri.path.substring(1) + "/"
            paths = s3.listObjectsV2Paginator { request -> request.bucket(uri.host).prefix(prefix) }
                    .contents().collect { it.key().substring(prefix.length()) }
        }
        paths.findAll { !it.startsWith("_delta_log/") && (it.endsWith(".parquet") || it.endsWith(".bin")) }.toSet()
    }
    try {
        support.withSpark(db) { reference, actions ->
            support.withGlue("delta_delete_race", db, warehouse, modes.keySet().toList()) { callback ->
                for (String name in modes.keySet()) {
                    String target = "delta_delete_race.${db}.${name}"
                    String location = "${warehouse}/${db}/${name}"
                    String source = "delta.`${location}`"
                    String history = "delta_delete_race.${db}.`${name}\$history`"
                    long base = sql("select max(version) from ${history}")[0][0] as long
                    assertEquals(base, reference("describe history ${source} limit 1")[0][0] as long)
                    def original = inventory(location)
                    def written = new CountDownLatch(1)
                    def resume = new CountDownLatch(1)
                    def connection = new AtomicLong()
                    // GetTable is called again after the BE has closed the outputs, before log publication.
                    // Refuse to count a sequential run if the physical overlap was not observed.
                    callback.set({ table ->
                        if (table.Name == name && written.count && !(inventory(location) - original).isEmpty()) {
                            written.countDown()
                            if (!resume.await(60, TimeUnit.SECONDS)) {
                                table.VersionId = "barrier-timeout"
                            }
                        }
                    })
                    String deletion = name == "self_read" ?
                            "delete from ${target} a using ${target} b where a.p='a' and a.id=1 and b.id=4" :
                            "delete from ${target} where p='a' and id=1"
                    String expectedError = name == "cancelled" ? "cancelled before publication" :
                            (name == "self_read" ? "additional self-read" : "conflicts with version ${base + 1}")
                    def writer = thread("delta-delete-${name}") {
                        connection.set(sql("select connection_id()")[0][0] as long)
                        if (name == "disjoint") {
                            return sql(deletion)[0][0]
                        }
                        test {
                            sql deletion
                            exception expectedError
                        }
                    }
                    def pending
                    try {
                        assertTrue(written.await(35, TimeUnit.SECONDS), "No closed output for ${name}")
                        pending = inventory(location) - original
                        assertFalse(pending.isEmpty())
                        assertEquals(base, reference("describe history ${source} limit 1")[0][0] as long)
                        switch (name) {
                            case "same_file":
                                reference("delete from ${source} where id=2")
                                break
                            case "disjoint":
                                reference("insert into ${source} values (5,'b')")
                                break
                            case "blind_append":
                                reference("insert into ${source} values (5,'a')")
                                break
                            case "compact":
                                reference("optimize ${source} where p='a'")
                                break
                            case "self_read":
                                reference("delete from ${source} where p='b'")
                                break
                            case "cancelled":
                                sql "kill query ${connection.get()}"
                                break
                        }
                        if (name != "cancelled") {
                            assertEquals(base + 1, reference("describe history ${source} limit 1")[0][0] as long)
                        }
                        assertFalse(writer.isDone())
                    } finally {
                        callback.set(null)
                        resume.countDown()
                    }
                    def affected = writer.get(60, TimeUnit.SECONDS)
                    def current = inventory(location)
                    assertTrue(current.containsAll(original))
                    if (name == "disjoint") {
                        assertTrue(current.containsAll(pending))
                        def info = actions(name, base + 2).find { it.commitInfo }.commitInfo
                        assertEquals(affected.toString(), info.operationMetrics.numDeletedRows)
                        assertEquals(base, info.readVersion as long)
                    } else if (local) {
                        assertTrue(current.intersect(pending).isEmpty())
                    } else {
                        // M3 preserves uncommitted Glue files on non-local storage.
                        assertTrue(current.containsAll(pending))
                    }
                    sql "refresh table ${target}"
                    quickTest("versions_${name}", """select version,operation,readVersion,isBlindAppend from ${history}
                               where version >= ${base} order by version""")
                    String rows = "select id,p from ${target} order by id"
                    assertSparkDorisResultEquals(reference("select id,p from ${source} order by id"), sql(rows))
                    quickTest("rows_${name}", rows)
                    if (name != "cancelled") {
                        String columns = "select id,_change_type,_commit_version from "
                        String changes = columns + """table_changes('table'='${target}',
                                'start_version'='${base + 1}') order by _commit_version,id"""
                        def expected = reference(columns + """table_changes_by_path('${location}',${base + 1})
                                order by _commit_version,id""")
                        assertSparkDorisResultEquals(expected, sql(changes))
                        quickTest("changes_${name}", changes)
                    }
                }
            }
        }
    } finally {
        s3?.close()
    }
}
