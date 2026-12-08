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

suite("test_iceberg_nanosecond_equality_delete",
        "p0,external,iceberg,external_docker,external_docker_iceberg") {
    if (!context.config.otherConfigs.get("enableIcebergTest")?.equalsIgnoreCase("true")) {
        return
    }

    String host = context.config.otherConfigs.get("externalEnvIp")
    String restPort = context.config.otherConfigs.get("iceberg_scan_planning_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String catalogName = "test_iceberg_nanosecond_equality_delete"
    String dbName = "iceberg_nanosecond_equality_delete"

    // Use the Iceberg SDK from the Spark fixture to write a zoned-nanosecond equality delete
    // file. The newer REST fixture preserves the v3 schema.
    String fixtureSource = '''
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.UUID;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;

public class WriteNanosecondEqualityDelete {
    public static void main(String[] args) throws Exception {
        try (RESTCatalog catalog = new RESTCatalog()) {
            catalog.initialize("nanosecond_delete", Map.of(
                    "uri", "http://rest-scan-planning:8181",
                    "io-impl", "org.apache.iceberg.aws.s3.S3FileIO",
                    "s3.endpoint", "http://minio:9000",
                    "s3.path-style-access", "true"));
            Namespace namespace = Namespace.of(args[0]);
            if (!catalog.namespaceExists(namespace)) {
                catalog.createNamespace(namespace);
            }
            TableIdentifier identifier = TableIdentifier.of(namespace, "zoned_nanos");
            catalog.dropTable(identifier, true);
            Schema schema = new Schema(
                    Types.NestedField.required(1, "id", Types.IntegerType.get()),
                    Types.NestedField.required(2, "delete_key", Types.TimestampNanoType.withZone()));
            Table table = catalog.createTable(identifier, schema, PartitionSpec.unpartitioned(),
                    Map.of("format-version", "3"));
            writeFiles(table);
        }
    }

    private static void writeFiles(Table table) throws Exception {
        String prefix = table.location() + "/data/" + UUID.randomUUID();
        Schema schema = table.schema();
        DataWriter<Record> data = Parquet.writeData(
                        table.io().newOutputFile(prefix + "-data.parquet"))
                .forTable(table)
                .withSpec(table.spec())
                .createWriterFunc(GenericParquetWriter::create)
                .build();
        try (data) {
            for (int id = 1; id <= 2; id++) {
                GenericRecord row = GenericRecord.create(schema);
                row.setField("id", id);
                row.setField("delete_key", Instant.ofEpochSecond(0, id * 100).atOffset(ZoneOffset.UTC));
                data.write(row);
            }
        }
        table.newAppend().appendFile(data.toDataFile()).commit();

        Schema keySchema = schema.select("delete_key");
        EqualityDeleteWriter<Record> deletes = Parquet.writeDeletes(
                        table.io().newOutputFile(prefix + "-delete.parquet"))
                .forTable(table)
                .withSpec(table.spec())
                .rowSchema(keySchema)
                .equalityFieldIds(schema.findField("delete_key").fieldId())
                .createWriterFunc(GenericParquetWriter::create)
                .buildEqualityWriter();
        try (deletes) {
            GenericRecord row = GenericRecord.create(keySchema);
            row.setField("delete_key", Instant.ofEpochSecond(0, 200).atOffset(ZoneOffset.UTC));
            deletes.write(row);
        }
        table.newRowDelta().addDeletes(deletes.toDeleteFile()).commit();
    }
}
'''

    def dockerCommand = (context.config.otherConfigs.get("externalDockerCommand") ?: "docker").tokenize()
    def runDocker = { List<String> args, String input = null ->
        def process = new ProcessBuilder(dockerCommand + args).redirectErrorStream(true).start()
        def output = new StringBuilder()
        def drain = process.consumeProcessOutputStream(output)
        process.outputStream.withWriter("UTF-8") { writer ->
            if (input != null) {
                writer << input
            }
        }
        process.waitForOrKill(120_000)
        drain.join()
        assertEquals(0, process.exitValue(), output.toString())
        return output.toString().trim()
    }

    String sparkContainer = context.config.otherConfigs.get("icebergSparkContainer")
    if (!sparkContainer) {
        // CI prefixes container names. Identify the Compose project exposing this suite's REST port.
        def restServices = runDocker(["ps", "--filter", "label=com.docker.compose.service=rest-scan-planning",
                "--format", '{{.Label "com.docker.compose.project"}}\t{{.Ports}}']).readLines()
        def projects = restServices.findAll { it.contains(":${restPort}->8181/tcp") }
                .collect { it.split(/\t/, 2)[0] }
        assertEquals(1, projects.size(), "Expected one Iceberg Compose project on REST port ${restPort}")
        def sparkServices = runDocker(["ps", "--filter", "label=com.docker.compose.service=spark-iceberg",
                "--filter", "label=com.docker.compose.project=${projects[0]}".toString(),
                "--format", "{{.ID}}"]).readLines()
        assertEquals(1, sparkServices.size(), "Expected one Spark service in Iceberg Compose project ${projects[0]}")
        sparkContainer = sparkServices[0]
    }
    runDocker(["exec", "-i", sparkContainer, "bash", "-ec", '''
        work_dir=$(mktemp -d)
        trap 'rm -rf "$work_dir"' EXIT
        cat > "$work_dir/WriteNanosecondEqualityDelete.java"
        javac -cp '/opt/spark/jars/*' "$work_dir/WriteNanosecondEqualityDelete.java"
        java -cp "$work_dir:/opt/spark/jars/*" WriteNanosecondEqualityDelete "$@"
    ''', "bash", dbName], fixtureSource)

    def scanner = sql("SELECT @@enable_file_scanner_v2")[0][0]
    try {
        sql "SET enable_file_scanner_v2=true"
        sql "DROP CATALOG IF EXISTS ${catalogName}"
        sql """
            CREATE CATALOG ${catalogName} PROPERTIES (
                "type"="iceberg", "iceberg.catalog.type"="rest", "uri"="http://${host}:${restPort}",
                "s3.endpoint"="http://${host}:${minioPort}", "s3.access_key"="admin",
                "s3.secret_key"="password", "s3.region"="us-east-1", "use_path_style"="true"
            )
        """
        // Only the 200 ns row matches the tombstone, but both keys decode into the same
        // microsecond. Keep the key out of the projection to exercise the hidden-key path.
        test {
            sql "SELECT id FROM ${catalogName}.${dbName}.zoned_nanos ORDER BY id"
            exception "cannot compare nanosecond timestamp keys without losing precision"
        }
    } finally {
        sql "SET enable_file_scanner_v2=${scanner}"
    }
}
