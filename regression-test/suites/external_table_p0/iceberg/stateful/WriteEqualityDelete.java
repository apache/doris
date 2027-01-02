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

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.parquet.Parquet;

import java.util.Map;
import java.util.UUID;

// Run with the fixture's Iceberg and Hadoop jars, isolated from the regression JVM.
class WriteEqualityDelete {
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", args[1]);
        try (HiveCatalog catalog = new HiveCatalog()) {
            catalog.setConf(conf);
            catalog.initialize("history_hms", Map.of("uri", args[0]));
            Table table = catalog.loadTable(TableIdentifier.parse(args[2]));
            if (!table.spec().isUnpartitioned()) {
                throw new IllegalStateException("A global equality delete requires an unpartitioned spec");
            }
            Schema key = table.schema().select("id");
            GenericRecord record = GenericRecord.create(key);
            record.setField("id", Integer.valueOf(args[3]));
            String path = table.location() + "/data/eq-" + UUID.randomUUID() + ".parquet";
            EqualityDeleteWriter<Record> writer = Parquet.writeDeletes(table.io().newOutputFile(path))
                    .forTable(table)
                    .rowSchema(key)
                    .withSpec(table.spec())
                    .createWriterFunc(GenericParquetWriter::create)
                    .equalityFieldIds(key.findField("id").fieldId())
                    .buildEqualityWriter();
            try (writer) {
                writer.write(record);
            }
            table.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
        }
    }
}
