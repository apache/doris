# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Make independent copies of a Spark Parquet file with an inline, external or absent DV."""

import copy
import json
import sys
import uuid

from pyspark.sql import SparkSession


def write(fs, path, content):
    stream = fs.create(path, False)
    try:
        stream.write(bytearray(content))
    finally:
        stream.close()


def prepare(spark, warehouse):
    jvm = spark._jvm
    hadoop = jvm.org.apache.hadoop.fs
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    conf.setInt("parquet.block.size", 16384)
    root = hadoop.Path(warehouse, "m4_dv")
    fs = root.getFileSystem(conf)
    source = hadoop.Path(root, "spark_source")
    table = f"delta.`{source}`"
    spark.sql(f"""CREATE TABLE {table} (id BIGINT) USING DELTA TBLPROPERTIES
              ('delta.enableDeletionVectors'='true', 'delta.enableChangeDataFeed'='true')""")
    spark.sql(f"INSERT INTO {table} SELECT /*+ COALESCE(1) */ id FROM range(20000)")
    spark.sql(f"DELETE FROM {table} WHERE id IN (0, 7)")

    def actions(version):
        log = hadoop.Path(source, f"_delta_log/{version:020d}.json")
        return [json.loads(r.value) for r in spark.read.text(log.toString()).collect()]

    definition = [a for a in actions(0) if "protocol" in a or "metaData" in a]
    metadata, = [a["metaData"] for a in definition if "metaData" in a]
    original, = [a["add"] for a in actions(1) if "add" in a]
    masked, = [a["add"] for a in actions(2) if "add" in a]
    assert masked["path"] == original["path"] and masked["deletionVector"]["cardinality"] == 2
    data = hadoop.Path(source, original["path"])
    reader = jvm.org.apache.parquet.hadoop.ParquetFileReader.open(
        jvm.org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(data, conf))
    try:
        assert reader.getRowGroups().size() > 1
    finally:
        reader.close()
    path, = [f.getPath() for f in fs.listStatus(source) if f.getPath().getName().endswith(".bin")]
    frame, = spark.read.format("binaryFile").load(path.toString()).select("content").collect()
    encoded = masked["deletionVector"]
    start = encoded["offset"] + 4
    payload = frame.content[start:start + encoded["sizeInBytes"]]
    codec = getattr(getattr(jvm.org.apache.spark.sql.delta.util, "Codec$Base85Codec$"), "MODULE$")

    for kind in ("i", "p", "missing"):
        target = hadoop.Path(root, "prior_" + kind)
        fs.mkdirs(target)
        if not hadoop.FileUtil.copy(fs, data, fs, hadoop.Path(target, original["path"]), False, conf):
            raise OSError(f"Cannot copy {data} to {target}")
        if kind == "missing":
            add = copy.deepcopy(original)
            del add["stats"]
        else:
            add = copy.deepcopy(masked)
            vector = add["deletionVector"]
            vector["storageType"] = kind
            if kind == "i":
                vector["pathOrInlineDv"] = codec.encodeBytes(payload)
                del vector["offset"]
            else:
                # Leave padding before the referenced frame to catch readers that assume offset 1.
                path = hadoop.Path(target, "prior.bin")
                write(fs, path, frame.content[:1] + bytes(32) + frame.content[1:])
                vector["offset"] += 32
                vector["pathOrInlineDv"] = path.toUri().toASCIIString()
        metadata["id"] = str(uuid.uuid4())
        for version, entries in enumerate((definition, [{"add": add}])):
            dest = hadoop.Path(target, f"_delta_log/{version:020d}.json")
            write(fs, dest, "".join(json.dumps(a) + "\n" for a in entries).encode("utf-8"))


spark = (SparkSession.builder.appName("Delta DELETE input formats")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.catalogImplementation", "in-memory")
         .getOrCreate())
try:
    prepare(spark, sys.argv[1])
finally:
    spark.stop()
