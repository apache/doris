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

"""Replace the dedicated CDF layout fixtures under the supplied warehouse."""
import sys

from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("Doris CDF partition layout regression")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.catalogImplementation", "in-memory")
         .getOrCreate())
try:
    hadoop = spark._jvm.org.apache.hadoop.fs
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    root = hadoop.Path(sys.argv[1], "delta_cdf_repartition")
    fs = root.getFileSystem(conf)
    phase = sys.argv[2]
    if phase not in ("create", "overwrite"):
        raise ValueError(f"Unknown fixture phase {phase}")
    if phase == "create" and fs.exists(root) and not fs.delete(root, True):
        raise OSError(f"Cannot clear CDF test directory {root}")
    for name, old_keys, new_keys in [
        ("up", [], ["p"]), ("down", ["p"], []), ("swap", ["a"], ["b"]), ("binary_down", ["p"], [])
    ]:
        if name == "swap":
            schema = "id int, a string, b string"
            old, new = [(1, "X", "M"), (2, "Y", "N")], [(3, "X", "N"), (4, "Z", "M")]
        elif name == "binary_down":
            schema = "id int, p binary"
            old, new = [(1, b"X/Y"), (2, b"Z")], [(3, b"X/Y"), (4, b"Q")]
        else:
            schema = "id int, p string"
            old, new = [(1, "X"), (2, "Y")], [(3, "X"), (4, "Z")]
        table = hadoop.Path(root, name)
        mode, keys, rows = ("error", old_keys, old) if phase == "create" else ("overwrite", new_keys, new)
        writer = (spark.createDataFrame(rows, schema).coalesce(1).write.format("delta").mode(mode)
                  .option("overwriteSchema", "true").option("delta.enableChangeDataFeed", "true")
                  .option("delta.checkpointInterval", "1")
                  .option("delta.enableDeletionVectors", "false").option("delta.enableInCommitTimestamps", "true"))
        if keys:
            writer = writer.partitionBy(*keys)
        writer.save(table.toString())
        if name in ("up", "down", "binary_down"):
            # The intact copy supplies Spark v0/v1 row truth after the old JSON expires.
            expired = hadoop.Path(root, name + "_expired")
            if phase == "overwrite" and not fs.delete(expired, True):
                raise OSError(f"Cannot replace v0 fixture {expired}")
            if not hadoop.FileUtil.copy(fs, table, fs, expired, False, conf):
                raise OSError(f"Cannot copy {table} to {expired}")
            if phase == "create":
                continue
            log = hadoop.Path(expired, "_delta_log")
            assert fs.isFile(hadoop.Path(log, "00000000000000000001.checkpoint.parquet"))
            assert fs.isFile(hadoop.Path(log, "00000000000000000001.json"))
            previous = hadoop.Path(log, "00000000000000000000.json")
            if not fs.delete(previous, False):
                raise OSError(f"Cannot expire {previous}")
            assert not fs.exists(previous)
finally:
    spark.stop()
