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

"""Create a retained RESTORE commit with a non-extended remove and its original Spark control."""
import json
import sys

from pyspark.sql import SparkSession


def write_text(fs, path, text):
    stream = fs.create(path, True)
    try:
        stream.write(bytearray(text.encode("utf-8")))
    finally:
        stream.close()


def change_rows(spark, path):
    changes = (spark.read.format("delta").option("readChangeFeed", "true")
               .option("startingVersion", "3").option("endingVersion", "3").load(path.toString()))
    return [list(row) for row in changes.select("id", "p", "_change_type").orderBy("id").collect()]


spark = (SparkSession.builder.appName("Doris retained Delta RESTORE regression")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.catalogImplementation", "in-memory")
         .getOrCreate())
try:
    hadoop = spark._jvm.org.apache.hadoop.fs
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    root = hadoop.Path(sys.argv[1], "delta_cdf_restore")
    fs = root.getFileSystem(conf)
    if fs.exists(root) and not fs.delete(root, True):
        raise OSError(f"Cannot clear CDF test directory {root}")
    source = hadoop.Path(root, "original")
    retained = hadoop.Path(root, "retained")
    source_table = f"delta.`{source}`"

    spark.sql(f"""CREATE TABLE {source_table} (id INT, p STRING) USING DELTA PARTITIONED BY (p)
              TBLPROPERTIES ('delta.enableChangeDataFeed'='true', 'delta.enableDeletionVectors'='true',
                             'delta.checkpointInterval'='3')""").collect()
    spark.sql(f"""INSERT INTO {source_table} SELECT /*+ COALESCE(1) */ * FROM VALUES
              (1, 'west'), (2, 'west'), (3, 'west') AS t(id, p)""").collect()
    spark.sql(f"DELETE FROM {source_table} WHERE id = 2").collect()
    spark.sql(f"RESTORE TABLE {source_table} TO VERSION AS OF 1").collect()

    version = "00000000000000000003"
    commit = hadoop.Path(source, f"_delta_log/{version}.json")
    actions = [json.loads(row.value) for row in spark.read.text(commit.toString()).collect()]
    info, = [row["commitInfo"] for row in actions if "commitInfo" in row]
    add, = [row["add"] for row in actions if "add" in row]
    remove, = [row["remove"] for row in actions if "remove" in row]
    assert info["operation"] == "RESTORE" and any("metaData" in row or "protocol" in row for row in actions)
    assert not any("cdc" in row for row in actions)
    assert add["path"] == remove["path"] and add["dataChange"] and remove["dataChange"]
    assert add["partitionValues"] == {"p": "west"} and not add.get("deletionVector")
    assert remove["deletionVector"]["cardinality"] == 1

    if not hadoop.FileUtil.copy(fs, source, fs, retained, False, conf):
        raise OSError(f"Cannot copy {source} to {retained}")
    log = hadoop.Path(retained, "_delta_log")
    assert fs.isFile(hadoop.Path(log, f"{version}.checkpoint.parquet"))
    remove.pop("partitionValues")
    remove["extendedFileMetadata"] = False
    write_text(fs, hadoop.Path(log, f"{version}.json"), "".join(json.dumps(row) + "\n" for row in actions))
    expired = {f"{v:020d}" for v in range(3)}
    for entry in fs.listStatus(log):
        path = entry.getPath()
        if path.getName().split(".", 1)[0] in expired and not fs.delete(path, False):
            raise OSError(f"Cannot expire {path}")

    original_rows = change_rows(spark, source)
    retained_rows = change_rows(spark, retained)
    assert retained_rows == original_rows == [[2, "west", "insert"]]
    write_text(fs, hadoop.Path(root, "spark_cdf.json"), json.dumps(retained_rows))
finally:
    spark.stop()
