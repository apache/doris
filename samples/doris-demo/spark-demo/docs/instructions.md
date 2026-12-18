<!-- 
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Instructions for use

> **Doris versions before 5.0 only.** The connector DataFrame, Spark SQL and RDD
> examples use Spark Doris Connector 1.0.1, which reads through the BE Thrift
> scanner removed in Doris 5.0. The JDBC reads are independent of this connector.

For Doris 5.0 and later, use a compatible Spark runtime and connector.
For example, with Spark 3.2.x (Scala 2.12) and
`org.apache.doris:spark-doris-connector-spark-3.2:26.1.0`, set
`doris.read.mode=arrow` and `doris.read.arrow-flight-sql.port=8070`.
Replace `8070` with the FE's configured `arrow_flight_sql_port`. If you omit
the port and discovery fails, this version falls back to Thrift.

Spark executors submit queries to the FE and fetch rows from the BE
endpoints listed in `FlightInfo`. Make sure they can reach each BE's
`arrow_flight_sql_port` (default `8050`) or the
[configured Flight SQL proxy](https://doris.apache.org/docs/dev/connection-integration/arrow-flight-sql/#multiple-bes-sharing-the-same-external-access-ip).

Before upgrading the first BE to Doris 5.0, read a table and check the
connector logs to verify that the job uses Flight SQL without falling back
to Thrift. During a rolling upgrade, upgraded BEs reject legacy
`open_scanner` calls with `UNKNOWN_METHOD`.

This series of sample codes mainly shows how to use spark and spark doris connector to read data from doris table.
here give some code examples using java and scala language.

```java
org.apache.doris.demo.spark.DorisSparkConnectionExampleJava
org.apache.doris.demo.spark.DorisSparkConnectionExampleScala
```

To build the legacy sample with connector 1.0.1, compile the connector
separately and add the JAR to your classpath.

[Spark doris connector](https://doris.apache.org/master/zh-CN/extending-doris/spark-doris-connector.html)


1. First, create a table in doris with any mysql client

   ```sql
   CREATE TABLE `example_table` (
   `id` bigint(20) NOT NULL COMMENT "ID",
   `name` varchar(100) NOT NULL COMMENT "Name",
   `age` int(11) NOT NULL COMMENT "Age"
   ) ENGINE = OLAP
   UNIQUE KEY(`id`)
   COMMENT "example table"
   DISTRIBUTED BY HASH(`id`) BUCKETS 1
   PROPERTIES (
   "replication_num" = "1",
   "in_memory" = "false",
   "storage_format" = "V2"
   );
   ```

2. Insert some test data to example_table

   ```sql
   insert into example_table values(1,"xx1",21);
   insert into example_table values(2,"xx2",21);
   ```

3. Set doris config in this class

   change the Doris DORIS_DB, DORIS_TABLE, DORIS_FE_IP, DORIS_FE_HTTP_PORT,
   DORIS_FE_QUERY_PORT, DORIS_USER, DORIS_PASSWORD config in this class

4. Run this class, you should see the output:

   ```shell
    +---+----+---+
    | id|name|age|
    +---+----+---+
    |  1|  xx1| 21|
    |  2|  xx2| 21|
    +---+----+---+
   ```
