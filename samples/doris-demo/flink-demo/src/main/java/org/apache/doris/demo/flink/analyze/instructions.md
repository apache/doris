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

# Introduction

This series of sample codes mainly explain how to use Flink jdbc and Flink doris connector to read data from doris from
the perspective of Flink framework and Flink doris connector, construct a datastream, realize analysis, and give code
examples in combination with actual usage scenarios.

# Method to realize

## Flink Doris Connector (Doris versions before 5.0 only)

`FlinkDorisConnectorAnalyze` uses `DorisSourceFunction` from connector 1.0.3.
Doris 5.0 removed the BE Thrift scanner that this source uses.

For Doris 5.0 and later, upgrade the sample's Flink 1.12.2 runtime and select
a matching connector with Arrow Flight SQL support. For example, use Flink
1.20.x with `org.apache.doris:flink-doris-connector-1.20:26.2.0`.
Set the port to the FE's `arrow_flight_sql_port` (default `8070`).

- For DataStream, pass `DorisReadOptions.builder().setUseFlightSql(true).setFlightSqlPort(8070).build()`
  to `DorisSource` using `setDorisReadOptions`.
- For Flink SQL, set `'source.use-flight-sql' = 'true'` and
  `'source.flight-sql-port' = '8070'` in the table's `WITH` clause.

Flink TaskManagers submit queries to the FE and fetch rows from the BE
endpoints listed in `FlightInfo`. Make sure they can reach each BE's
`arrow_flight_sql_port` (default `8050`) or the
[configured Flight SQL proxy](https://doris.apache.org/docs/dev/connection-integration/arrow-flight-sql/#multiple-bes-sharing-the-same-external-access-ip).

Before upgrading the first BE to Doris 5.0, read a table and check the
connector logs to verify that the job uses Flight SQL without falling back
to Thrift. During a rolling upgrade, upgraded BEs reject legacy
`open_scanner` calls with `UNKNOWN_METHOD`.

## Flink JDBC connector

First. Load doris related configuration

  ``` 
        properties.put("url", "jdbc:mysql://ip:9030");
        properties.put("username", "root");
        properties.put("password", "");
        properties.put("sql", "select * from db.tb");
 ```
Second. Custom source

```java
org.apache.doris.demo.flink.analyze.DorisSource
```



