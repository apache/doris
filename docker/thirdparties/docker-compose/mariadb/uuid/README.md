# Native MariaDB UUID regression

The existing MariaDB 10.4 fixture has no native UUID. For `test_mariadb_uuid`,
start MariaDB 10.11 or newer and seed it with `init.sql` before each run.
For an isolated fixture, set `MARIADB_UUID_PASSWORD` and `MARIADB_UUID_PORT`, then
run `docker compose -f compose.yaml -p mariadb-uuid up -d`. The compose file loads
`init.sql` on the first start. Reapply the SQL before reusing the fixture.
Use MariaDB Connector/J 3.5.8 (`org.mariadb.jdbc.Driver`) with `uuidAsString=false`.
Place the driver in the operator-managed Doris JDBC driver directory.

Set these regression `otherConfigs`:

```groovy
enableMariaDbUuidTest = true
mariadbUuidJdbcUrl = "jdbc:mariadb://<host>:<port>/uuid_transport?uuidAsString=false"
mariadbUuidUser = "<user>"
mariadbUuidPassword = "<password>"
mariadbUuidDriverUrl = "mariadb-java-client-3.5.8.jar"
```

Run `run-regression-test.sh --run -d external_table_p0/jdbc -s test_mariadb_uuid`.
The suite covers native metadata, network byte order, NULLs, canonical scalar
writes, and UUIDv1 range/BETWEEN filters with LIMIT. Arrays are a remote Doris
MySQL-protocol feature and are covered by `test_mysql_protocol_uuid`.
