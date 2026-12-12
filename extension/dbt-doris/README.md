# dbt-doris

This is the doris adapter plugin for dbt.

## Install

```shell
git clone https://github.com/apache/doris.git
cd doris/extension/dbt-doris && pip install .
```

## Automatic partitions

Configure automatic partitions on a table or incremental model in its properties
YAML. Doris creates partitions as new values arrive. A range column must be a
non-nullable DATE or DATETIME expression in the physical table created by CTAS.

```yaml
models:
  - name: orders
    config:
      materialized: incremental
      auto_partition:
        type: range
        column: ordered_at
        granularity: day
```

For list partitioning use `auto_partition: {type: list, columns: [country, channel]}`.
Use one partition configuration per model. Explicit `partition_by`,
`partition_type`, and `partition_by_init` conflict with `auto_partition`.

## Configuring your profile

Example entry for profiles.yml:

```yaml
your_profile_name:
  target: dev
  outputs:
    dev:
      type: doris
      host: 127.0.0.1
      port: 9030
      username: root
      schema: dbt
```
