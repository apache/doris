# dbt-doris

This is the doris adapter plugin for dbt.

## Install

```shell
git clone https://github.com/apache/doris.git
cd doris/extension/dbt-doris && pip install .
```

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

## Temporary tables and auto analyze

Incremental models build new rows in a temporary `<model>__dbt_tmp` table and drop it at the end of the run.
Right after creating such a table, the adapter runs `ALTER TABLE ... SET ("auto_analyze_policy" = "disable")`,
so Doris does not queue it for automatic statistics collection and then log an error when it finds the table
gone. The model's own table is not affected.

The property needs Doris 2.1.9, 3.0.3, or later. On older versions, turn it off in `dbt_project.yml`:

```yaml
vars:
  doris_disable_auto_analyze_on_temp_tables: false
```
