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

## Column nullability

Set the physical nullability of columns in table and incremental models from the
model properties YAML. Declare a dbt not_null constraint for a required column
or set the Doris column metadata to explicitly accept NULL.

```yaml
models:
  - name: orders
    config:
      materialized: table
      contract: {enforced: true}
    columns:
      - name: order_id
        data_type: bigint
        constraints: [{type: not_null}]
      - name: note
        data_type: varchar(255)
        config:
          meta:
            doris: {nullable: true}
```

Unspecified columns keep their CTAS nullability. The settings apply when
building or rebuilding the destination. Use a full refresh to update an existing
incremental table. Under an enforced incremental contract, configure a dbt
contract-compatible on_schema_change policy such as fail.
