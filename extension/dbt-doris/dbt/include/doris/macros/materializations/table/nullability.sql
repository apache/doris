-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements. See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership. The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License. You may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied. See the License for the
-- specific language governing permissions and limitations
-- under the License.

{% macro doris__column_nullability(columns) %}
  {% set result = {} %}
  {% for name, column in columns.items() %}
    {% set required = column.get('constraints', []) | selectattr('type', 'equalto', 'not_null') | list %}
    {% set metadata = column.get('config', {}).get('meta', column.get('meta', {})).get('doris', {}) %}
    {% if 'nullable' in metadata %}
      {% if metadata.nullable is not sameas true or required %}
        {% do exceptions.raise_compiler_error("Column '" ~ name ~ "': doris.nullable must be true and cannot be combined with not_null") %}
      {% endif %}
      {% do result.update({name: 'NULL'}) %}
    {% elif required %}
      {% do result.update({name: 'NOT NULL'}) %}
    {% endif %}
  {% endfor %}
  {{ return(result) }}
{% endmacro %}

{% macro doris__build_nullable_table(relation, sql, nullability, unique) %}
  {% set suffix = local_md5(invocation_id ~ relation.render()) %}
  {% set build = relation.incorporate(path={'identifier': '__dbt_build_' ~ suffix}) %}
  {% set projection = doris__table_colume_type(sql) %}
  {% set header = config.get('sql_header') %}
  {% if header %}{% do run_query(header) %}{% endif %}

  {# Ask Doris for the CTAS defaults only when a column needs inference.
     A session-local, zero-row CTAS preserves the output types and nullability. #}
  {% set inferred = {} %}
  {% set needs_inference = namespace(value=false) %}
  {% for name, column in model.columns.items() %}
    {% if name not in nullability or not column.data_type %}
      {% set needs_inference.value = true %}
    {% endif %}
  {% endfor %}
  {% if needs_inference.value %}
    {% set probe = relation.incorporate(path={'identifier': '__dbt_shape_' ~ suffix}) %}
    {% set shape_sql %}
      create temporary table {{ probe }} properties ("replication_num" = "1")
      as select * from ({{ projection }}) dbt_shape limit 0
    {% endset %}
    {% do run_query(shape_sql) %}
    {% for row in run_query('describe ' ~ probe).rows %}
      {% do inferred.update({row[0]: (row[1], 'NULL' if row[2] | lower == 'yes' else 'NOT NULL')}) %}
    {% endfor %}
    {% do run_query('drop table ' ~ probe) %}
  {% endif %}

  {% set ddl %}
    create table {{ build }} (
      {% for name, column in model.columns.items() %}
        {{ adapter.quote(name) }} {{ column.data_type or inferred[name][0] }}
        {{ nullability[name] if name in nullability else inferred[name][1] }}{{ ',' if not loop.last }}
      {% endfor %}
    )
    {{ doris__unique_key() if unique else doris__duplicate_key() }}
    {{ doris__table_comment() }}
    {{ doris__partition_by() }}
    {{ doris__distributed_by() }}
    {{ doris__properties() }}
  {% endset %}
  {% do adapter.build_and_publish_table(build, relation, ddl, projection) %}
  {{ return('select 1') }}
{% endmacro %}
