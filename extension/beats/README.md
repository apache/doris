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

# Beats output plugin

## Compatibility

The 3.0.0 output uses Beats 7.17.5 and requires Go 1.20 or later.
The executable reports its Beats version. Existing `codec` and
`codec_format_string` configurations remain supported.

## JSON rows

Use `json_fields` to select and rename fields for a JSON Lines load. The keys
are column names and the values are event paths. The JSON encoder handles
quotes, backslashes and control characters. A missing field becomes an empty
string. Use `json_fields` on its own. For legacy configurations that set both
`codec` and `codec_format_string`, the format string takes precedence.

```yaml
output.doris:
  fenodes: ["http://localhost:8030"]
  user: "writer"
  password: "${DORIS_PASSWORD}"
  database: "logs"
  table: "events"
  json_fields:
    message: message
    source: log.file.path
  headers:
    format: json
    read_json_by_line: "true"
```

## Delivery

Each worker owns its encoder. With a finite retry limit, the output sends
guaranteed and non-guaranteed events in separate requests. During in-process
retries, failed requests keep their original body and label across workers.
The label combines `label_prefix` and a UUID. It is not persisted across
restarts. A duplicate label is acknowledged only when the job has finished.
Group commit omits the client label, so a lost response can cause duplicates.

An acknowledgement does not guarantee immediate visibility. If you enable
`two_phase_commit`, the output acknowledges a successful pre-commit. An
external coordinator must complete the transaction.

Events that cannot be routed or encoded are counted as dropped. A rejected
load is retried according to Beats policy. Guaranteed events can keep retrying
even with a finite `max_retries`. Fix persistent data errors at the source.
`log_request` logs a summary, and `log_progress_interval` reports per-worker
progress during publishing.

## How to build

```
go build -o filebeat filebeat/filebeat.go
go build -o metricbeat metricbeat/metricbeat.go
go build -o winlogbeat winlogbeat/winlogbeat.go
go build -o packetbeat packetbeat/packetbeat.go
go build -o auditbeat auditbeat/auditbeat.go
go build -o heartbeat heartbeat/heartbeat.go
```

## How to use

See:

- https://doris.apache.org/zh-CN/docs/dev/ecosystem/beats
- https://doris.apache.org/docs/dev/ecosystem/beats
