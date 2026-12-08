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

# TIMESTAMPTZ AUTO PARTITION compatibility policy

AUTO PARTITION has very limited use in released Doris versions, according to the
author's assessment for this change. This change therefore does not preserve
compatibility with the previous AUTO PARTITION behavior. It provides no legacy
mode and does not migrate existing partition metadata or data.

## Current rules

- TIMESTAMPTZ AUTO RANGE with `date_trunc` uses complete UTC intervals. For example,
  `2024-01-04 20:00:00+00:00` belongs to `[2024-01-04 00:00:00+00:00,
  2024-01-05 00:00:00+00:00)` for a daily partition, in every session time zone.
- BE sends the UTC floor through the existing `partitionValues` request field.
  FE reuses a partition only when its range equals the complete requested interval.
- FE does not split a UTC interval around old or manually specified boundaries.
  A partial overlap fails with the normal partition-range overlap error.
- New TIMESTAMPTZ AUTO LIST names use the typed UTC value. See the
  [name lookup guide](timestamptz-auto-partition-name.md) for string-function limits.
- Ordinary SQL `date_trunc`, timestamp-to-string conversion, and
  `AUTO_PARTITION_NAME` keep their current semantics.

## Upgrade scope

Stop writes to affected TIMESTAMPTZ AUTO PARTITION tables before upgrading. Existing
tables with the previous partition layout are outside this change's compatibility
contract. Recreate affected tables with the new UTC rules and reload authoritative
data before resuming writes. This change does not repair rows written by an older
version. It provides no automatic data conversion or rollback procedure.

Use the standard rolling upgrade order: disable replica repair and balancing,
upgrade every BE, then upgrade FE Observer/Follower nodes and finally the FE Master.
Re-enable replica repair and balancing after the upgrade. Keep affected writes
stopped until the cluster upgrade and table preparation are complete. This also
applies to an external cluster that writes through a remote table sink.

The request keeps its existing Thrift field layout. This does not promise matching
AUTO PARTITION behavior between old and new executables. No `be_exec_version`
change is required to select the new behavior.

Regression coverage:
`regression-test/suites/datatype_p0/timestamptz/test_timestamptz_auto_partition_timezone.groovy`.
