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

# Stateful regression tests for external connectors

The runner owns the order of operations. A connector supplies two independent
implementations. Its model is in memory and has no external dependencies. Its
target performs real operations and checks external observations against the
model. [HistoryRunnerTest](src/test/groovy/org/apache/doris/regression/stateful/HistoryRunnerTest.groovy)
has a minimal counter and stack example. See the [Paimon histories](../suites/external_table_p0/paimon/stateful/README.md)
for a SQL example.

## Add a connector

1. Implement `HistoryModel`. Validate connector-specific `table` options in the
   constructor. Return a stable operation list from `operations()`. Use `accepts(op, options)`
   for state-dependent eligibility. Check phase defaults and per-operation overrides
   in `validateOptions`. Use `generate` to materialize every random choice
   as JSON using the supplied RNG. Reject unknown keys, unsafe identifiers and
   invalid transitions with `IllegalArgumentException` in `apply`. Never modify
   the input action, read the target or run SQL in the model.
2. Implement `HistoryTarget<M>` or provide Groovy closures for its methods.
   Open a fresh, isolated fixture for each attempt. In `execute`, issue the action
   once, retaining physical metadata or copies of pre-change values as needed.
   If a selector depends on physical metadata, store the equivalent concrete
   action in `step.resolved[step.index]` before executing it. The runner uses
   this action for failure replay and reduction. It must have the same logical
   effect and be valid input to the model.
   The runner advances the model only after success. In `verify`, read the
   target and compare with the updated model. Set `step.stage` before distinct
   assertions and record completed paths with `step.cover(label)`. Throw on
   mismatch. Implement `close` for success and failure. The factory owns
   cleanup if opening fails.
3. Register the two factories in a connector suite. Keep session setup, external
   dependencies and teardown there. No connector registry or changes to the
   runner are needed.

```groovy
def runner = new HistoryRunner({ options -> new MyModel(options) },
                               { options -> new MyTarget(options) },
                               { message -> logger.info(message.toString()) })
def plans = runner.load(file)
runner.run(plans, 4)
```

## Configuration and replay

The input is an object or a nonempty array. Every object contains a connector
`table` map, integer `seed`, nonempty `actions` list and optionally `random`.
The runner reads only `op` from an action. Other fields belong to the connector.
`random` is one phase or an ordered list of phases sharing the model and random
source. Each phase has positive `steps`, operation `weights` and optional connector
`options`. A weight is an integer (0 to 10000) or an object with a `weight` and
operation-specific overrides. The runner validates defaults and overrides even
if the operation is never drawn, then passes their shallow merge to `accepts` and `generate`.
Total length is limited to 500 per history.
The runner expands and validates the entire file before opening a target.

The log contains steps, coverage of successful transitions and connector labels,
and the expanded prefix for a failing step. Save the JSON after `HISTORY_REPLAY`
as the next input. Reduction removes contiguous chunks before the final step and
skips invalid candidates. It requires the same final check, exception type and
throw site, plus matching messages for non-assertion errors. The retry budget is
0–50. `HISTORY_REDUCED` is a candidate for investigation, with no guarantee of
minimality. The original exception is rethrown even if a shorter history passes.
