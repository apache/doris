// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.regression.stateful

/** Set stage before each distinct check so reduction cannot substitute another failing check. */
class HistoryStep {
    int index = -1
    String stage = 'open'
    final List<String> labels = []

    // Preserve physical choices such as partitions selected by file count in the failure prefix.
    final Map<Integer, Map> resolved = [:]

    /** Only committed to coverage after the whole step succeeds on the original run. */
    void cover(String label) { labels.add(label) }
}
