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

/**
 * One fresh external fixture per attempt. Implementations own their physical IDs and session state.
 * Treat the action and model as read-only. Only the runner advances the model after execute succeeds.
 */
interface HistoryTarget<M extends HistoryModel> extends AutoCloseable {
    // Declare checked exceptions so Groovy proxies propagate the original driver error during replay.
    void execute(M before, Map action, HistoryStep step) throws Exception

    void verify(M after, Map action, HistoryStep step) throws Exception
}
