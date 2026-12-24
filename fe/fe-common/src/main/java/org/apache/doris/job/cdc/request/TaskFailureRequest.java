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

package org.apache.doris.job.cdc.request;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

// cdc_client -> FE push: report a hard write failure of a running task immediately,
// so it is failed within seconds instead of waiting out the timeout budget.
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class TaskFailureRequest {
    public static final String SCHEMA_CHANGE_UNSUPPORTED = "[SCHEMA_CHANGE_UNSUPPORTED]";
    public static final String SOURCE_VALUE_UNAVAILABLE = "[SOURCE_VALUE_UNAVAILABLE]";

    public long jobId;
    public long taskId;
    public String reason;

    @Override
    public String toString() {
        return "TaskFailureRequest{"
                + "jobId=" + jobId
                + ", taskId=" + taskId
                + ", reason='" + reason + "'"
                + "}";
    }
}
