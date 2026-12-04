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

package org.apache.doris.cloud.rpc;

import java.util.function.Supplier;

/** Scoped budget for foreground internal reads, including planning locks and authoritative version RPCs. */
public final class VersionReadDeadline {
    private static final ThreadLocal<Long> READ_DEADLINE = new ThreadLocal<>();

    private VersionReadDeadline() {
    }

    /** The deadline also reaches version RPCs made while planning an internal SQL read. */
    public static <T> T withReadDeadline(long deadlineMillis, Supplier<T> action) {
        Long previous = READ_DEADLINE.get();
        READ_DEADLINE.set(previous == null ? deadlineMillis : Math.min(previous, deadlineMillis));
        try {
            return action.get();
        } finally {
            if (previous == null) {
                READ_DEADLINE.remove();
            } else {
                READ_DEADLINE.set(previous);
            }
        }
    }

    public static long currentReadDeadline() {
        Long deadline = READ_DEADLINE.get();
        return deadline == null ? Long.MAX_VALUE : deadline;
    }
}
