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

package org.apache.doris.cdcclient.utils;

public final class PostgresNumericUtils {
    private static final int SCALE_SIGN_BIT = 1 << 10;
    private static final int SCALE_MODULUS = SCALE_SIGN_BIT << 1;

    private PostgresNumericUtils() {}

    /**
     * Decodes column scale metadata exposed as an unsigned eleven-bit value, e.g. 2046 to -2. Valid
     * nonnegative declared scales (0 to 1000) and already decoded negative scales are unchanged. Do
     * not apply this to a value's BigDecimal.scale(), which can exceed the declared-scale limit.
     */
    public static int normalizeScale(int scale) {
        return scale >= SCALE_SIGN_BIT && scale < SCALE_MODULUS ? scale - SCALE_MODULUS : scale;
    }
}
