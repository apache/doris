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

package org.apache.doris.qe;

import org.apache.doris.analysis.SetVar;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.common.DdlException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

class NumericOptionBoundaryTest {
    @Test
    void operatorMemoryUsesNonnegativeWireValues() throws DdlException {
        SessionVariable session = new SessionVariable();
        String name = SessionVariable.MINIMUM_OPERATOR_MEMORY_REQUIRED_KB;
        // 2 GiB is the first KiB value whose byte count overflows a signed 32-bit int.
        VariableMgr.setVar(session, new SetVar(name, new StringLiteral("2097152")));
        Assertions.assertEquals(2097152, session.toThrift().getMinimumOperatorMemoryRequiredKb());
        VariableMgr.setVar(session, new SetVar(name, new StringLiteral("0")));
        Assertions.assertThrows(DdlException.class,
                () -> VariableMgr.setVar(session, new SetVar(name, new StringLiteral("-1"))));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> session.setForwardedSessionVariables(Map.of(name, "-1")));
        Assertions.assertEquals(0, session.toThrift().getMinimumOperatorMemoryRequiredKb());
    }
}
