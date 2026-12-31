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

package org.apache.doris.mysql.protocol;

import org.apache.doris.mysql.MysqlEofPacket;
import org.apache.doris.mysql.MysqlErrPacket;
import org.apache.doris.mysql.MysqlOkPacket;
import org.apache.doris.mysql.MysqlPacket;
import org.apache.doris.qe.QueryState;

/** The packets that tell a MySQL client how its command ended. */
public final class MysqlResponsePackets {
    private MysqlResponsePackets() {
    }

    /** The OK, EOF or ERR packet that {@code state} describes; null if the command needs no response. */
    public static MysqlPacket of(QueryState state) {
        switch (state.getStateType()) {
            case OK:
                return new MysqlOkPacket(state);
            case EOF:
                return new MysqlEofPacket(state);
            case ERR:
                return new MysqlErrPacket(state);
            default:
                return null;
        }
    }
}
