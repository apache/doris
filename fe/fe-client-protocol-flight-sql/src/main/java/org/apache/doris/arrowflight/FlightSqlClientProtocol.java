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

package org.apache.doris.arrowflight;

import org.apache.doris.common.Config;
import org.apache.doris.qe.ConnectContext.ConnectType;
import org.apache.doris.qe.ConnectScheduler;
import org.apache.doris.qe.protocol.ClientProtocol;
import org.apache.doris.tls.server.ServerStarter;

/** Arrow Flight SQL, on {@code arrow_flight_sql_port}. */
public class FlightSqlClientProtocol implements ClientProtocol {
    @Override
    public ConnectType type() {
        return ConnectType.ARROW_FLIGHT_SQL;
    }

    @Override
    public int port() {
        return Config.arrow_flight_sql_port;
    }

    @Override
    public ServerStarter createServer(ConnectScheduler scheduler) {
        return new ServerStarter() {
            private DorisFlightSqlService server;

            @Override
            public void start() {
                server = new DorisFlightSqlService(port(), scheduler);
                if (!server.start()) {
                    throw new IllegalStateException("arrow flight sql server start failed");
                }
            }

            @Override
            public void stop() {
                if (server != null) {
                    server.stop();
                }
            }
        };
    }
}
