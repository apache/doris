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

package org.apache.doris;

import org.apache.doris.arrowflight.FlightSqlClientProtocol;
import org.apache.doris.mysql.MysqlClientProtocol;
import org.apache.doris.qe.protocol.ClientProtocols;
import org.apache.doris.service.FrontendBootstrap;

import java.util.List;

/**
 * The main class of the frontend. It names the client protocols, in the order in which their servers start, and leaves
 * everything else to {@link FrontendBootstrap}.
 */
public class DorisFE {
    public static void main(String[] args) {
        FrontendBootstrap.start(args, new ClientProtocols(
                List.of(new MysqlClientProtocol(), new FlightSqlClientProtocol()),
                // The master returns the result of a forwarded statement in MySQL packets, also for a client of
                // Arrow Flight SQL.
                MysqlClientProtocol::newForwardReplay));
    }
}
