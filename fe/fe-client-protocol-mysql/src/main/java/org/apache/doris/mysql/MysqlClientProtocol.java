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

package org.apache.doris.mysql;

import org.apache.doris.common.Config;
import org.apache.doris.mysql.protocol.MysqlConnectProcessor;
import org.apache.doris.mysql.protocol.MysqlProtocolAdapter;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectContext.ConnectType;
import org.apache.doris.qe.ConnectProcessor;
import org.apache.doris.qe.ConnectScheduler;
import org.apache.doris.qe.protocol.ClientProtocol;
import org.apache.doris.tls.server.ServerStarter;

/** The MySQL protocol, on {@code query_port}. */
public class MysqlClientProtocol implements ClientProtocol {
    /**
     * On the master, a processor for a statement that another frontend forwarded. Its channel collects the packets of
     * the result, so that they can be handed back to the frontend the client is connected to.
     */
    public static ConnectProcessor newForwardReplay(String sessionId) {
        return new MysqlConnectProcessor(
                ConnectContext.forProxy(new MysqlProtocolAdapter(new ProxyMysqlChannel()), sessionId));
    }

    @Override
    public ConnectType type() {
        return ConnectType.MYSQL;
    }

    @Override
    public int port() {
        return Config.query_port;
    }

    @Override
    public ServerStarter createServer(ConnectScheduler scheduler) {
        MysqlServer server = new MysqlServer(port(), scheduler);
        return new ServerStarter() {
            @Override
            public void start() {
                if (!server.start()) {
                    throw new IllegalStateException("mysql server start failed");
                }
            }

            @Override
            public void stop() {
                server.stop();
            }
        };
    }
}
