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

package org.apache.doris.tls.server;

import org.apache.doris.qe.ConnectScheduler;
import org.apache.doris.qe.protocol.ClientProtocol;

import java.io.IOException;
import java.net.ServerSocket;

// FE startup splits at the starter provider boundary. OSS and TLS-enabled builds
// return different protocol starters while FrontendBootstrap and QeService keep a stable
// startup flow.
public interface FeServerStarterProvider {
    ServerStarter createThriftServerStarter(int port);

    /** Mock FEs supply a bound listener. Providers with their own transport bind at startup as usual. */
    default ServerStarter createThriftServerStarter(ServerSocket listener) throws IOException {
        int port = listener.getLocalPort();
        listener.close();
        return createThriftServerStarter(port);
    }

    /**
     * Creates the server of a client protocol. What {@link ClientProtocol#createServer} returns has no TLS, so a
     * provider with TLS creates a server of its own for a protocol that uses it.
     */
    ServerStarter createClientServerStarter(ClientProtocol protocol, ConnectScheduler scheduler);
}
