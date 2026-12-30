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

import org.apache.doris.qe.help.HelpModule;
import org.apache.doris.qe.protocol.ClientProtocol;
import org.apache.doris.qe.protocol.ClientProtocols;
import org.apache.doris.tls.server.FeServerStarterFactory;
import org.apache.doris.tls.server.ServerStarter;

import com.google.common.collect.Lists;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;

/**
 * The servers that clients connect to, one for each client protocol that has a port. They start in the order of the
 * protocols and stop in the reverse order.
 */
public class QeService {
    private static final Logger LOG = LogManager.getLogger(QeService.class);

    private final List<ServerStarter> servers = new ArrayList<>();

    public QeService(ClientProtocols protocols, ConnectScheduler scheduler) {
        for (ClientProtocol protocol : protocols.all()) {
            if (protocol.port() != -1) {
                servers.add(FeServerStarterFactory.createClientServerStarter(protocol, scheduler));
            }
        }
    }

    public void start() throws Exception {
        // Set up help module
        try {
            HelpModule.getInstance().setUpModule(HelpModule.HELP_ZIP_FILE_NAME);
        } catch (Exception e) {
            LOG.warn("Help module failed. ignore it.", e);
            // TODO: ignore the help module failure temporarily.
            // We should fix it in the future.
        }

        for (ServerStarter server : servers) {
            server.start();
        }
        LOG.info("QE service start.");
    }

    public void stop() {
        for (ServerStarter server : Lists.reverse(servers)) {
            try {
                server.stop();
            } catch (Exception e) {
                LOG.warn("stop client protocol server failed", e);
            }
        }
    }
}
