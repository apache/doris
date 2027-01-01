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

package org.apache.doris.qe.protocol;

import org.apache.doris.qe.ConnectContext.ConnectType;
import org.apache.doris.qe.ConnectScheduler;
import org.apache.doris.tls.server.ServerStarter;

/**
 * A protocol that clients speak to the frontend, as the code that starts the frontend sees it. The main class creates
 * the object before the configuration is loaded and logging is set up, so creating it must not use either.
 */
public interface ClientProtocol {

    ConnectType type();

    /** The configured port, or -1 when the protocol is switched off. */
    int port();

    /** Creates the server on {@link #port()}, which listens once {@link ServerStarter#start()} is called. */
    ServerStarter createServer(ConnectScheduler scheduler);
}
