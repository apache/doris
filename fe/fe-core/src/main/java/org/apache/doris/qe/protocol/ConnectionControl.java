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

import org.apache.doris.qe.ConnectContext;

/**
 * What concerns the connection rather than a statement on it. Called by any thread, while the
 * connection may be executing a statement on another one: KILL, the timeout checker, the connection
 * pool, a client that hangs up. An implementation must not wait for that statement.
 */
public interface ConnectionControl {

    /**
     * The client address, as shown in the Host column of SHOW PROCESSLIST and as client_ip in the
     * audit log.
     */
    String remoteHostPortString(ConnectContext ctx);

    /**
     * The name by which the client's requests ask for this session, or null when they need none
     * because they arrive on the connection itself, as MySQL's do. For Arrow Flight SQL it is the
     * bearer token. The connection pool finds the session by it for as long as the session is in the
     * pool. It never changes, and it can be a credential: do not log it.
     */
    default String sessionKey() {
        return null;
    }

    /**
     * Called by the timeout checker, on its own thread, for a connection that runs no command and
     * has not been idle for so long that it is closed. The protocol releases what it has kept
     * for the client for too long; the session lives on.
     */
    default void onIdle(ConnectContext ctx, long nowMs) {
    }

    /**
     * Releases what the protocol still holds for the session when the connection leaves the pool
     * ({@code ConnectPoolMgr.unregisterConnection}, where every teardown path of a connection
     * meets): for Arrow Flight SQL the channel-cached results and a query the backends still need
     * this frontend for, nothing for MySQL, whose channel {@link #closeConnection} closes. Must be
     * idempotent, and must not depend on the connection being in the pool.
     */
    void releaseSession(ConnectContext ctx);

    /** Tears down the transport side of the connection. Must be idempotent. */
    void closeConnection(ConnectContext ctx);
}
