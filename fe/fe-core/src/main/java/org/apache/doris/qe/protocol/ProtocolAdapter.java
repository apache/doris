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
import org.apache.doris.qe.ConnectContext.ConnectType;

/**
 * The wire-protocol half of a connection.
 *
 * <p>A {@link ConnectContext} is the session: user, catalog and database, session variables,
 * transaction, prepared statements, the statement being executed. Everything only one wire
 * protocol knows about lives behind this interface instead: the MySQL channel and the negotiated
 * capabilities, or the Arrow Flight SQL result cache and the result left on the backends. A
 * context is bound to exactly one adapter when it is created and keeps it for its whole life.
 *
 * <p>The methods are grouped by the thread that calls them: {@link ResultTraits} are constants,
 * {@link StatementDelivery} belongs to the thread that executes a statement, and
 * {@link ConnectionControl} can be called by any thread.
 *
 * <p>Implementations: {@code MysqlProtocolAdapter} (a MySQL client, and a proxy context replaying a
 * forwarded statement on the master), {@code FlightProtocolAdapter} (an Arrow Flight SQL session)
 * and {@link InternalProtocolAdapter} (a session of this frontend itself, without a client).
 */
public interface ProtocolAdapter extends ResultTraits, StatementDelivery, ConnectionControl {

    ConnectType type();
}
