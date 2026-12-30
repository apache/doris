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

import org.apache.doris.thrift.TResultSinkType;

/**
 * What a wire protocol can do with the result of a statement. The executor and the planner choose
 * their way by these answers instead of asking which protocol a connection speaks. They are constants
 * of the protocol: the same for each of its connections, whatever the statement, on whatever thread.
 */
public interface ResultTraits {

    /** The result sink a backend must use for a query on this connection. */
    TResultSinkType resultSinkType();

    /**
     * How the rows of a query of the client reach it: relayed by this frontend through the
     * {@link ResultSender}, or left on the backends for the client to pull, in which case the
     * executor says where through {@link StatementDelivery#acceptBackendResult}. The same for
     * every query of the protocol. A query this frontend runs for itself, e.g. for a SHOW with a
     * WHERE clause, does not ask: this frontend always reads its rows.
     */
    ResultDelivery resultDelivery();

    /**
     * Whether a hit in the SQL cache can be answered by replaying the cached rows. The cache keeps
     * them in MySQL wire format, so only a MySQL connection can; a connection of any other protocol
     * re-executes the query and never populates the cache either.
     */
    boolean supportsSqlCacheReplay();

    /**
     * Whether a query forwarded to the master can be answered with the result the master sends
     * back. The master produces it as MySQL wire packets ({@code TMasterOpResult.queryResultBufList}),
     * so only a MySQL connection can replay it; a connection of any other protocol refuses to
     * forward a query instead of answering it with a synthesized empty success. Forwarded
     * statements whose result is a {@code ShowResultSet} or just a status are not affected.
     */
    boolean canReplayForwardedQueryResult();

    /**
     * Whether a query the planner can answer without a backend (a literal, a session variable)
     * may be answered by this frontend, through {@link ResultSender#sendResultSet}, instead of
     * being run on a backend.
     */
    boolean supportsFeSideResult();

    /**
     * Whether a point query on a merge-on-write unique table may take the short circuit:
     * {@code PointQueryExecutor} looks the row up on the backend over a plain rpc and encodes it
     * on this frontend, instead of running a query whose result the backend keeps in a result
     * sink of this connection's {@link #resultSinkType}.
     */
    boolean supportsShortCircuitPointQuery();
}
