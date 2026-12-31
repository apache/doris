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

import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TMasterOpRequest;

import java.io.IOException;
import java.util.List;

/**
 * What happens on the way of a statement to the client of a connection. Called by the thread that
 * executes the statement, so an implementation needs no synchronization among these methods. The one
 * exception is {@link #fillForwardRequest}, see there.
 */
public interface StatementDelivery {

    /**
     * Called by the connect processor before each statement of a request is executed. The
     * protocol drops what the previous statement of the same request left behind, so that a
     * request delivers only the outcome of its last statement.
     */
    void beforeStatement(ConnectContext ctx);

    /** How a statement's result reaches the client of {@code ctx}'s connection. */
    ResultSender resultSender(ConnectContext ctx);

    /**
     * Called by the executor before a query of the client runs on the backends, once for each
     * attempt. A protocol that cannot deliver a result yet refuses the query here, by throwing:
     * nothing of it has run, not even the deletion of existing files for an OUTFILE.
     */
    default void beforeQuery(ConnectContext ctx) {
    }

    /**
     * Called by the executor when a query of the client runs on the backends and its rows stay
     * there ({@link ResultDelivery#PULLED}). The protocol owns the result from here on and must
     * close it, see {@link BackendResult}. An attempt that fails hands over nothing, so a
     * statement that is retried hands over the result of the attempt that succeeded alone.
     */
    default void acceptBackendResult(ConnectContext ctx, BackendResult result) {
        throw new IllegalStateException("a " + ctx.getConnectType()
                + " connection cannot pull a result from the backends");
    }

    /**
     * Called by {@code PrepareCommand} when a {@link ClientRequest.Kind#PREPARE} request of the client has
     * succeeded. The protocol sends the whole answer here: the id by which the client runs the statement
     * from now on, the names of its parameters and the columns of its result. Not called on the master when
     * it prepares the statement of a forwarded execution again: no client waits for that answer.
     */
    default void onPrepared(ConnectContext ctx, int stmtId, List<String> labels, List<Slot> output)
            throws IOException {
        throw new IllegalStateException("a " + ctx.getConnectType()
                + " connection cannot answer a request to prepare a statement");
    }

    /** The files that the client can send over the connection of {@code ctx}, or null if it cannot send any. */
    default ClientFileSource clientFiles(ConnectContext ctx) {
        return null;
    }

    /**
     * Whether the query being executed, which just failed, may be run again under a new query id
     * without the client noticing. Asked after each failed attempt of
     * {@code StmtExecutor.handleQueryWithRetry}.
     */
    boolean canRetryQuery(ConnectContext ctx);

    /**
     * Adds to the request that forwards a statement to the master what the master needs to
     * know about this connection's client to produce the response the client expects.
     *
     * <p>Not always called by the thread that executes the statement: a session that ends drops its
     * temporary tables, on a follower by forwarding a DROP TABLE for each of them, and it may be a KILL
     * or the timeout checker that ends it.
     */
    void fillForwardRequest(ConnectContext ctx, TMasterOpRequest request);

    /**
     * Called by {@code ConnectProcessor.executeQuery} after the {@code stmtIndex}-th of the
     * {@code stmtCount} statements of one request has been executed, before it is audited. The
     * protocol hands the statement's outcome to its client where the transport needs it (an
     * intermediate MySQL response, the outcome of a statement forwarded to the master) and
     * decides whether the request goes on to the next statement.
     *
     * @return false to stop the request here, with {@code ctx.getState()} set to the reason
     */
    boolean finishStatement(ConnectContext ctx, StmtExecutor executor, int stmtIndex, int stmtCount)
            throws IOException;

    /**
     * Called from {@link ConnectContext#clear()} once the response of a statement has been sent,
     * to drop the protocol state that only belonged to that statement.
     */
    void afterStatement(ConnectContext ctx);
}
