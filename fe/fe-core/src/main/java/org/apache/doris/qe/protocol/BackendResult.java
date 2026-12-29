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

import org.apache.doris.analysis.Expr;
import org.apache.doris.common.Status;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.function.Consumer;

/**
 * The result of one query whose rows stay on the backends for the client to pull: where the rows are, and the one
 * way to stop the query or to release what this frontend still holds for it.
 *
 * <p>The executor makes it once the query runs on the backends, and hands it to
 * {@link ProtocolAdapter#acceptBackendResult}. An attempt that fails makes none, so there is never one to take back.
 * The protocol owns it from then on and must close it: as soon as the client has been told where the rows are or,
 * while the backends still {@linkplain #needsFrontend() need this frontend}, once the client can be taken to be done.
 *
 * <p>{@link #cancel} and {@link #close} may be called from any thread, at the same time too, and each takes effect
 * once. The result carries what they need and reads nothing of the session, which moves on without it.
 */
public final class BackendResult implements AutoCloseable {
    /** A part of the rows that the client can pull independently of the other parts. */
    public static final class Part {
        private final TUniqueId resultId;
        private final Backend backend;

        public Part(TUniqueId resultId, Backend backend) {
            this.resultId = resultId;
            this.backend = backend;
        }

        /** What the backend knows the part by. */
        public TUniqueId resultId() {
            return resultId;
        }

        public Backend backend() {
            return backend;
        }
    }

    private final TUniqueId queryId;
    private final List<Part> parts;
    private final List<Expr> outputExprs;
    private final long startTimeMs;
    private final int execTimeoutS;
    private final boolean needsFrontend;
    // Both are guarded by this, and dropped by close(): a protocol may keep the result for the answer it gives long
    // after the query was released, and must not keep the query's executor, plan and coordinator with it.
    private Consumer<Status> canceller;
    private Runnable releaser;
    private boolean cancelled;

    /**
     * @param canceller stops the query through its coordinator
     * @param releaser releases what this frontend holds for the query
     */
    public BackendResult(TUniqueId queryId, List<Part> parts, List<Expr> outputExprs, long startTimeMs,
            int execTimeoutS, boolean needsFrontend, Consumer<Status> canceller, Runnable releaser) {
        this.queryId = queryId;
        this.parts = ImmutableList.copyOf(parts);
        this.outputExprs = ImmutableList.copyOf(outputExprs);
        this.startTimeMs = startTimeMs;
        this.execTimeoutS = execTimeoutS;
        this.needsFrontend = needsFrontend;
        this.canceller = canceller;
        this.releaser = releaser;
    }

    public TUniqueId queryId() {
        return queryId;
    }

    public List<Part> parts() {
        return parts;
    }

    /** The expressions of the result's columns. */
    public List<Expr> outputExprs() {
        return outputExprs;
    }

    /** When the query started, by the wall clock. */
    public long startTimeMs() {
        return startTimeMs;
    }

    /** The execution timeout the query runs with. */
    public int execTimeoutS() {
        return execTimeoutS;
    }

    /**
     * Whether the backends come back to this frontend while they produce the rows: a scan in batch mode fetches its
     * splits from the scan nodes of the query's coordinator. Closing such a result early fails the query with
     * "Split source X is released". Any other result can be closed as soon as the client knows where its rows are.
     */
    public boolean needsFrontend() {
        return needsFrontend;
    }

    /** Whether {@link #close} has yet to be called. */
    public synchronized boolean isOpen() {
        return releaser != null;
    }

    /**
     * Stops the query on its backends, because nobody will pull the rows; the result still has to be closed. Goes
     * through the query's coordinator while the result is open. Once it is closed, and when the coordinator fails,
     * the backends are told directly, along the route that {@link RemoteResultCancellation} keeps, and their answers
     * are not awaited. The route is dropped in any case.
     */
    public void cancel(Status reason) {
        Consumer<Status> coordinator;
        synchronized (this) {
            if (cancelled) {
                return;
            }
            cancelled = true;
            coordinator = canceller;
        }
        boolean stopped = false;
        try {
            if (coordinator != null) {
                coordinator.accept(reason);
                stopped = true;
            }
        } finally {
            if (stopped) {
                RemoteResultCancellation.INSTANCE.unregister(this);
            } else {
                RemoteResultCancellation.INSTANCE.cancel(this, reason);
            }
        }
    }

    /** Releases what this frontend holds for the query; the rows stay on the backends. */
    @Override
    public void close() {
        Runnable release;
        synchronized (this) {
            release = releaser;
            releaser = null;
            canceller = null;
        }
        if (release != null) {
            release.run();
        }
    }
}
