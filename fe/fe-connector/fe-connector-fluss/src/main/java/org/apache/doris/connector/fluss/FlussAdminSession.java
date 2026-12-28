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

package org.apache.doris.connector.fluss;

import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.admin.Admin;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

/** One connection per catalog. Statement-scoped admin operations borrow it for the duration of a call. */
final class FlussAdminSession implements AutoCloseable {
    private static final Logger LOG = LogManager.getLogger(FlussAdminSession.class);

    private final Connection connection;
    // Never queue retries behind a blocked SDK call or keep a thread for an idle catalog.
    private final ThreadPoolExecutor retries = new ThreadPoolExecutor(0, 4, 5, TimeUnit.SECONDS,
            new SynchronousQueue<>(), task -> {
                Thread thread = new Thread(task, "fluss-offset-retry");
                thread.setContextClassLoader(FlussAdminSession.class.getClassLoader());
                thread.setDaemon(true);
                return thread;
            });
    // Bind before opening the connection so cleanup needs no new callback on an exhausted JVM.
    private final AutoCloseable releaseOnExit = this::release;
    private Admin admin;
    private boolean closed;
    private int active;

    FlussAdminSession(Supplier<Connection> open) {
        // Allocate the session and its retry pool before starting any Fluss I/O threads.
        this.connection = open.get();
    }

    <T> Future<T> retry(Callable<T> action) {
        return retries.submit(action);
    }

    <T> T call(Function<Admin, T> action) {
        synchronized (this) {
            if (closed) {
                throw new DorisConnectorException("Fluss catalog is already closed");
            }
            if (admin == null) {
                admin = connection.getAdmin();
            }
            active++;
        }
        try {
            return action.apply(admin);
        } finally {
            try {
                release();
            } catch (Exception e) {
                LOG.warn("Failed to release a retired Fluss admin", e);
            }
        }
    }

    @Override
    public void close() throws Exception {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            // Count disconnect itself as an active user so the admin outlives its callbacks.
            active++;
        }
        // Disconnect even when a caller is stuck joining an SDK promise. Its failure callback
        // needs the admin refresh executor, so only the last borrower may stop a busy admin.
        try (releaseOnExit; connection) {
            retries.shutdown();
        }
    }

    private void release() throws Exception {
        synchronized (this) {
            if (--active != 0 || !closed || admin == null) {
                return;
            }
        }
        // Fluss 1.0 does not close the cached admin. Preserve cancellation if the last borrower
        // was interrupted and cleanup consumes its interrupt.
        boolean interrupted = Thread.interrupted();
        try {
            admin.close();
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
