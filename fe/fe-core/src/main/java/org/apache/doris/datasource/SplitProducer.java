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

package org.apache.doris.datasource;

import org.apache.doris.common.UserException;
import org.apache.doris.common.util.FairTaskExecutor;
import org.apache.doris.spi.Split;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TScanRangeLocations;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Serially advances one producer batch per task, yielding the shared executor when a BE queue is
 * full. Each producer retains at most one assigned batch and resumes when a consumer frees space.
 */
public class SplitProducer implements Runnable, Closeable {
    private static final Logger LOG = LogManager.getLogger(SplitProducer.class);
    private static final int INITIAL_BATCH_CAPACITY = 128;

    /** Allocate for actual work without eagerly reserving an arbitrarily large configured maximum. */
    public static List<Split> newBatch(int batchSize) {
        return new ArrayList<>(Math.min(batchSize, INITIAL_BATCH_CAPACITY));
    }

    public interface BatchSource extends Closeable {
        List<Split> getNextBatch() throws Exception;

        default CompletableFuture<Void> isBlocked() {
            return null;
        }

        @Override
        default void close() throws IOException {
        }
    }

    private final SplitAssignment assignment;
    private final Executor executor;
    private final Executor cleanupExecutor;
    private BatchSource source;
    private Consumer<Exception> completion;
    private Function<Throwable, UserException> failureMapper;
    private final Runnable resume = this::schedule;
    private final Runnable taskSpaceAvailable = this::submit;

    private enum State {
        IDLE, QUEUED, RUNNING, CLOSING, CLOSED
    }

    private final Object scheduleLock = new Object();
    private State state = State.IDLE;
    private boolean wakeupRequested;
    private boolean registered;
    private volatile boolean cancelled;
    private Iterator<Map.Entry<Backend, Collection<Split>>> pending = Collections.emptyIterator();
    private Backend pendingBackend;
    private Deque<TScanRangeLocations> pendingRanges;
    private CompletableFuture<Void> waitingForSource;
    private AtomicReference<SplitProducer> sourceWakeup;
    private boolean exhausted;

    public SplitProducer(SplitAssignment assignment, Executor executor, BatchSource source,
            Consumer<Exception> completion) {
        this(assignment, executor, source, completion, SplitTaskCleanup.executor());
    }

    public SplitProducer(SplitAssignment assignment, Executor executor, BatchSource source,
            Consumer<Exception> completion, Function<Throwable, UserException> failureMapper) {
        this(assignment, executor, source, completion, SplitTaskCleanup.executor(), failureMapper);
    }

    SplitProducer(SplitAssignment assignment, Executor executor, BatchSource source,
            Consumer<Exception> completion, Executor cleanupExecutor) {
        this(assignment, executor, source, completion, cleanupExecutor,
                failure -> new UserException(failure.getMessage(), failure));
    }

    private SplitProducer(SplitAssignment assignment, Executor executor, BatchSource source,
            Consumer<Exception> completion, Executor cleanupExecutor,
            Function<Throwable, UserException> failureMapper) {
        this.assignment = assignment;
        this.executor = executor;
        this.source = source;
        this.completion = completion;
        this.cleanupExecutor = cleanupExecutor;
        this.failureMapper = failureMapper;
    }

    public void start() {
        synchronized (scheduleLock) {
            registered = assignment.addProducer(this);
        }
        if (registered) {
            schedule();
        } else {
            close();
        }
    }

    private void schedule() {
        synchronized (scheduleLock) {
            if (state == State.CLOSING || state == State.CLOSED) {
                return;
            }
            wakeupRequested = true;
            if (state != State.IDLE) {
                return;
            }
            state = State.QUEUED;
        }
        submit();
    }

    private void submit() {
        synchronized (scheduleLock) {
            if (state != State.QUEUED) {
                return;
            }
        }
        try {
            if (executor instanceof FairTaskExecutor.Group) {
                ((FairTaskExecutor.Group) executor).tryExecuteContinuation(this,
                        this::admissionFailed, taskSpaceAvailable);
            } else {
                executor.execute(this);
            }
            if (cancelled) {
                removeAdmission();
            }
        } catch (RuntimeException e) {
            admissionFailed(e);
        }
    }

    private void admissionFailed(Throwable failure) {
        synchronized (scheduleLock) {
            if (state != State.QUEUED) {
                return;
            }
            state = State.CLOSING;
        }
        Exception error = reportFailure(failure);
        cleanupExecutor.execute(() -> finish(error));
    }

    private void removeAdmission() {
        if (executor instanceof FairTaskExecutor.Group) {
            FairTaskExecutor.Group group = (FairTaskExecutor.Group) executor;
            group.removeSpaceListener(taskSpaceAvailable);
            group.remove(this);
        } else if (executor instanceof ThreadPoolExecutor) {
            ((ThreadPoolExecutor) executor).remove(this);
        }
    }

    @Override
    public void run() {
        synchronized (scheduleLock) {
            if (state != State.QUEUED) {
                return;
            }
            state = State.RUNNING;
            wakeupRequested = false;
        }
        boolean more = false;
        Throwable failure = null;
        try {
            more = produceBatch();
        } catch (Throwable e) {
            failure = e;
        }
        boolean closing;
        boolean resubmit;
        synchronized (scheduleLock) {
            closing = cancelled || !assignment.needMoreSplit() || exhausted || failure != null;
            resubmit = !closing && (more || wakeupRequested);
            state = closing ? State.CLOSING : resubmit ? State.QUEUED : State.IDLE;
        }
        if (closing) {
            finish(reportFailure(failure));
        } else if (resubmit) {
            submit();
        }
    }

    private boolean produceBatch() throws Exception {
        if (cancelled || !assignment.needMoreSplit()) {
            return false;
        }
        if (pendingRanges == null && !pending.hasNext()) {
            if (awaitSource()) {
                return false;
            }
            List<Split> batch = source.getNextBatch();
            if (batch.isEmpty()) {
                // A dependency, including one completed during the read, means retry rather than EOF.
                if (source.isBlocked() != null) {
                    return !awaitSource();
                }
                exhausted = true;
                return false;
            }
            if (cancelled || !assignment.needMoreSplit()) {
                return false;
            }
            pending = assignment.assignBatch(batch).asMap().entrySet().iterator();
        }
        while (!cancelled && assignment.needMoreSplit()) {
            if (pendingRanges == null) {
                if (!pending.hasNext()) {
                    return true;
                }
                Map.Entry<Backend, Collection<Split>> entry = pending.next();
                pendingBackend = entry.getKey();
                pendingRanges = assignment.createScanRanges(pendingBackend, entry.getValue());
            }
            if (!assignment.offerBatch(pendingBackend, pendingRanges, resume)) {
                return false;
            }
            pendingRanges = null;
        }
        return false;
    }

    private boolean awaitSource() {
        CompletableFuture<Void> dependency = source.isBlocked();
        if (dependency == null) {
            return false;
        }
        if (dependency.isDone()) {
            dependency.join();
            return false;
        }
        if (waitingForSource != dependency) {
            if (sourceWakeup != null) {
                sourceWakeup.set(null);
            }
            waitingForSource = dependency;
            AtomicReference<SplitProducer> wakeup = new AtomicReference<>(this);
            sourceWakeup = wakeup;
            dependency.whenComplete((unused, error) -> {
                SplitProducer producer = wakeup.getAndSet(null);
                if (producer != null) {
                    producer.schedule();
                }
            });
        }
        return true;
    }

    private Exception reportFailure(Throwable failure) {
        if (failure == null || cancelled || assignment.isStop()) {
            return null;
        }
        // Wake the query and stop peers before potentially blocking source closure.
        UserException error = failureMapper.apply(failure);
        assignment.setException(error);
        return error;
    }

    private void finish(Exception failure) {
        removeAdmission();
        assignment.removeQueueSpaceListener(pendingBackend, resume);
        pending = Collections.emptyIterator();
        pendingRanges = null;
        pendingBackend = null;
        waitingForSource = null;
        if (sourceWakeup != null) {
            sourceWakeup.set(null);
            sourceWakeup = null;
        }
        try {
            source.close();
        } catch (Throwable e) {
            if (failure != null) {
                failure.addSuppressed(e);
            } else if (!cancelled && !assignment.isStop()) {
                failure = reportFailure(e);
            } else {
                LOG.warn("Failed to close stopped split producer source", e);
            }
        } finally {
            source = null;
        }
        try {
            completion.accept(failure);
        } catch (Throwable e) {
            assignment.setException(new UserException(e.getMessage(), e));
        } finally {
            completion = null;
            failureMapper = null;
            synchronized (scheduleLock) {
                state = State.CLOSED;
            }
            if (registered) {
                assignment.producerFinished(this);
            }
        }
    }

    @Override
    public void close() {
        synchronized (scheduleLock) {
            cancelled = true;
            if (state == State.RUNNING || state == State.CLOSING || state == State.CLOSED) {
                return;
            }
            state = State.CLOSING;
        }
        removeAdmission();
        cleanupExecutor.execute(() -> finish(null));
    }
}
