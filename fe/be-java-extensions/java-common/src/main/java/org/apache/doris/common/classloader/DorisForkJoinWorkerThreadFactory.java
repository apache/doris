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

package org.apache.doris.common.classloader;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.security.AccessController;
import java.security.PrivilegedAction;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.ThreadLocalRandom;

/** Keeps trusted scanner permissions and the JDK 17 common pool's thread-local cleanup. */
@SuppressWarnings("removal")
public final class DorisForkJoinWorkerThreadFactory implements ForkJoinPool.ForkJoinWorkerThreadFactory {
    private static final Field WORK_QUEUE;
    private static final Field QUEUE_CONFIG;
    private static final Method ERASE_THREAD_LOCALS;
    private static final int INNOCUOUS;

    static {
        try {
            WORK_QUEUE = accessible(ForkJoinWorkerThread.class.getDeclaredField("workQueue"));
            QUEUE_CONFIG = accessible(WORK_QUEUE.getType().getDeclaredField("config"));
            INNOCUOUS = accessible(ForkJoinPool.class.getDeclaredField("INNOCUOUS")).getInt(null);
            ERASE_THREAD_LOCALS = ThreadLocalRandom.class.getDeclaredMethod("eraseThreadLocals", Thread.class);
            ERASE_THREAD_LOCALS.setAccessible(true);
        } catch (ReflectiveOperationException | RuntimeException e) {
            throw new IllegalStateException("Java UDF common-pool workers require JDK 17 and "
                    + "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED at BE startup", e);
        }
    }

    private static Field accessible(Field field) {
        field.setAccessible(true);
        return field;
    }

    @Override
    public ForkJoinWorkerThread newThread(ForkJoinPool pool) {
        // Only construction is privileged. User tasks still execute with their own domains.
        return AccessController.doPrivileged((PrivilegedAction<ForkJoinWorkerThread>) () -> new Worker(pool));
    }

    private static final class Worker extends ForkJoinWorkerThread {
        private Worker(ForkJoinPool pool) {
            super(pool);
            setContextClassLoader(ClassLoader.getSystemClassLoader());
        }

        @Override
        protected void onStart() {
            super.onStart();
            try {
                ERASE_THREAD_LOCALS.invoke(null, this);
                Object queue = WORK_QUEUE.get(this);
                // registerWorker has already run, so setting this bit now enables the stock
                // topLevelExec cleanup without initializeInnocuous replacing our trusted ACC
                // with an empty one. For example, a UDF's ThreadLocal must not survive into the
                // next scanner batch. Keep TCCL mutable for the scanner's context guard.
                QUEUE_CONFIG.setInt(queue, QUEUE_CONFIG.getInt(queue) | INNOCUOUS);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException("Cannot initialize Java UDF common-pool cleanup", e);
            }
        }
    }
}
