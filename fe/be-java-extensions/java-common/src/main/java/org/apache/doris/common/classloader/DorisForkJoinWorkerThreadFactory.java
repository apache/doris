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

import java.security.AccessController;
import java.security.PrivilegedAction;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinWorkerThread;

/**
 * Keeps the BE's common pool usable by trusted scanner plugins after Java UDF permissions are enabled.
 * JDK 17's default factory switches to innocuous workers when a SecurityManager is installed: those
 * workers cannot install a plugin context classloader and carry an empty inherited permission set.
 * Set the common.threadFactory JVM property before the common pool is initialized.
 */
@SuppressWarnings("removal")
public final class DorisForkJoinWorkerThreadFactory implements ForkJoinPool.ForkJoinWorkerThreadFactory {
    @Override
    public ForkJoinWorkerThread newThread(ForkJoinPool pool) {
        // Only worker construction is privileged. A task still executes with its own protection
        // domain, so user UDF bytecode does not acquire the worker factory's privileges.
        return AccessController.doPrivileged((PrivilegedAction<ForkJoinWorkerThread>) () -> new Worker(pool));
    }

    private static final class Worker extends ForkJoinWorkerThread {
        private Worker(ForkJoinPool pool) {
            super(pool);
            setContextClassLoader(ClassLoader.getSystemClassLoader());
        }
    }
}
