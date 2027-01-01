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

package org.apache.doris.service;

import org.apache.doris.qe.protocol.ClientProtocols;
import org.apache.doris.tls.server.FeServerStarterProvider;
import org.apache.doris.tls.server.OssFeServerStarterProvider;
import org.apache.doris.tls.server.ServerStarter;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Starts a frontend and looks at the client protocols at the moment when its Thrift server is created. As soon as
 * that server listens, requests arrive from other processes.
 */
public class ClientProtocolsStartupTest extends TestWithFeService {
    private static volatile ClientProtocols beforeThrift;

    @TempDir
    static Path services;

    /** The provider of this build, which first looks at the client protocols. */
    public static class LookingProvider extends OssFeServerStarterProvider {
        @Override
        public ServerStarter createThriftServerStarter(ServerSocket listener) throws IOException {
            try {
                beforeThrift = ExecuteEnv.getInstance().getClientProtocols();
            } catch (IllegalStateException e) {
                // They are not set. The test fails for that; an exception here would end this process.
            }
            return super.createThriftServerStarter(listener);
        }
    }

    // The frontend finds the provider as it finds that of a build with TLS: through the class loader of the
    // thread that starts it, which is the one of this thread.
    @Override
    protected void beforeCluster() {
        try {
            Path file = services.resolve("META-INF/services/" + FeServerStarterProvider.class.getName());
            Files.createDirectories(file.getParent());
            Files.writeString(file, LookingProvider.class.getName());
            Thread.currentThread().setContextClassLoader(
                    new URLClassLoader(new URL[] {services.toUri().toURL()}, getClass().getClassLoader()));
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    protected void runBeforeAll() {
        Thread.currentThread().setContextClassLoader(getClass().getClassLoader());
    }

    @Test
    public void testClientProtocolsAreSetBeforeTheThriftServerIsCreated() {
        Assertions.assertNotNull(beforeThrift);
        Assertions.assertSame(ExecuteEnv.getInstance().getClientProtocols(), beforeThrift);
    }
}
