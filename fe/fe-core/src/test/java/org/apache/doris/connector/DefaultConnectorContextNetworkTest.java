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

package org.apache.doris.connector;

import org.apache.doris.cloud.security.SecurityChecker;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.S3Util;
import org.apache.doris.nereids.trees.plans.commands.CreateStageCommand;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class DefaultConnectorContextNetworkTest {
    @AfterEach
    void tearDown() {
        SecurityChecker.setInstanceForTest(null);
    }

    @Test
    void authenticatedOperationsKeepTheNetworkHookUntilTheOuterTaskReturns() throws Exception {
        RecordingChecker checker = new RecordingChecker();
        SecurityChecker.setInstanceForTest(checker);
        DefaultConnectorContext context = new DefaultConnectorContext("test", 1L);
        context.executeAuthenticated(() -> {
            Assertions.assertTrue(checker.active, "a lazy SDK call must execute under the network hook");
            context.executeAuthenticated(() -> {
                context.getHttpSecurityHook().beforeRequest("http://catalog.example.com");
                try {
                    Assertions.assertTrue(checker.active);
                } finally {
                    context.getHttpSecurityHook().afterRequest();
                }
                Assertions.assertTrue(checker.active, "nested HTTP cleanup must not remove the outer hook");
                return null;
            });
            Assertions.assertTrue(checker.active);
            return null;
        });
        Assertions.assertFalse(checker.active);
        Assertions.assertEquals(List.of("start", "stop"), checker.events);
    }

    @Test
    void whitelistRejectionBeforeHookAcquisitionKeepsItsCallerProtected() throws Exception {
        RecordingChecker checker = new RecordingChecker();
        SecurityChecker.setInstanceForTest(checker);
        DefaultConnectorContext context = new DefaultConnectorContext("test", 1L);
        String[] original = Config.s3_load_endpoint_white_list;
        Config.s3_load_endpoint_white_list = new String[] {"allowed.example.com"};
        try {
            context.executeAuthenticated(() -> {
                Assertions.assertThrows(UserException.class,
                        () -> S3Util.validateAndTestEndpoint("blocked.example.com"));
                Assertions.assertTrue(checker.active, "pre-validation must not release a caller's hook");
                return null;
            });
        } finally {
            Config.s3_load_endpoint_white_list = original;
        }
        Assertions.assertEquals(List.of("start", "stop"), checker.events);
    }

    @Test
    void malformedStageEndpointBeforeHookAcquisitionKeepsItsCallerProtected() throws Exception {
        RecordingChecker checker = new RecordingChecker();
        SecurityChecker.setInstanceForTest(checker);
        DefaultConnectorContext context = new DefaultConnectorContext("test", 1L);
        CreateStageCommand command = new CreateStageCommand(false, "test", Map.of());
        Method connect = CreateStageCommand.class.getDeclaredMethod("tryConnect", String.class);
        connect.setAccessible(true);
        context.executeAuthenticated(() -> {
            InvocationTargetException error = Assertions.assertThrows(InvocationTargetException.class,
                    () -> connect.invoke(command, "["));
            Assertions.assertInstanceOf(java.net.MalformedURLException.class, error.getCause());
            Assertions.assertTrue(checker.active, "URI validation must not release a caller's hook");
            return null;
        });
        Assertions.assertEquals(List.of("start", "stop"), checker.events);
    }

    private static final class RecordingChecker extends SecurityChecker {
        private boolean active;
        private final List<String> events = new ArrayList<>();

        @Override
        public String getSafeJdbcUrl(String url) {
            return url;
        }

        @Override
        public void startSSRFChecking(String uri) {
            startSSRFChecking();
        }

        @Override
        public void startSSRFChecking() {
            active = true;
            events.add("start");
        }

        @Override
        public void stopSSRFChecking() {
            active = false;
            events.add("stop");
        }

        @Override
        public boolean isEnabled() {
            return true;
        }
    }
}
