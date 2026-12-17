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

package org.apache.doris.mysql.privilege;

import org.apache.doris.catalog.authorizer.ranger.doris.RangerDorisAccessController;

import org.junit.Assert;
import org.junit.Test;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The Ranger plugin refuses to be built without its service's policies, for instance while Ranger Admin
 * cannot be reached and no policy cache exists. Such a failure must not stay in the factory: the next
 * caller builds the shared controller again. Its own class, so that it starts with no shared controller.
 */
public class RangerDorisAccessControllerFactoryRetryTest {
    @Test
    public void testAFailedBuildIsRetriedByTheNextCaller() {
        AtomicInteger builds = new AtomicInteger();
        try (MockedConstruction<RangerDorisAccessController> mockedConstruction = Mockito.mockConstruction(
                RangerDorisAccessController.class, (mock, context) -> {
                    if (builds.incrementAndGet() == 1) {
                        throw new IllegalStateException("Ranger service doris has no policies to authorize against");
                    }
                })) {
            RangerDorisAccessControllerFactory factory = new RangerDorisAccessControllerFactory();
            Assert.assertThrows(RuntimeException.class, () -> factory.createAccessController(Collections.emptyMap()));

            RangerDorisAccessController controller = factory.createAccessController(Collections.emptyMap());
            Assert.assertNotNull(controller);
            Assert.assertSame(controller, factory.createAccessController(Collections.emptyMap()));
            Assert.assertEquals(2, builds.get());
        }
    }
}
