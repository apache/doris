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

import java.util.Map;

public class RangerDorisAccessControllerFactory implements AccessControllerFactory {
    // Every controller starts a Ranger policy refresher, so all Env instances must share one controller.
    // It is kept only once it is built: the plugin refuses to be built without its service's policies, and a
    // build that failed must leave nothing behind, so that the next caller tries again. A static initializer
    // that threw would leave the factory unusable until the FE restarts.
    private static volatile RangerDorisAccessController instance;

    @Override
    public String factoryIdentifier() {
        return "ranger-doris";
    }

    @Override
    public RangerDorisAccessController createAccessController(Map<String, String> prop) {
        RangerDorisAccessController controller = instance;
        if (controller != null) {
            return controller;
        }
        synchronized (RangerDorisAccessControllerFactory.class) {
            if (instance == null) {
                instance = new RangerDorisAccessController("doris");
            }
            return instance;
        }
    }
}
