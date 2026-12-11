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

package org.apache.doris.datasource.paimon;

import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.datasource.NameMapping;

import org.apache.paimon.table.Table;

/** Read-side operations shared by dedicated Paimon and mixed HMS catalogs. */
public interface PaimonCatalogAccess {
    void makeSureInitialized();

    ExecutionAuthenticator getExecutionAuthenticator();

    Table getPaimonTable(NameMapping nameMapping, String branch, String queryType);

    Table reloadPaimonTable(NameMapping nameMapping);

    // Only catalogs with an additional SDK metadata cache need these invalidation hooks.
    default void invalidatePaimonTable(NameMapping nameMapping) throws Exception {
    }

    default void invalidatePaimonDatabase(String remoteDbName) throws Exception {
    }

    default void invalidatePaimonDatabaseByLocalName(String localDbName) throws Exception {
    }

    default void invalidatePaimonCatalog() throws Exception {
    }
}
