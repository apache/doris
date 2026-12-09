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

import org.apache.doris.connector.spi.ConnectorProvider;
import org.apache.doris.connector.spi.metadatatable.ConnectorMetadataTableFunction;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;

import java.util.Objects;

/**
 * A metadata table function a connector plugin declares ({@link ConnectorProvider#getMetadataTableFunctions()}),
 * with the provider that declares it.
 */
public final class PluginMetadataTableFunction {
    private final ConnectorProvider provider;
    private final ConnectorMetadataTableFunction declaration;

    PluginMetadataTableFunction(ConnectorProvider provider, ConnectorMetadataTableFunction declaration) {
        this.provider = Objects.requireNonNull(provider, "provider");
        this.declaration = Objects.requireNonNull(declaration, "declaration");
    }

    /** The function name, in lower case. */
    public String getName() {
        return declaration.getName();
    }

    public ConnectorMetadataTableFunction getDeclaration() {
        return declaration;
    }

    /**
     * Whether {@code catalog} is served by the plugin that declares this function, the only catalogs the function
     * reads. Asked of the provider the catalog's type selects, without initializing the catalog.
     */
    public boolean isDeclaredFor(PluginDrivenExternalCatalog catalog) {
        return ConnectorFactory.findProvider(catalog.getType(), catalog.getProperties())
                .map(catalogProvider -> catalogProvider == provider)
                .orElse(false);
    }
}
