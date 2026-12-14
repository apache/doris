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

package org.apache.doris.nereids.trees.expressions.functions.table;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.connector.PluginMetadataTableFunction;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Properties;
import org.apache.doris.nereids.types.coercion.AnyDataType;
import org.apache.doris.tablefunction.PluginMetadataTableValuedFunction;
import org.apache.doris.tablefunction.TableValuedFunctionIf;

import java.util.Map;

/**
 * A metadata table function a connector plugin declares, bound by its name when no table function of the engine has
 * that name; see {@link PluginMetadataTableValuedFunction}.
 */
public class PluginMetadataTable extends TableValuedFunction {
    private final PluginMetadataTableFunction function;

    public PluginMetadataTable(PluginMetadataTableFunction function, Properties properties) {
        super(function.getName(), properties);
        this.function = function;
    }

    @Override
    public FunctionSignature customSignature() {
        return FunctionSignature.of(AnyDataType.INSTANCE_WITHOUT_INDEX, getArgumentsTypes());
    }

    @Override
    protected TableValuedFunctionIf toCatalogFunction() {
        try {
            Map<String, String> arguments = getTVFProperties().getMap();
            return new PluginMetadataTableValuedFunction(function, arguments);
        } catch (Throwable t) {
            throw new AnalysisException("Can not build " + function.getName() + "(): " + t.getMessage(), t);
        }
    }
}
