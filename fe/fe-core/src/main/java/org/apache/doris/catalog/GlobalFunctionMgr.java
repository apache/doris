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

package org.apache.doris.catalog;

import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.Text;
import org.apache.doris.persist.gson.GsonPostProcessable;
import org.apache.doris.persist.gson.GsonUtils;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.ConcurrentMap;

/**
 * GlobalFunctionMgr will load all global functions at FE startup.
 * Provides management of global functions such as add, drop and other operations
 */
public class GlobalFunctionMgr extends MetaObject implements GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(GlobalFunctionMgr.class);

    // user define function
    @SerializedName(value = "name2Function")
    private ConcurrentMap<String, ImmutableList<Function>> name2Function = Maps.newConcurrentMap();

    public static GlobalFunctionMgr read(DataInput in) throws IOException {
        String json = Text.readString(in);
        return GsonUtils.GSON.fromJson(json, GlobalFunctionMgr.class);
    }

    @Override
    public void write(DataOutput out) throws IOException {
        // write functions
        Text.writeString(out, GsonUtils.GSON.toJson(this, GlobalFunctionMgr.class));
    }

    public void gsonPostProcess() throws IOException {
        // translate function to nereids
        for (ImmutableList<Function> functions : name2Function.values()) {
            for (Function function : functions) {
                // Doris 2.1/3.0/3.1 persisted the session default database on global function names.
                // Clear that legacy database on image load so unqualified DROP and SHOW CREATE match.
                clearLegacyDatabase(function.getFunctionName());
                try {
                    FunctionUtil.translateToNereids(null, function);
                } catch (Exception e) {
                    LOG.warn("Nereids add function failed", e);
                }
            }
        }
    }

    public synchronized void addFunction(Function function, boolean ifNotExists) throws UserException {
        function.setGlobal(true);
        function.checkWritable();
        if (FunctionUtil.addFunctionImpl(function, ifNotExists, false, name2Function)) {
            try {
                FunctionUtil.translateToNereidsThrows(null, function);
            } catch (Exception e) {
                LOG.warn("Nereids add function failed", e);
                FunctionUtil.removeFunctionImpl(function, true, name2Function);
                throw e;
            }
            Env.getCurrentEnv().getEditLog().logAddGlobalFunction(function);
        }
    }


    public synchronized void replayAddFunction(Function function) {
        try {
            function.setGlobal(true);
            clearLegacyDatabase(function.getFunctionName());
            FunctionUtil.addFunctionImpl(function, false, true, name2Function);
            FunctionUtil.translateToNereids(null, function);
        } catch (UserException e) {
            throw new RuntimeException(e);
        }
    }

    public synchronized List<Long> dropFunction(FunctionSearchDesc function, boolean ifExists) throws UserException {
        Function droppedFunction = null;
        try {
            droppedFunction = FunctionUtil.getFunction(function, name2Function);
        } catch (AnalysisException e) {
            // Let dropFunctionImpl preserve the existing IF EXISTS and error behavior.
        }
        if (FunctionUtil.dropFunctionImpl(function, ifExists, name2Function)) {
            Env.getCurrentEnv().getEditLog().logDropGlobalFunction(function);
            FunctionUtil.dropFromNereids(null, function);
            return ImmutableList.of(droppedFunction.getId());
        }
        return ImmutableList.of();
    }

    public synchronized void replayDropFunction(FunctionSearchDesc functionSearchDesc) {
        try {
            clearLegacyDatabase(functionSearchDesc.getName());
            FunctionUtil.dropFunctionImpl(functionSearchDesc, true, name2Function);
            FunctionUtil.dropFromNereids(null, functionSearchDesc);
        } catch (UserException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Global functions are identified by unqualified name and signature. A database left on the
     * name by a 2.1/3.0/3.1 image or journal makes unqualified lookups and drops miss the function,
     * and makes replayed legacy drops miss the normalized entry.
     */
    private static void clearLegacyDatabase(FunctionName functionName) {
        functionName.setDb(null);
    }

    public synchronized Function getFunction(FunctionSearchDesc function) throws AnalysisException {
        return FunctionUtil.getFunction(function, name2Function);
    }

    public synchronized List<Function> getFunctions() {
        return FunctionUtil.getFunctions(name2Function);
    }

}
