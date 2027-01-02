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
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.List;
import java.util.Map;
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
        // A global function has no database, the db name carried by some legacy entries must not be part of its
        // identity. Normalize it and keep only one entry (the newest one) for each signature, then rebuild the
        // nereids registry from the cleaned list so that every FE ends up with the same function.
        for (Map.Entry<String, ImmutableList<Function>> entry : name2Function.entrySet()) {
            ImmutableList<Function> cleaned = dedupBySignature(entry.getValue());
            if (cleaned.size() != entry.getValue().size()) {
                name2Function.put(entry.getKey(), cleaned);
            }
        }
        // translate function to nereids
        for (ImmutableList<Function> functions : name2Function.values()) {
            for (Function function : functions) {
                try {
                    FunctionUtil.translateToNereids(null, function);
                } catch (Exception e) {
                    LOG.warn("Nereids add function failed", e);
                }
            }
        }
    }

    private static ImmutableList<Function> dedupBySignature(List<Function> functions) {
        List<Function> result = Lists.newArrayList();
        for (Function function : functions) {
            normalize(function);
            int idx = -1;
            for (int i = 0; i < result.size(); i++) {
                if (function.isIdentical(result.get(i))) {
                    idx = i;
                    break;
                }
            }
            if (idx < 0) {
                result.add(function);
            } else if (function.getId() >= result.get(idx).getId()) {
                LOG.warn("found duplicated global function {}, drop the old one with id {} and keep id {}",
                        function.signatureString(), result.get(idx).getId(), function.getId());
                result.set(idx, function);
            } else {
                LOG.warn("found duplicated global function {}, drop the old one with id {} and keep id {}",
                        function.signatureString(), function.getId(), result.get(idx).getId());
            }
        }
        return ImmutableList.copyOf(result);
    }

    // Global functions do not belong to any database, so ignore the db name everywhere.
    private static void normalize(Function function) {
        if (function.getFunctionName().getDb() != null) {
            function.setName(new FunctionName(null, function.getFunctionName().getFunction()));
        }
    }

    private static FunctionSearchDesc normalize(FunctionSearchDesc desc) {
        if (desc.getName().getDb() == null) {
            return desc;
        }
        return new FunctionSearchDesc(new FunctionName(null, desc.getName().getFunction()),
                desc.getArgTypes(), desc.isVariadic());
    }

    public synchronized void addFunction(Function function, boolean ifNotExists) throws UserException {
        normalize(function);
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
            normalize(function);
            function.setGlobal(true);
            // Old edit logs may contain functions with the same signature but different db names, the newer one
            // replaces the older one.
            removeIdentical(function);
            FunctionUtil.addFunctionImpl(function, false, true, name2Function);
            FunctionUtil.translateToNereids(null, function);
        } catch (UserException e) {
            throw new RuntimeException(e);
        }
    }

    private void removeIdentical(Function function) throws UserException {
        List<Function> existFuncs = name2Function.get(function.getFunctionName().getFunction());
        if (existFuncs == null) {
            return;
        }
        for (Function existFunc : existFuncs) {
            if (function.isIdentical(existFunc)) {
                LOG.warn("replace global function {}, old id {}, new id {}", function.signatureString(),
                        existFunc.getId(), function.getId());
                FunctionSearchDesc desc = new FunctionSearchDesc(existFunc.getFunctionName(), existFunc.getArgs(),
                        existFunc.hasVarArgs());
                FunctionUtil.dropFunctionImpl(desc, true, name2Function);
                FunctionUtil.dropFromNereids(null, desc);
                return;
            }
        }
    }

    public synchronized List<Long> dropFunction(FunctionSearchDesc function, boolean ifExists) throws UserException {
        function = normalize(function);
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
        functionSearchDesc = normalize(functionSearchDesc);
        try {
            FunctionUtil.dropFunctionImpl(functionSearchDesc, true, name2Function);
            FunctionUtil.dropFromNereids(null, functionSearchDesc);
        } catch (UserException e) {
            throw new RuntimeException(e);
        }
    }

    public synchronized Function getFunction(FunctionSearchDesc function) throws AnalysisException {
        return FunctionUtil.getFunction(normalize(function), name2Function);
    }

    public synchronized List<Function> getFunctions() {
        return FunctionUtil.getFunctions(name2Function);
    }

}
