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

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Properties;
import org.apache.doris.tablefunction.ExternalSearchTableValuedFunction;
import org.apache.doris.tablefunction.TableValuedFunctionIf;
import org.apache.doris.tablefunction.VectorSearchTableValuedFunction;

import com.google.common.collect.ImmutableSet;

import java.util.Set;

/** vector_search: the rows of a plugin catalog's table nearest to a query vector. */
public class VectorSearch extends ExternalSearch {
    public VectorSearch(Properties properties) {
        this(properties, ImmutableSet.of());
    }

    public VectorSearch(Properties properties, Set<String> deferredArguments) {
        super(VectorSearchTableValuedFunction.NAME, properties, deferredArguments);
    }

    @Override
    public VectorSearch withDeferredArguments(Set<String> deferredArguments) {
        return new VectorSearch(getTVFProperties(), deferredArguments);
    }

    @Override
    protected TableValuedFunctionIf toCatalogFunction() {
        try {
            return ExternalSearchTableValuedFunction.createVectorSearch(getTVFProperties().getMap(), deferredArguments);
        } catch (Throwable t) {
            throw new AnalysisException("Can not build vector_search(): " + t.getMessage(), t);
        }
    }
}
