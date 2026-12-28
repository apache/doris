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
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Properties;
import org.apache.doris.tablefunction.ExternalSearchTableValuedFunction;
import org.apache.doris.tablefunction.TableValuedFunctionIf;
import org.apache.doris.tablefunction.VectorSearchTableValuedFunction;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;

import java.util.List;
import java.util.Set;

/** vector_search: the rows of a plugin catalog's table nearest to a query vector. */
public class VectorSearch extends ExternalSearch {
    public VectorSearch(Properties properties) {
        this(properties, ImmutableSet.of());
    }

    public VectorSearch(Properties properties, Set<String> deferredArguments) {
        this(properties, deferredArguments, null);
    }

    private VectorSearch(Properties properties, Set<String> deferredArguments,
            ExternalSearchTableValuedFunction preparedFunction) {
        super(VectorSearchTableValuedFunction.NAME, properties, deferredArguments, preparedFunction);
    }

    @Override
    public VectorSearch withDeferredArguments(Set<String> deferredArguments) {
        return new VectorSearch(getTVFProperties(), deferredArguments,
                this.deferredArguments.equals(deferredArguments) ? preparedFunction : null);
    }

    @Override
    public VectorSearch withSearchFunction(ExternalSearchTableValuedFunction function) {
        return new VectorSearch(getTVFProperties(), deferredArguments, function);
    }

    @Override
    public VectorSearch withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() == 1);
        Properties properties = (Properties) children.get(0);
        return new VectorSearch(properties, deferredArguments,
                properties.equals(getTVFProperties()) ? preparedFunction : null);
    }

    @Override
    protected TableValuedFunctionIf toCatalogFunction() {
        if (preparedFunction != null) {
            return preparedFunction;
        }
        try {
            return new VectorSearchTableValuedFunction(getTVFProperties().getMap(), deferredArguments);
        } catch (Throwable t) {
            throw new AnalysisException("Can not build vector_search(): " + t.getMessage(), t);
        }
    }
}
