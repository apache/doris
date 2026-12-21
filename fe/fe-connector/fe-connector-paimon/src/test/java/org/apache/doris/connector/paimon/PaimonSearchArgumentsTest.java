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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.search.ConnectorSearchFilter;
import org.apache.doris.connector.spi.search.ConnectorSearchFunction;
import org.apache.doris.connector.spi.search.ConnectorSearchRequest;
import org.apache.doris.thrift.TVectorMetric;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class PaimonSearchArgumentsTest {
    @Test
    public void nativeRangesReceiveLimitPlusOffsetAndFiniteFloatCoordinates() {
        PaimonSearchArguments args = parse("top_k", "5", "offset", "2", "metric", "inner_product",
                "query_vector", "[1.5, -2]");
        Assertions.assertEquals(5, args.topK);
        Assertions.assertEquals(2, args.offset);
        Assertions.assertEquals(7, args.request.getSearchQuery().getVectorSearch().getTopK());
        Assertions.assertEquals(0, args.request.getSearchQuery().getVectorSearch().getOffset());
        Assertions.assertEquals(TVectorMetric.DOT_PRODUCT, args.request.getSearchQuery().getVectorSearch().getMetric());
        ByteBuffer vector = ByteBuffer.wrap(args.request.getSearchQuery().getVectorSearch().getQueryVector().getValues())
                .order(ByteOrder.LITTLE_ENDIAN);
        Assertions.assertEquals(1.5f, vector.getFloat());
        Assertions.assertEquals(-2.0f, vector.getFloat());
    }

    @Test
    public void defaultsAndFiltersKeepTheExistingSelectionSemantics() {
        PaimonSearchArguments defaults = parse();
        Assertions.assertEquals(10, defaults.topK);
        Assertions.assertEquals(0, defaults.offset);
        Assertions.assertEquals(TVectorMetric.L2, defaults.request.getSearchQuery().getVectorSearch().getMetric());
        Assertions.assertFalse(defaults.engineFilter().isPresent());
        Assertions.assertFalse(defaults.request.getVectorSearchOptions().isSetUseIndex());
        Assertions.assertEquals(ConnectorSearchFilter.Placement.AFTER_MERGE,
                parse("filter", "id > 1").engineFilter().get().getPlacement());
        Assertions.assertEquals(ConnectorSearchFilter.Placement.BEFORE_SEARCH,
                parse("filter", "id > 1", "prefilter", "true").engineFilter().get().getPlacement());
        Assertions.assertFalse(parse("use_index", "false").request.getVectorSearchOptions().isUseIndex());
    }

    @Test
    public void selectorsUseTheExistingSnapshotKindsAndRemainMutuallyExclusive() {
        Assertions.assertEquals(ConnectorTimeTravelSpec.Kind.SNAPSHOT_ID, parse("version", "12").timeTravel.get().getKind());
        Assertions.assertEquals(ConnectorTimeTravelSpec.Kind.VERSION_REF, parse("version", "v1").timeTravel.get().getKind());
        Assertions.assertEquals(ConnectorTimeTravelSpec.Kind.TIMESTAMP,
                parse("timestamp", "2026-11-01 00:00:00").timeTravel.get().getKind());
        Assertions.assertEquals(ConnectorTimeTravelSpec.Kind.TAG, parse("tag", "v1").timeTravel.get().getKind());
        Assertions.assertEquals(ConnectorTimeTravelSpec.Kind.BRANCH, parse("branch", "dev").timeTravel.get().getKind());
        for (String selector : Arrays.asList("timestamp", "tag", "branch")) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> parse("version", "1", selector, "2"));
        }
    }

    @Test
    public void invalidBoundsAndNativeOptionsAreRejected() {
        for (String[] option : new String[][] {{"top_k", "0"}, {"top_k", "100001"}, {"offset", "-1"},
                {"nprobes", "0"}, {"refine_factor", "0"}, {"metric", "cosine"}, {"use_index", "maybe"},
                {"prefilter", "maybe"}, {"unknown", "value"}}) {
            Assertions.assertThrows(DorisConnectorException.class, () -> parse(option), Arrays.toString(option));
        }
        Assertions.assertThrows(DorisConnectorException.class, () -> parse("top_k", "100000", "offset", "1"));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> parse("top_k", "100000", "refine_factor", "2"));
    }

    @Test
    public void malformedVectorsAndFiltersAreRejected() {
        for (String vector : Arrays.asList("[]", "[null]", "[1e100]", "[[1]]", "1", "[1,")) {
            Assertions.assertThrows(DorisConnectorException.class, () -> parse("query_vector", vector), vector);
        }
        Assertions.assertThrows(DorisConnectorException.class, () -> parse("filter", " "));
        Assertions.assertThrows(DorisConnectorException.class, () -> parse("filter", "id > 0" + (char) 0));
    }

    @Test
    public void unsupportedFunctionAndDeferredArgumentsFailExplicitly() {
        Assertions.assertThrows(DorisConnectorException.class, () -> new PaimonSearchArguments(
                new ConnectorSearchRequest(ConnectorSearchFunction.FULL_TEXT_SEARCH,
                        Collections.emptyMap(), Collections.emptySet())));
        DorisConnectorException deferred = Assertions.assertThrows(DorisConnectorException.class,
                () -> new PaimonSearchArguments(new ConnectorSearchRequest(ConnectorSearchFunction.VECTOR_SEARCH,
                        Collections.singletonMap("column", "embedding"), Collections.singleton("query_vector"))));
        Assertions.assertTrue(deferred.getMessage().contains("must be constant"));
    }

    private static PaimonSearchArguments parse(String... options) {
        Map<String, String> args = new HashMap<>();
        args.put("column", "embedding");
        args.put("query_vector", "[0, 0]");
        for (int i = 0; i < options.length; i += 2) {
            args.put(options[i], options[i + 1]);
        }
        return new PaimonSearchArguments(new ConnectorSearchRequest(ConnectorSearchFunction.VECTOR_SEARCH,
                args, Collections.emptySet()));
    }
}
