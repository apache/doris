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

package org.apache.doris.persist;

import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.VariantType;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.thrift.TColumnType;
import org.apache.doris.thrift.TVariantSerializeType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ScalarTypeTest {
    @Test
    public void testSpatialColumnTypeThrift() {
        for (ScalarType type : new ScalarType[] {
                ScalarType.createGeometryType(), ScalarType.createGeometryType("EPSG:3857"),
                ScalarType.createGeographyType(), ScalarType.createGeographyType("EPSG:4326", "karney")}) {
            TColumnType thrift = type.toColumnTypeThrift();
            Assertions.assertEquals(type.getPrimitiveType().toThrift(), thrift.getType());
            Assertions.assertTrue(thrift.isSetSpatialCrs());
            Assertions.assertEquals(type.getSpatialCrs(), thrift.getSpatialCrs());
            Assertions.assertEquals(type.getPrimitiveType() == PrimitiveType.GEOGRAPHY,
                    thrift.isSetSpatialAlgorithm());
            if (type.getPrimitiveType() == PrimitiveType.GEOGRAPHY) {
                Assertions.assertEquals(type.getSpatialAlgorithm(), thrift.getSpatialAlgorithm());
            }
        }
        TColumnType ordinary = new ScalarType(PrimitiveType.INT).toColumnTypeThrift();
        Assertions.assertFalse(ordinary.isSetSpatialCrs());
        Assertions.assertFalse(ordinary.isSetSpatialAlgorithm());
    }

    @Test
    public void testScalarType() {
        ScalarType scalarType = new ScalarType(PrimitiveType.VARIANT);
        String json = GsonUtils.GSON.toJson(scalarType);
        System.out.println(json);
        ScalarType scalarType2 = GsonUtils.GSON.fromJson(json, ScalarType.class);
        Assertions.assertFalse(scalarType2 instanceof VariantType);
        Assertions.assertEquals(scalarType.getPrimitiveType(), scalarType2.getPrimitiveType());
        Assertions.assertEquals(scalarType.getVariantMaxSubcolumnsCount(), 0);
        Assertions.assertEquals(scalarType.getVariantEnableTypedPathsToSparse(), false);
        Assertions.assertEquals(scalarType.getVariantMaxSparseColumnStatisticsSize(), 0);
        // the old ScalarType metadata predates the serialize type and keeps its layout
        Assertions.assertEquals(TVariantSerializeType.V1, scalarType2.getVariantSerializeType());
    }
}
