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

package org.apache.doris.connector.hive;

import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

/** HMS table formats. Only the foreign formats need a sibling plugin and a property mapping. */
public enum HiveTableType {
    HIVE,
    ICEBERG(IcebergSiblingProperties::synthesize),
    HUDI(HudiSiblingProperties::synthesize),
    PAIMON(PaimonSiblingProperties::synthesize),
    UNKNOWN;

    private final Function<Map<String, String>, Map<String, String>> propertyMapping;

    HiveTableType() {
        this(null);
    }

    HiveTableType(Function<Map<String, String>, Map<String, String>> propertyMapping) {
        this.propertyMapping = propertyMapping;
    }

    boolean usesSibling() {
        return propertyMapping != null;
    }

    String connectorType() {
        return name().toLowerCase(Locale.ROOT);
    }

    Map<String, String> siblingProperties(Map<String, String> properties) {
        return propertyMapping.apply(properties);
    }
}
