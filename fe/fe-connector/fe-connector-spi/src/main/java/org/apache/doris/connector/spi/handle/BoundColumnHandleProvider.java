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

package org.apache.doris.connector.spi.handle;

import org.apache.doris.connector.spi.ConnectorType;

/** A table handle that derives scan columns from the schema used to bind the scan tuple. */
public interface BoundColumnHandleProvider extends ConnectorTableHandle {

    /** The field ID is the bound column's stable source ID, or -1 when the source supplied none. */
    ConnectorColumnHandle bindColumn(String name, ConnectorType type, int fieldId);
}
