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

package org.apache.doris.nereids.exceptions;

/** Internal defect raised by the Spark dialect converter. */
public class SparkDialectConverterErrorException extends SparkDialectConversionException {
    public SparkDialectConverterErrorException(String message) {
        super(message);
    }

    public SparkDialectConverterErrorException(String message, Throwable cause) {
        super(message, cause);
    }

    public SparkDialectConverterErrorException(String message, int line, int column) {
        super(message, line, column);
    }

    public SparkDialectConverterErrorException(String message, Throwable cause, int line, int column) {
        super(message, cause, line, column);
    }
}
