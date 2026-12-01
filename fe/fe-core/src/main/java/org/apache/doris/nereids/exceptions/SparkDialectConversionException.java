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

import java.util.Optional;

/** Base exception for typed Spark dialect conversion failures. */
public abstract class SparkDialectConversionException extends RuntimeException {
    private final Optional<Integer> line;
    private final Optional<Integer> column;

    protected SparkDialectConversionException(String message) {
        super(message);
        this.line = Optional.empty();
        this.column = Optional.empty();
    }

    protected SparkDialectConversionException(String message, Throwable cause) {
        super(message, cause);
        this.line = Optional.empty();
        this.column = Optional.empty();
    }

    protected SparkDialectConversionException(String message, int line, int column) {
        super(message);
        this.line = Optional.of(line);
        this.column = Optional.of(column);
    }

    protected SparkDialectConversionException(String message, Throwable cause, int line, int column) {
        super(message, cause);
        this.line = Optional.of(line);
        this.column = Optional.of(column);
    }

    public Optional<Integer> getLine() {
        return line;
    }

    public Optional<Integer> getColumn() {
        return column;
    }

    @Override
    public String getMessage() {
        if (line.isPresent() && column.isPresent()) {
            return String.format("%s (line %d, col %d)", super.getMessage(), line.get(), column.get());
        }
        return super.getMessage();
    }
}
