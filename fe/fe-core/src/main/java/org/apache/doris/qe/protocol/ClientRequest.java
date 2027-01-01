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

package org.apache.doris.qe.protocol;

/**
 * What the client asked the session to do. The session notes it for every request, so implementations are constants:
 * noting one allocates nothing. Decide by {@link #kind()} and never compare the objects, because a protocol may have
 * its own object for a kind, as MySQL does with its commands.
 */
public interface ClientRequest {
    enum Kind {
        /** No request: the session waits for the next one, for at most {@code wait_timeout}. */
        IDLE,
        /** Run SQL. */
        QUERY,
        /** Prepare a statement that {@link #EXECUTE} runs later, once or many times. */
        PREPARE,
        /** Run a prepared statement whose rows the client reads in the binary row format of MySQL. */
        EXECUTE,
        /** Anything else, such as a ping. */
        OTHER
    }

    ClientRequest IDLE = of(Kind.IDLE, "Sleep");
    ClientRequest QUERY = of(Kind.QUERY, "Query");

    Kind kind();

    /** The text in the Command column of SHOW PROCESSLIST and in CommandType of the audit log, {@code fe.audit.log}. */
    @Override
    String toString();

    private static ClientRequest of(Kind kind, String text) {
        return new ClientRequest() {
            @Override
            public Kind kind() {
                return kind;
            }

            @Override
            public String toString() {
                return text;
            }
        };
    }
}
