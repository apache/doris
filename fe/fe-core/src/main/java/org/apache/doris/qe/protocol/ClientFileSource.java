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

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * The files that a client sends over its own connection when a statement such as LOAD DATA LOCAL INFILE asks for
 * them. A protocol whose clients can do that implements it, see {@link StatementDelivery#clientFiles}.
 *
 * <p>Another thread than the one that asked for a file may read it, but only one at a time. The connection cannot be
 * used for anything else until the file has been read to its end.
 */
public interface ClientFileSource {

    /** Asks the client to send a file. The path is one on the machine of the client. */
    void request(String path) throws IOException;

    /**
     * The next part of the file, which is valid until the next call.
     *
     * @return null at the end of the file, or if the client is gone
     */
    ByteBuffer next() throws IOException;
}
