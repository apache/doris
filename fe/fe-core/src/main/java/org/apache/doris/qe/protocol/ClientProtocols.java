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

import org.apache.doris.qe.ConnectProcessor;

import java.util.List;
import java.util.function.Function;

/** The protocols that this frontend serves to clients, in the order in which their servers start. */
public final class ClientProtocols {
    private final List<ClientProtocol> protocols;
    private final Function<String, ConnectProcessor> forwardReplay;

    /** {@code forwardReplay} makes the processors of {@link #newForwardReplay} from the session id. */
    public ClientProtocols(List<ClientProtocol> protocols, Function<String, ConnectProcessor> forwardReplay) {
        this.protocols = List.copyOf(protocols);
        this.forwardReplay = forwardReplay;
    }

    public List<ClientProtocol> all() {
        return protocols;
    }

    /**
     * A processor, with a context of its own, that runs a statement forwarded by another frontend, where the client
     * has the session {@code sessionId}. Its encoding is the one in which frontends exchange results, whatever
     * protocol the client speaks.
     */
    public ConnectProcessor newForwardReplay(String sessionId) {
        return forwardReplay.apply(sessionId);
    }
}
