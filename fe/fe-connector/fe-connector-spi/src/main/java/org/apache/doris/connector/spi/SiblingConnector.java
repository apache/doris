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

package org.apache.doris.connector.spi;

import org.apache.doris.connector.spi.handle.ConnectorTableHandle;

import java.io.Closeable;
import java.io.IOException;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * One plugin embedded by a gateway catalog. The gateway decides when to build it and which tables
 * it owns. Calls cross child-first plugin classloaders, including SDK discovery during metadata
 * construction. A statement shares one metadata instance per catalog and sibling type.
 */
public final class SiblingConnector implements Closeable {
    private final String type;
    private final Connector connector;

    public SiblingConnector(String type, Connector connector) {
        this.type = type;
        this.connector = connector;
    }

    public String type() {
        return type;
    }

    public <T> T call(Function<Connector, T> operation) {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(connector.getClass().getClassLoader());
        try {
            return operation.apply(connector);
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    public void run(Consumer<Connector> operation) {
        call(owner -> {
            operation.accept(owner);
            return null;
        });
    }

    public boolean ownsHandle(ConnectorTableHandle handle) {
        return call(owner -> owner.ownsHandle(handle));
    }

    /** A sibling must claim its own handles or the gateway cannot route any subsequent operation. */
    public ConnectorTableHandle requireOwned(ConnectorTableHandle handle) {
        if (!ownsHandle(handle)) {
            throw new DorisConnectorException("Sibling " + connector.getClass().getName()
                    + " does not recognize its own table handle. Implement Connector.ownsHandle");
        }
        return handle;
    }

    public <T> T forward(ConnectorSession session, Function<ConnectorMetadata, T> operation) {
        return call(owner -> {
            String key = "metadata:" + session.getCatalogId() + ":" + type;
            return operation.apply(session.getStatementScope().getOrCreateMetadata(key,
                    () -> owner.getMetadata(session)));
        });
    }

    public void execute(ConnectorSession session, Consumer<ConnectorMetadata> operation) {
        forward(session, metadata -> {
            operation.accept(metadata);
            return null;
        });
    }

    @Override
    public void close() throws IOException {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        thread.setContextClassLoader(connector.getClass().getClassLoader());
        try {
            connector.close();
        } finally {
            thread.setContextClassLoader(previous);
        }
    }
}
