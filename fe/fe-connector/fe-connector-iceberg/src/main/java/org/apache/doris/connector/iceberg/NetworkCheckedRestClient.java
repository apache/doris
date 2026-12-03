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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.iceberg.rest.RESTClient;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

/** Keeps the request hook on the thread issuing each REST or OAuth call, including scheduled token refresh. */
final class NetworkCheckedRestClient {
    private NetworkCheckedRestClient() {
    }

    static RESTClient wrap(RESTClient client, ConnectorContext context) {
        return (RESTClient) Proxy.newProxyInstance(RESTClient.class.getClassLoader(), new Class<?>[] {RESTClient.class},
                (proxy, method, args) -> {
                    // Closing the HTTP pool must remain possible when hook initialization itself is broken.
                    if (method.getName().equals("equals") && method.getDeclaringClass() == Object.class) {
                        return proxy == args[0];
                    }
                    if (method.getName().equals("hashCode") && method.getDeclaringClass() == Object.class) {
                        return System.identityHashCode(proxy);
                    }
                    if (method.getDeclaringClass() == Object.class || method.getName().equals("close")) {
                        return invoke(client, method, args);
                    }
                    Object result;
                    try {
                        result = context.executeNetworkChecked(() -> invoke(client, method, args));
                    } catch (RuntimeException e) {
                        throw e;
                    } catch (Exception e) {
                        throw new DorisConnectorException("Iceberg REST network security check failed", e);
                    }
                    // OAuth2Manager retains this derived client and uses it later on its refresh executor.
                    return result instanceof RESTClient ? wrap((RESTClient) result, context) : result;
                });
    }

    private static Object invoke(RESTClient client, Method method, Object[] args) throws Exception {
        try {
            return method.invoke(client, args);
        } catch (InvocationTargetException e) {
            Throwable failure = e.getCause();
            if (failure instanceof Exception) {
                throw (Exception) failure;
            }
            if (failure instanceof Error) {
                throw (Error) failure;
            }
            throw new IllegalStateException(failure);
        }
    }
}
