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

package org.apache.doris.connector.maxcompute;

import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.scan.ConnectorSplitSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.concurrent.Callable;

/** Brackets complete SDK calls, including credential acquisition, retries and lazy metadata reads. */
final class MaxComputeNetworkSecurity {
    private MaxComputeNetworkSecurity() {
    }

    static <T> T call(ConnectorContext context, Callable<T> task) {
        try {
            return context.executeNetworkChecked(task);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new DorisConnectorException("MaxCompute network security check failed", e);
        }
    }

    static <T> T wrap(Class<T> contract, T target, ConnectorContext context) {
        return wrap(contract, target, context, target.getClass().getClassLoader());
    }

    private static <T> T wrap(Class<T> contract, T target, ConnectorContext context, ClassLoader pluginLoader) {
        // Scan workers derive their TCCL from the proxy; even an SPI-owned lazy source belongs to this plugin.
        return contract.cast(Proxy.newProxyInstance(pluginLoader, new Class<?>[] {contract},
                (proxy, method, args) -> {
                    if (method.getName().equals("equals") && method.getDeclaringClass() == Object.class) {
                        return proxy == args[0];
                    }
                    if (method.getName().equals("hashCode") && method.getDeclaringClass() == Object.class) {
                        return System.identityHashCode(proxy);
                    }
                    if (method.getDeclaringClass() == Object.class || method.getName().equals("close")) {
                        return invoke(target, method, args);
                    }
                    Object result = call(context, () -> invoke(target, method, args));
                    // Default streamSplits defers planScan until hasNext on a later worker thread.
                    return result instanceof ConnectorSplitSource
                            ? wrap(ConnectorSplitSource.class, (ConnectorSplitSource) result, context, pluginLoader)
                            : result;
                }));
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Exception {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw new IllegalStateException(cause);
        }
    }

}
