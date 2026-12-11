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

package org.apache.doris.udf;

import java.util.Objects;

/**
 * Exposes the JDK, shared Hive/Joda API types and ReflectASM accessor bases to user functions.
 *
 * <p>Each user jar must bundle its own third-party dependencies, such as Jackson, Gson and Hutool.
 * They must not resolve against unrelated Doris plugin or system libraries.
 *
 * <p>Hive UDF base classes and Joda date types are shared because the framework and user code must
 * agree on their class identity. In particular, the supported Joda parameter/return types are
 * matched as Class objects, so a private copy would not match the framework's types.
 */
public final class UdfContractClassLoader extends ClassLoader {

    /**
     * The only names delegated into the framework. Prefixes rather than exact names because the Hive
     * UDF base class drags a small closure with it and joda's date classes reference the rest of
     * joda; listing the leaves would break on the first library upgrade.
     */
    private static final String[] CONTRACT_PREFIXES = {
            "org.apache.hadoop.hive.ql.exec.",
            "org.apache.hadoop.hive.ql.metadata.",
            "org.joda.time.",
    };

    static {
        registerAsParallelCapable();
    }

    private final ClassLoader frameworkClassLoader;

    /**
     * @param frameworkClassLoader the executor's loader, the only place contract classes come from
     */
    public UdfContractClassLoader(ClassLoader frameworkClassLoader) {
        // In 4.2 the executor is loaded by the BE system loader, whose parent is the
        // JDK platform loader. Do not expose the trusted system classpath to user jars.
        // Taking the parent keeps this module compilable at Java 8.
        super(parentOf(frameworkClassLoader));
        this.frameworkClassLoader = frameworkClassLoader;
    }

    private static ClassLoader parentOf(ClassLoader frameworkClassLoader) {
        Objects.requireNonNull(frameworkClassLoader, "frameworkClassLoader");
        ClassLoader platform = frameworkClassLoader.getParent();
        if (platform == null) {
            // A null parent is the bootstrap loader, which would leave user functions unable to
            // resolve java.sql and the rest of the platform modules. It can only happen if this
            // executor was loaded by a loader without the expected JDK parent.
            throw new IllegalStateException("The java-udf executor was loaded by a classloader with no"
                    + " parent (" + frameworkClassLoader + "), so there is no platform classloader to put"
                    + " behind user functions.");
        }
        return platform;
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        synchronized (getClassLoadingLock(name)) {
            if (isContractClass(name)) {
                Class<?> contract = frameworkClassLoader.loadClass(name);
                if (resolve) {
                    resolveClass(contract);
                }
                return contract;
            }
            // Platform only: this loader owns no classes of its own, so anything that is not in
            // the JDK and not in the user's jar ends here. The failure is left bare because the
            // caller is always a user function's own loader, which discards whatever its parent
            // threw and reports its own miss; the explanation lives there, in
            // UserFunctionClassLoader.
            return super.loadClass(name, resolve);
        }
    }

    static boolean isContractClass(String name) {
        // ReflectASM may define its generated accessor directly in the user loader when BE's
        // java.lang module opening is present. Its base must retain the executor's identity,
        // even if a user fat JAR bundles another ReflectASM copy.
        if (name.equals("com.esotericsoftware.reflectasm.MethodAccess")
                || name.equals("com.esotericsoftware.reflectasm.FieldAccess")
                || name.equals("com.esotericsoftware.reflectasm.ConstructorAccess")
                || name.equals("com.esotericsoftware.reflectasm.PublicConstructorAccess")) {
            return true;
        }
        for (String prefix : CONTRACT_PREFIXES) {
            if (name.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }
}
