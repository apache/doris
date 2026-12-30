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

import java.net.URL;
import java.net.URLClassLoader;
import java.security.AccessController;
import java.security.CodeSource;
import java.security.PermissionCollection;
import java.security.PrivilegedAction;
import java.util.Arrays;

/**
 * Loads self-contained user jars, with {@link UdfContractClassLoader} providing shared API types.
 *
 * <p>User permissions come from the BE's local configuration. Lazy dependency resolution uses
 * those permissions plus the loader's own bootstrap permissions, rather than the executor's full
 * privileges.
 *
 * <p>A class that could not be found anywhere is reported with what the search covered. This is the
 * loader that has to say it -
 * {@code ClassLoader.loadClass} discards whatever the parent threw and reports its own miss, so a
 * message attached further up never reaches anyone.
 */
@SuppressWarnings("removal")
final class UserFunctionClassLoader extends URLClassLoader {

    static {
        registerAsParallelCapable();
    }

    private final PermissionCollection userPermissions;

    private UserFunctionClassLoader(URL[] urls, ClassLoader contract, PermissionCollection userPermissions) {
        super(urls, contract);
        this.userPermissions = userPermissions;
    }

    static UserFunctionClassLoader create(URL[] urls, ClassLoader contract) {
        UdfSecurity.initialize();
        PermissionCollection permissions = UdfSecurity.functionPermissions(urls);
        return AccessController.doPrivileged(
                (PrivilegedAction<UserFunctionClassLoader>) () ->
                        new UserFunctionClassLoader(urls, contract, permissions),
                UdfSecurity.loaderContext(urls, permissions));
    }

    @Override
    protected PermissionCollection getPermissions(CodeSource source) {
        // Do not inherit URLClassLoader's automatic file/socket grants or java.policy grants.
        return userPermissions;
    }

    @Override
    protected Class<?> findClass(String name) throws ClassNotFoundException {
        try {
            return super.findClass(name);
        } catch (ClassNotFoundException e) {
            throw new ClassNotFoundException("Cannot load Java UDF class or dependency [" + name + "] from "
                    + Arrays.toString(getURLs()) + ". Bundle this class into that jar. "
                    + "Include required third-party dependencies. Doris provides only the JDK, "
                    + "shared Hive UDF APIs, Joda types and ReflectASM accessor bases.", e);
        }
    }
}
