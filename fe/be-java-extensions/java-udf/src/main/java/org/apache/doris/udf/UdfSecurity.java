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

import java.io.File;
import java.io.FilePermission;
import java.net.URISyntaxException;
import java.net.URL;
import java.security.AccessControlContext;
import java.security.AllPermission;
import java.security.Permission;
import java.security.PermissionCollection;
import java.security.Permissions;
import java.security.Policy;
import java.security.ProtectionDomain;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.concurrent.ForkJoinPool;

/**
 * JDK 17 resource permissions for CREATE FUNCTION's Java code, not for the Java plugin itself.
 *
 * <p>The security manager is JVM-wide. Only domains tagged by UserFunctionClassLoader are restricted;
 * the executor, JNI SPI and scanner plugins retain their existing process privileges. Standard stack
 * inspection also checks an inherited AccessControlContext when user code starts another thread.
 * No thread-local flag or temporary installation is involved.
 */
@SuppressWarnings("removal")
final class UdfSecurity {
    private static final String COMMON_POOL_FACTORY =
            "org.apache.doris.jni.bootstrap.DorisForkJoinWorkerThreadFactory";
    private static final PermissionCollection TRUSTED_PERMISSIONS = trustedPermissions();
    private static SecurityManager installedManager;
    private static PermissionCollection configuredPermissions;

    private UdfSecurity() {
    }

    static synchronized void install() {
        SecurityManager current = System.getSecurityManager();
        if (installedManager != null) {
            if (current != installedManager) {
                throw new IllegalStateException("The Java UDF security manager has been replaced");
            }
            return;
        }
        if (current != null) {
            throw new IllegalStateException("Java UDF permissions cannot replace an existing SecurityManager");
        }
        // Bootstrap implementation classes are deliberately invisible to plugin classloaders.
        Class<?> factoryClass = ForkJoinPool.commonPool().getFactory().getClass();
        if (!COMMON_POOL_FACTORY.equals(factoryClass.getName())
                || factoryClass.getClassLoader() != ClassLoader.getSystemClassLoader()) {
            throw new IllegalStateException("Java UDF resource restrictions require "
                    + "-Djava.util.concurrent.ForkJoinPool.common.threadFactory="
                    + COMMON_POOL_FACTORY + " at JVM startup; restart BE "
                    + "with the updated start_be.sh to preserve JNI scanner permissions");
        }
        // Construct the marker before installing the policy, so its class cannot be loaded
        // recursively from a permission check. All functions share this immutable BE configuration.
        PermissionCollection loaded = new UserPermissions(UdfPermissionConfig.loadConfigured().permissions());
        Policy previous = Policy.getPolicy();
        Policy.setPolicy(new UdfPolicy());
        try {
            SecurityManager manager = new SecurityManager();
            System.setSecurityManager(manager);
            installedManager = manager;
            configuredPermissions = loaded;
        } catch (RuntimeException e) {
            Policy.setPolicy(previous);
            throw new IllegalStateException("Java UDF resource restrictions require a JVM that supports "
                    + "SecurityManager installation (JDK 17)", e);
        }
    }

    /**
     * URLClassLoader captures its creator's context and later uses it in privileged lazy loads.
     * Apply the user's configured permissions to lazy dependency resolution as well. The loader
     * additionally needs permission to construct itself and read the supplied jars, even when the
     * user configuration does not grant those operations to the function body.
     */
    static AccessControlContext loaderContext(URL[] jars, PermissionCollection userPermissions) {
        Permissions permissions = new Permissions();
        permissions.add(new RuntimePermission("createClassLoader"));
        for (URL jar : jars) {
            permissions.add(jarPermission(jar));
        }
        // The two-argument constructor makes a static domain: the trusted policy cannot enlarge it.
        return new AccessControlContext(new ProtectionDomain[] {
                new ProtectionDomain(null, new UserPermissions(userPermissions, permissions))});
    }

    static PermissionCollection userPermissions() {
        return configuredPermissions;
    }

    static FilePermission jarPermission(URL jar) {
        if (!"file".equals(jar.getProtocol())) {
            throw new IllegalArgumentException("Java UDF dependencies must be local JARs: " + jar);
        }
        try {
            File file = new File(jar.toURI());
            if (!file.isFile()) {
                throw new IllegalArgumentException("Java UDF dependency is not a JAR file: " + jar);
            }
            return new FilePermission(file.getPath(), "read");
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("Invalid Java UDF JAR location: " + jar, e);
        }
    }

    private static PermissionCollection trustedPermissions() {
        Permissions permissions = new Permissions();
        permissions.add(new AllPermission());
        permissions.setReadOnly();
        return permissions;
    }

    private static final class UdfPolicy extends Policy {
        @Override
        public PermissionCollection getPermissions(ProtectionDomain domain) {
            PermissionCollection permissions = domain.getPermissions();
            return permissions instanceof UserPermissions ? permissions : TRUSTED_PERMISSIONS;
        }

        @Override
        public boolean implies(ProtectionDomain domain, Permission permission) {
            return getPermissions(domain).implies(permission);
        }
    }

    /** The marker belongs to this plugin's loader; a user cannot forge it by copying its name. */
    private static final class UserPermissions extends PermissionCollection {
        private static final long serialVersionUID = 1L;
        private final PermissionCollection permissions;
        private final PermissionCollection bootstrapPermissions;

        private UserPermissions(PermissionCollection permissions) {
            this(permissions, new Permissions());
        }

        private UserPermissions(PermissionCollection permissions, PermissionCollection bootstrapPermissions) {
            permissions.setReadOnly();
            bootstrapPermissions.setReadOnly();
            this.permissions = permissions;
            this.bootstrapPermissions = bootstrapPermissions;
            setReadOnly();
        }

        @Override
        public void add(Permission permission) {
            throw new SecurityException("Java UDF permissions are immutable");
        }

        @Override
        public boolean implies(Permission permission) {
            return bootstrapPermissions.implies(permission) || permissions.implies(permission);
        }

        @Override
        public Enumeration<Permission> elements() {
            List<Permission> elements = new ArrayList<>(Collections.list(permissions.elements()));
            elements.addAll(Collections.list(bootstrapPermissions.elements()));
            return Collections.enumeration(elements);
        }
    }
}
