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

package org.apache.doris.jni.bootstrap;

import java.lang.ref.WeakReference;
import java.lang.reflect.Field;
import java.net.URLClassLoader;
import java.security.AccessControlContext;
import java.security.AccessController;
import java.security.PrivilegedAction;
import java.security.ProtectionDomain;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;

/** Bootstrap-owned trust identities, independent of plugin-private copies of the UDF policy. */
@SuppressWarnings("removal")
public final class TrustedClassLoaders {
    private static final RuntimePermission REGISTER = new RuntimePermission("doris.registerTrustedClassLoader");
    private static final ClassLoader SYSTEM = ClassLoader.getSystemClassLoader();
    private static final ClassLoader PLATFORM = SYSTEM.getParent();
    private static final List<WeakReference<ClassLoader>> PLUGINS = new CopyOnWriteArrayList<>();

    private TrustedClassLoaders() {
    }

    static void register(ClassLoader loader) {
        // A UDF with createClassLoader/getClassLoader must not manufacture a trusted plugin loader.
        SecurityManager manager = System.getSecurityManager();
        if (manager != null) {
            manager.checkPermission(REGISTER);
        }
        PLUGINS.removeIf(reference -> reference.get() == null);
        PLUGINS.add(new WeakReference<>(loader));
    }

    /** Called before installing the policy; only a JDK interface crosses the plugin boundary. */
    public static Predicate<ProtectionDomain> trustedDomains() {
        // Resolve private JDK metadata now, never recursively from a permission check.
        UrlLoaderContext.initialize();
        return TrustedClassLoaders::isTrusted;
    }

    private static boolean registered(ClassLoader loader) {
        // ClassLoader subclasses may override equals/hashCode. Trust is an object identity,
        // not a user-overridable equality test, and weak references must not pin failed plugins.
        for (WeakReference<ClassLoader> reference : PLUGINS) {
            if (reference.get() == loader) {
                return true;
            }
        }
        return false;
    }

    private static boolean isTrusted(ProtectionDomain domain) {
        ClassLoader loader = domain.getClassLoader();
        if (loader == null || loader == SYSTEM || loader == PLATFORM || registered(loader)) {
            return true;
        }
        if (!(loader instanceof URLClassLoader)) {
            // A generator may be defined by a trusted JDBC/SDK secondary URL loader, not only
            // directly by a plugin. Follow its defining domain through the same origin check;
            // a generator implementation defined by restricted user code still fails that check.
            ProtectionDomain implementation = AccessController.doPrivileged(
                    (PrivilegedAction<ProtectionDomain>) () -> loader.getClass().getProtectionDomain());
            return isTrusted(implementation);
        }
        // JDBC and SDK loaders created by trusted plugins keep their normal permissions. The
        // creator context of a user-created URL loader still contains a restricted UDF domain.
        try {
            AccessControlContext creator = (AccessControlContext) UrlLoaderContext.CONTEXT.get(loader);
            creator.checkPermission(REGISTER);
            return true;
        } catch (SecurityException e) {
            return false;
        } catch (IllegalAccessException e) {
            throw new IllegalStateException("Cannot inspect a Java loader's creator context", e);
        }
    }

    private static final class UrlLoaderContext {
        private static final Field CONTEXT = contextField();

        private static void initialize() {
            // Class initialization resolves CONTEXT before the SecurityManager is installed.
        }

        private static Field contextField() {
            try {
                Field field = URLClassLoader.class.getDeclaredField("acc");
                field.setAccessible(true);
                return field;
            } catch (ReflectiveOperationException | RuntimeException e) {
                throw new IllegalStateException("Java UDF permissions require JDK 17 and "
                        + "--add-opens=java.base/java.net=ALL-UNNAMED at BE startup", e);
            }
        }
    }
}
