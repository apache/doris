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

import java.io.FilePermission;
import java.io.IOException;
import java.io.Reader;
import java.net.NetPermission;
import java.net.SocketPermission;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLPermission;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.AllPermission;
import java.security.Permission;
import java.security.PermissionCollection;
import java.security.Permissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.PropertyPermission;
import java.util.Set;

/** Fixed operator allow settings, parsed once into a read-only permission collection. */
final class UdfPermissionConfig {
    private static final String FILE_NAME = "java_udf_security.properties";
    private final PermissionCollection permissions;

    private UdfPermissionConfig(PermissionCollection permissions) {
        this.permissions = permissions;
    }

    static UdfPermissionConfig loadConfigured() {
        String home = System.getenv("DORIS_HOME");
        if (home == null || home.isEmpty()) {
            throw new IllegalArgumentException("Set DORIS_HOME to locate the Java UDF permission file");
        }
        // start_be.sh sets DORIS_HOME to the deployed BE root, e.g. output/be, not output.
        return load(Paths.get(home, "conf", FILE_NAME));
    }

    static UdfPermissionConfig load(Path path) {
        Properties properties = new Properties();
        try {
            try (Reader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
                properties.load(reader);
            } catch (NoSuchFileException e) {
                // A configured symlink with a missing target is still an error.
                if (Files.isSymbolicLink(path)) {
                    throw e;
                }
                // Upgrades that retain conf/ have no permission file; keep the compatibility defaults.
            }
            boolean allowAll = booleanSetting(properties, "allow_all_permissions", true);
            Permissions granted = new Permissions();
            Set<String> allowedTypes = new HashSet<>();
            parsePermissions(properties, granted, allowedTypes);
            if (!properties.isEmpty()) {
                throw new IllegalArgumentException("Unknown permission setting: "
                        + properties.stringPropertyNames().iterator().next());
            }
            // Parse and validate every setting even when AllPermission overrides individual grants.
            if (allowAll) {
                granted.add(new AllPermission());
            }
            return new UdfPermissionConfig(new ConfiguredPermissions(granted, allowedTypes));
        } catch (IOException | IllegalArgumentException e) {
            throw new IllegalArgumentException("Cannot load Java UDF permissions from " + path + ": "
                    + e.getMessage(), e);
        }
    }

    PermissionCollection permissions() {
        return permissions;
    }

    private static void parsePermissions(Properties properties, Permissions granted, Set<String> allowedTypes) {
        if (booleanSetting(properties, "allow_process_execution", false)) {
            granted.add(new FilePermission("<<ALL FILES>>", "execute"));
        }
        if (booleanSetting(properties, "allow_network_access", false)) {
            allowedTypes.add("java.net.SocketPermission");
            allowedTypes.add("java.net.URLPermission");
            granted.add(new NetPermission("accessUnixDomainSocket"));
        }
        addNetworkConnectTargets(properties, granted);
        addPaths(properties, granted, "allow_file_read_paths", "read");
        addPaths(properties, granted, "allow_file_write_paths", "write,delete");
        addPaths(properties, granted, "allow_file_readlink_paths", "readlink");
        for (String name : listSetting(properties, "allow_environment_variables")) {
            if (!"*".equals(name) && name.contains("*")) {
                throw new IllegalArgumentException("allow_environment_variables requires exact names or *");
            }
            granted.add(new RuntimePermission("getenv." + name));
        }
        addProperties(properties, granted, "allow_system_property_reads", "read");
        addProperties(properties, granted, "allow_system_property_writes", "write");
        if (booleanSetting(properties, "allow_privileged_reflection", false)) {
            allowedTypes.add("java.lang.reflect.ReflectPermission");
            granted.add(new RuntimePermission("accessDeclaredMembers"));
        }
        if (booleanSetting(properties, "allow_network_information", false)) {
            granted.add(new NetPermission("getNetworkInformation"));
        }
        addRuntimeSwitch(properties, granted, "allow_process_management",
                "manageProcess");
        addRuntimeSwitch(properties, granted, "allow_file_system_attributes",
                "getFileSystemAttributes");
        addRuntimeSwitch(properties, granted, "allow_preferences_access",
                "preferences");
        addRuntimeSwitch(properties, granted, "allow_jvm_exit",
                "exitVM.*");
        addRuntimeSwitch(properties, granted, "allow_native_library_loading",
                "loadLibrary.*");
        addRuntimeSwitch(properties, granted, "allow_shutdown_hooks",
                "shutdownHooks");
        addRuntimeSwitch(properties, granted, "allow_standard_io_changes",
                "setIO");
        addRuntimeSwitch(properties, granted, "allow_file_descriptor_access",
                "readFileDescriptor", "writeFileDescriptor");
        addRuntimeSwitch(properties, granted, "allow_classloader_creation",
                "createClassLoader");
        addRuntimeSwitch(properties, granted, "allow_classloader_access",
                "getClassLoader", "setContextClassLoader", "enableContextClassLoaderOverride", "closeClassLoader");
        addRuntimeSwitch(properties, granted, "allow_class_definition",
                "defineClass");
        addRuntimeSwitch(properties, granted, "allow_thread_control",
                "modifyThread", "modifyThreadGroup", "stopThread", "setDefaultUncaughtExceptionHandler");
        addRuntimeSwitch(properties, granted, "allow_runtime_inspection",
                "getStackTrace", "getStackWalkerWithClassReference", "getProtectionDomain", "accessSystemModules");
        addRuntimeSwitch(properties, granted, "allow_global_factory_changes",
                "setFactory");
        addRuntimeSwitch(properties, granted, "allow_security_manager_changes",
                "setSecurityManager", "createSecurityManager");

        addTypeSwitch(properties, allowedTypes, "allow_security_policy_access",
                "java.security.SecurityPermission");
        addTypeSwitch(properties, allowedTypes, "allow_file_links",
                "java.nio.file.LinkPermission");
        addTypeSwitch(properties, allowedTypes, "allow_network_configuration_access",
                "java.net.NetPermission");
        addTypeSwitch(properties, allowedTypes, "allow_tls_configuration_access",
                "javax.net.ssl.SSLPermission");
        addTypeSwitch(properties, allowedTypes, "allow_extended_socket_options",
                "jdk.net.NetworkPermission");
        addTypeSwitch(properties, allowedTypes, "allow_authentication_access",
                "javax.security.auth.AuthPermission");
        addTypeSwitch(properties, allowedTypes, "allow_private_credential_reads",
                "javax.security.auth.PrivateCredentialPermission");
        addTypeSwitch(properties, allowedTypes, "allow_kerberos_service_access",
                "javax.security.auth.kerberos.ServicePermission");
        addTypeSwitch(properties, allowedTypes, "allow_kerberos_delegation",
                "javax.security.auth.kerberos.DelegationPermission");
        addTypeSwitch(properties, allowedTypes, "allow_kerberos_context_access",
                "com.sun.security.jgss.InquireSecContextPermission");
        addTypeSwitch(properties, allowedTypes, "allow_jvm_management_access",
                "java.lang.management.ManagementPermission");
        addTypeSwitch(properties, allowedTypes, "allow_jmx_access",
                "javax.management.MBeanPermission",
                "javax.management.MBeanServerPermission", "javax.management.MBeanTrustPermission",
                "javax.management.remote.SubjectDelegationPermission");
        addTypeSwitch(properties, allowedTypes, "allow_jvm_attach",
                "com.sun.tools.attach.AttachPermission");
        addTypeSwitch(properties, allowedTypes, "allow_jvm_debugging",
                "com.sun.jdi.JDIPermission");
        addTypeSwitch(properties, allowedTypes, "allow_flight_recorder",
                "jdk.jfr.FlightRecorderPermission");
        addTypeSwitch(properties, allowedTypes, "allow_serialization_customization",
                "java.io.SerializablePermission");
        addTypeSwitch(properties, allowedTypes, "allow_logging_changes",
                "java.util.logging.LoggingPermission");
        addTypeSwitch(properties, allowedTypes, "allow_jdbc_management",
                "java.sql.SQLPermission");
        addTypeSwitch(properties, allowedTypes, "allow_desktop_access",
                "java.awt.AWTPermission");
        addTypeSwitch(properties, allowedTypes, "allow_audio_access",
                "javax.sound.sampled.AudioPermission");
        addTypeSwitch(properties, allowedTypes, "allow_smartcard_access",
                "javax.smartcardio.CardPermission");
    }

    private static void addNetworkConnectTargets(Properties properties, Permissions granted) {
        String key = "allow_network_connect_targets";
        for (String target : listSetting(properties, key)) {
            URI endpoint;
            try {
                endpoint = new URI("socket://" + target);
            } catch (URISyntaxException e) {
                throw new IllegalArgumentException(key + " requires host:port or [IPv6]:port: " + target, e);
            }
            if (endpoint.getHost() == null || endpoint.getPort() < 1 || endpoint.getPort() > 65535
                    || endpoint.getUserInfo() != null || !endpoint.getRawPath().isEmpty()
                    || endpoint.getRawQuery() != null || endpoint.getRawFragment() != null
                    || target.contains("%")) {
                throw new IllegalArgumentException(key + " requires host:port or [IPv6]:port"
                        + " with a single port from 1 to 65535: " + target);
            }
            // The JDK implies resolve from connect; listen/accept/Unix-domain access stay denied.
            granted.add(new SocketPermission(target, "connect"));
            for (String scheme : Arrays.asList("http", "https")) {
                // Empty URL paths and all paths below '/' are distinct URLPermission cases.
                granted.add(new URLPermission(scheme + "://" + target, "*:*"));
                granted.add(new URLPermission(scheme + "://" + target + "/-", "*:*"));
            }
            // HttpClient checks both the destination URL and an explicitly configured proxy.
            granted.add(new URLPermission("socket://" + target, "CONNECT"));
        }
    }

    private static void addRuntimeSwitch(Properties properties, Permissions granted, String key, String... names) {
        if (booleanSetting(properties, key, false)) {
            for (String name : names) {
                granted.add(new RuntimePermission(name));
            }
        }
    }

    private static void addTypeSwitch(Properties properties, Set<String> allowedTypes, String key, String... types) {
        if (booleanSetting(properties, key, false)) {
            // Match actual permission types without loading optional JDK modules during parsing.
            allowedTypes.addAll(Arrays.asList(types));
        }
    }

    private static void addProperties(Properties properties, Permissions granted, String key, String actions) {
        for (String name : listSetting(properties, key)) {
            if (name.contains("*") && !"*".equals(name)
                    && (!name.endsWith(".*") || name.indexOf('*') != name.length() - 1)) {
                throw new IllegalArgumentException(key + " requires exact names, a trailing .* or *");
            }
            granted.add(new PropertyPermission(name, actions));
        }
    }

    private static void addPaths(Properties properties, Permissions granted, String key, String actions) {
        for (String value : listSetting(properties, key)) {
            if ("*".equals(value)) {
                granted.add(new FilePermission("<<ALL FILES>>", actions));
            } else {
                Path path = Paths.get(value).normalize();
                if (!path.isAbsolute() || value.contains("*") || path.endsWith("-")) {
                    throw new IllegalArgumentException(key + " requires absolute paths or a single *: " + value);
                }
                String name = path.toString();
                granted.add(new FilePermission(name, actions));
                granted.add(new FilePermission(name.endsWith("/") ? name + "-" : name + "/-", actions));
            }
        }
    }

    private static boolean booleanSetting(Properties properties, String key, boolean defaultValue) {
        String value = properties.getProperty(key, Boolean.toString(defaultValue)).trim();
        properties.remove(key);
        if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
            throw new IllegalArgumentException(key + " must be true or false");
        }
        return Boolean.parseBoolean(value);
    }

    private static List<String> listSetting(Properties properties, String key) {
        String value = properties.getProperty(key, "").trim();
        properties.remove(key);
        if (value.isEmpty()) {
            return Collections.emptyList();
        }
        List<String> values = new ArrayList<>();
        for (String item : value.split(",", -1)) {
            if (item.trim().isEmpty()) {
                throw new IllegalArgumentException(key + " contains an empty list item");
            }
            if (item.contains("${")) {
                throw new IllegalArgumentException(key + " does not support variable expansion");
            }
            values.add(item.trim());
        }
        if (values.size() > 1 && values.contains("*")) {
            throw new IllegalArgumentException(key + " must use * alone");
        }
        return values;
    }

    /** Explicit grants plus whole-type switches for permissions without wildcard constructors. */
    private static final class ConfiguredPermissions extends PermissionCollection {
        private static final long serialVersionUID = 1L;
        private final Permissions granted;
        private final Set<String> allowedTypes;

        private ConfiguredPermissions(Permissions granted, Set<String> allowedTypes) {
            granted.setReadOnly();
            this.granted = granted;
            this.allowedTypes = Collections.unmodifiableSet(new HashSet<>(allowedTypes));
            setReadOnly();
        }

        @Override
        public void add(Permission permission) {
            throw new SecurityException("Java UDF permissions are immutable");
        }

        @Override
        public boolean implies(Permission permission) {
            if (granted.implies(permission)) {
                return true;
            }
            for (Class<?> type = permission.getClass(); type != Permission.class; type = type.getSuperclass()) {
                if (allowedTypes.contains(type.getName())) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public Enumeration<Permission> elements() {
            // Whole-type switches are evaluated by implies(), without constructing optional classes.
            return granted.elements();
        }
    }
}
