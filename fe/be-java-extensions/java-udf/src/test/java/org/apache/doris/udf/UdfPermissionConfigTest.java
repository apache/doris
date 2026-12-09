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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.NetPermission;
import java.net.SocketPermission;
import java.net.URLPermission;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.security.AllPermission;
import java.security.PermissionCollection;
import java.util.Arrays;
import java.util.PropertyPermission;

public class UdfPermissionConfigTest {
    @Test
    public void networkTargetsOnlyGrantOutboundConnections(@TempDir Path tmp) throws IOException {
        PermissionCollection permissions = networkPermissions(tmp, "false", "false",
                "127.0.0.1:3306,localhost:6379,[::1]:8080");
        Assertions.assertTrue(permissions.implies(new SocketPermission("127.0.0.1:3306", "connect")));
        Assertions.assertTrue(permissions.implies(new SocketPermission("127.0.0.1", "resolve")));
        Assertions.assertTrue(permissions.implies(new SocketPermission("localhost:6379", "connect")));
        Assertions.assertTrue(permissions.implies(new SocketPermission("[::1]:8080", "connect")));
        Assertions.assertFalse(permissions.implies(new SocketPermission("127.0.0.1:3307", "connect")));
        Assertions.assertFalse(permissions.implies(new SocketPermission("127.0.0.2:3306", "connect")));
        Assertions.assertFalse(permissions.implies(new SocketPermission("127.0.0.1:3306", "listen")));
        Assertions.assertFalse(permissions.implies(new SocketPermission("127.0.0.1:3306", "accept")));
        Assertions.assertFalse(permissions.implies(new NetPermission("accessUnixDomainSocket")));
    }

    @Test
    public void httpAndProxyPermissionsUseTheSameEndpoints(@TempDir Path tmp) throws IOException {
        PermissionCollection permissions = networkPermissions(tmp, "false", "false", "localhost:8080");
        for (String url : Arrays.asList("http://localhost:8080", "http://localhost:8080/",
                "http://localhost:8080/a/b?query=value", "https://localhost:8080/a/b")) {
            Assertions.assertTrue(permissions.implies(new URLPermission(url, "POST:X-Test")), url);
        }
        Assertions.assertTrue(permissions.implies(new URLPermission("socket://localhost:8080", "CONNECT")));
        Assertions.assertFalse(permissions.implies(new URLPermission("http://localhost:8081/a", "GET")));
        Assertions.assertFalse(permissions.implies(new URLPermission("http://127.0.0.2:8080/a", "GET")));
        Assertions.assertFalse(permissions.implies(new URLPermission("socket://localhost:8081", "CONNECT")));
        Assertions.assertFalse(permissions.implies(new URLPermission("ftp://localhost:8080/a", "GET")));
    }

    @Test
    public void broadSwitchesStillOverrideNetworkTargets(@TempDir Path tmp) throws IOException {
        PermissionCollection network = networkPermissions(tmp, "false", "true", "127.0.0.1:3306");
        Assertions.assertTrue(network.implies(new SocketPermission("127.0.0.2:9999", "connect,listen,accept")));
        Assertions.assertTrue(network.implies(new URLPermission("https://localhost:9999/-", "*:*")));
        Assertions.assertTrue(network.implies(new NetPermission("accessUnixDomainSocket")));
        PermissionCollection all = networkPermissions(tmp, "true", "false", "127.0.0.1:3306");
        Assertions.assertTrue(all.implies(new AllPermission()));
    }

    @Test
    public void emptyNetworkTargetsGrantNothing(@TempDir Path tmp) throws IOException {
        PermissionCollection permissions = networkPermissions(tmp, "false", "false", "");
        Assertions.assertFalse(permissions.implies(new SocketPermission("127.0.0.1:3306", "connect")));
        Assertions.assertFalse(permissions.implies(new URLPermission("http://localhost:8080/", "GET")));
    }

    @Test
    public void malformedNetworkTargetsFailEvenWithAllPermissions(@TempDir Path tmp) {
        for (String target : Arrays.asList("*", "*:3306", "*.example.com:3306", "localhost", "localhost:",
                "localhost:0", "localhost:65536", "localhost:-1", "localhost:1-65535", "localhost:abc",
                ":3306", "user@localhost:3306", "http://localhost:3306", "localhost:3306/path",
                "localhost:3306?query=x", "localhost:3306#fragment", "127.0.0.1/24:3306", "::1:3306",
                "[::1]", "[fe80::1%eth0]:3306", "localhost:3306,", "${MYSQL_HOST}:3306")) {
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> networkPermissions(tmp, "true", "true", target), target);
            Assertions.assertTrue(error.getMessage().contains("allow_network_connect_targets"), error.getMessage());
        }
    }

    private static PermissionCollection networkPermissions(Path tmp, String all, String network, String targets)
            throws IOException {
        Path file = tmp.resolve("network.properties");
        Files.write(file, ("allow_all_permissions=" + all + "\nallow_network_access=" + network
                + "\nallow_network_connect_targets=" + targets + "\n").getBytes(StandardCharsets.UTF_8));
        return UdfPermissionConfig.load(file).permissions();
    }

    @Test
    public void missingFilePreservesUnrestrictedPermissions(@TempDir Path tmp) {
        PermissionCollection permissions = UdfPermissionConfig.load(tmp.resolve("missing.properties")).permissions();
        Assertions.assertTrue(permissions.implies(new AllPermission()));
    }

    @Test
    public void emptyFileUsesUnrestrictedDefaults(@TempDir Path tmp) throws IOException {
        Path file = Files.createFile(tmp.resolve("empty.properties"));
        Assertions.assertTrue(UdfPermissionConfig.load(file).permissions().implies(new AllPermission()));
    }

    @Test
    public void brokenConfigurationSymlinkStillFails(@TempDir Path tmp) throws IOException {
        Path file = Files.createSymbolicLink(tmp.resolve("permissions.properties"), tmp.resolve("missing-target"));
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> UdfPermissionConfig.load(file));
        Assertions.assertInstanceOf(NoSuchFileException.class, error.getCause());
    }

    @Test
    public void existingFileAppliesExplicitRestrictions(@TempDir Path tmp) throws IOException {
        Path file = tmp.resolve("restricted.properties");
        Files.write(file, ("allow_all_permissions=false\nallow_system_property_reads=java.version\n")
                .getBytes(StandardCharsets.UTF_8));
        PermissionCollection permissions = UdfPermissionConfig.load(file).permissions();
        Assertions.assertTrue(permissions.implies(new PropertyPermission("java.version", "read")));
        Assertions.assertFalse(permissions.implies(new PropertyPermission("java.version", "write")));
        Assertions.assertFalse(permissions.implies(new AllPermission()));
    }

    @Test
    public void invalidBooleanStillFails(@TempDir Path tmp) throws IOException {
        Path file = tmp.resolve("invalid.properties");
        Files.write(file, "allow_all_permissions=invalid\n".getBytes(StandardCharsets.UTF_8));
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> UdfPermissionConfig.load(file));
        Assertions.assertTrue(error.getMessage().contains("allow_all_permissions"));
        Assertions.assertTrue(error.getMessage().contains(file.toString()));
    }

    @Test
    public void unknownSettingStillFailsWithAllPermissions(@TempDir Path tmp) throws IOException {
        Path file = tmp.resolve("unknown.properties");
        Files.write(file, "allow_all_permissions=true\nunknown_setting=true\n".getBytes(StandardCharsets.UTF_8));
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> UdfPermissionConfig.load(file));
        Assertions.assertTrue(error.getMessage().contains("Unknown permission setting: unknown_setting"));
    }

    @Test
    public void unreadableFileStillFails(@TempDir Path tmp) {
        // Opening a directory fails even when the test process can bypass filesystem access permissions.
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> UdfPermissionConfig.load(tmp));
        Assertions.assertInstanceOf(IOException.class, error.getCause());
        Assertions.assertTrue(error.getMessage().contains(tmp.toString()));
    }
}
