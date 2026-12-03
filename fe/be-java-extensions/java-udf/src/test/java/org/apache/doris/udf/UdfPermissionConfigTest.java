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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.security.AllPermission;
import java.security.PermissionCollection;
import java.util.PropertyPermission;

public class UdfPermissionConfigTest {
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
