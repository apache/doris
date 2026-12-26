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

package org.apache.doris.persist;

import org.apache.doris.common.LdapConfig;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.util.SymmetricEncryption;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.persist.gson.GsonUtils;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Base64;

public class LdapInfoTest {
    private static final String PLACEHOLDER = "test-bind-placeholder";
    private final String originalKeyFile = LdapConfig.ldap_password_encryption_key_file;

    @TempDir
    Path tempDir;

    @AfterEach
    void restoreKeyFile() {
        LdapConfig.ldap_password_encryption_key_file = originalKeyFile;
    }

    @Test
    void testSeparateKeyAndKeylessJournalReplay() throws IOException {
        Path key = configureKey("key");
        LdapInfo info = new LdapInfo(PLACEHOLDER);
        assertSealed(serialize(info));
        byte[] secondWrite = serialize(new LdapInfo(PLACEHOLDER));
        Assertions.assertNotEquals(readJson(serialize(info)).get("iv"), readJson(secondWrite).get("iv"));

        JournalEntity entity = new JournalEntity();
        entity.setOpCode(OperationType.OP_SET_LDAP_PASSWORD);
        entity.setData(info);
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(buffer)) {
            entity.write(output);
        }
        LdapConfig.ldap_password_encryption_key_file = "";
        JournalEntity replayed = new JournalEntity();
        try (DataInputStream input = input(buffer.toByteArray())) {
            replayed.readFields(input);
        }
        LdapInfo replayedInfo = (LdapInfo) replayed.getData();
        Assertions.assertTrue(replayedInfo.isValid());
        Assertions.assertThrows(IOException.class, replayedInfo::decryptPassword);

        LdapConfig.ldap_password_encryption_key_file = key.toString();
        Assertions.assertEquals(PLACEHOLDER, replayedInfo.decryptPassword());
        configureKey("different-key");
        Assertions.assertThrows(IOException.class, replayedInfo::decryptPassword);
    }

    @Test
    void testLegacyCheckpointUpgrade() throws IOException {
        LdapConfig.ldap_password_encryption_key_file = "";
        LdapInfo legacy = readLegacyPlaceholder();
        Assertions.assertTrue(legacy.isValid());
        Assertions.assertEquals(PLACEHOLDER, legacy.decryptPassword());
        Assertions.assertEquals(PLACEHOLDER, read(serialize(legacy)).decryptPassword());

        configureKey("key");
        byte[] sealedImage = serialize(legacy);
        assertSealed(sealedImage);
        Assertions.assertEquals(PLACEHOLDER, read(sealedImage).decryptPassword());
    }

    @Test
    void testNewCredentialRequiresConfiguredKey() throws IOException {
        LdapConfig.ldap_password_encryption_key_file = "";
        Assertions.assertThrows(IOException.class, () -> new LdapInfo(PLACEHOLDER));
        Path invalidKey = Files.writeString(tempDir.resolve("invalid-key"), "aW52YWxpZA==");
        LdapConfig.ldap_password_encryption_key_file = invalidKey.toString();
        Assertions.assertThrows(IOException.class, () -> new LdapInfo(PLACEHOLDER));
    }

    private Path configureKey(String name) throws IOException {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        Path file = Files.writeString(tempDir.resolve(name), Base64.getEncoder().encodeToString(key) + "\n");
        LdapConfig.ldap_password_encryption_key_file = file.toString();
        return file;
    }

    private static LdapInfo readLegacyPlaceholder() throws IOException {
        byte[] key = SymmetricEncryption.generateKey();
        byte[] iv = SymmetricEncryption.generateIv();
        JsonObject record = new JsonObject();
        record.addProperty("ldapPasswd", SymmetricEncryption.encrypt(PLACEHOLDER, key, iv));
        record.add("secretKey", GsonUtils.GSON.toJsonTree(key));
        record.add("iv", GsonUtils.GSON.toJsonTree(iv));
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(buffer)) {
            Text.writeString(output, record.toString());
        }
        return read(buffer.toByteArray());
    }

    private static byte[] serialize(LdapInfo info) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(buffer)) {
            info.write(output);
        }
        return buffer.toByteArray();
    }

    private static LdapInfo read(byte[] bytes) throws IOException {
        try (DataInputStream input = input(bytes)) {
            return LdapInfo.read(input);
        }
    }

    private static JsonObject readJson(byte[] bytes) throws IOException {
        try (DataInputStream input = input(bytes)) {
            return JsonParser.parseString(Text.readString(input)).getAsJsonObject();
        }
    }

    private static void assertSealed(byte[] bytes) throws IOException {
        JsonObject record = readJson(bytes);
        Assertions.assertTrue(record.has("ldapPasswdV2"));
        Assertions.assertTrue(record.has("iv"));
        Assertions.assertFalse(record.has("secretKey"));
        Assertions.assertFalse(record.has("ldapPasswd"));
        Assertions.assertFalse(record.toString().contains(PLACEHOLDER));
    }

    private static DataInputStream input(byte[] bytes) {
        return new DataInputStream(new ByteArrayInputStream(bytes));
    }
}
