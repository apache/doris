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
import org.apache.doris.common.io.Writable;
import org.apache.doris.common.util.SymmetricEncryption;
import org.apache.doris.persist.gson.GsonUtils;

import com.google.gson.annotations.SerializedName;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Base64;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

public class LdapInfo implements Writable {
    private static final int KEY_BYTES = 32;
    private static final int NONCE_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final SecureRandom RANDOM = new SecureRandom();

    // Keep the legacy fields for existing images and edit logs. New records populate only ldapPasswdV2 and iv.
    @SerializedName(value = "ldapPasswd")
    private String ldapPasswdEncrypted;

    @SerializedName(value = "secretKey")
    private byte[] legacySecretKey;

    @SerializedName(value = "iv")
    private byte[] iv;

    @SerializedName(value = "ldapPasswdV2")
    private String sealedPassword;

    public LdapInfo() {}

    public LdapInfo(String ldapPasswd) throws IOException {
        iv = new byte[NONCE_BYTES];
        RANDOM.nextBytes(iv);
        sealedPassword = Base64.getEncoder().encodeToString(
                crypt(Cipher.ENCRYPT_MODE, ldapPasswd.getBytes(StandardCharsets.UTF_8)));
    }

    public boolean isValid() {
        return sealedPassword == null ? isLegacyValid() : iv != null && iv.length == NONCE_BYTES;
    }

    private boolean isLegacyValid() {
        return ldapPasswdEncrypted != null && legacySecretKey != null && iv != null;
    }

    public String decryptPassword() throws IOException {
        try {
            if (sealedPassword == null) {
                return SymmetricEncryption.decrypt(ldapPasswdEncrypted, legacySecretKey, iv);
            }
            return new String(crypt(Cipher.DECRYPT_MODE, Base64.getDecoder().decode(sealedPassword)),
                    StandardCharsets.UTF_8);
        } catch (RuntimeException e) {
            throw new IOException("Invalid LDAP bind password metadata", e);
        }
    }

    private byte[] crypt(int mode, byte[] value) throws IOException {
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(mode, new SecretKeySpec(readKey(), "AES"), new GCMParameterSpec(TAG_BITS, iv));
            return cipher.doFinal(value);
        } catch (GeneralSecurityException e) {
            throw new IOException("Unable to process encrypted LDAP bind password", e);
        }
    }

    private static byte[] readKey() throws IOException {
        String keyFile = LdapConfig.ldap_password_encryption_key_file;
        if (keyFile.isEmpty()) {
            throw new IOException(
                    "Set ldap_password_encryption_key_file on all FEs before protecting the LDAP password");
        }
        byte[] key;
        try {
            key = Base64.getDecoder().decode(Files.readString(Path.of(keyFile)).strip());
        } catch (IOException | IllegalArgumentException e) {
            throw new IOException("Unable to read LDAP bind password encryption key", e);
        }
        if (key.length != KEY_BYTES) {
            throw new IOException("LDAP bind password encryption key must contain 32 bytes in Base64");
        }
        return key;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        LdapInfo info = this;
        // Seal legacy state in the next checkpoint after the shared key has been configured.
        if (sealedPassword == null && isLegacyValid() && !LdapConfig.ldap_password_encryption_key_file.isEmpty()) {
            info = new LdapInfo(decryptPassword());
        }
        Text.writeString(out, GsonUtils.GSON.toJson(info));
    }

    public static LdapInfo read(DataInput in) throws IOException {
        String json = Text.readString(in);
        return GsonUtils.GSON.fromJson(json, LdapInfo.class);
    }
}
