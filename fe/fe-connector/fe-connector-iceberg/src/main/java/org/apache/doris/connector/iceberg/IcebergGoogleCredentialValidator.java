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

package org.apache.doris.connector.iceberg;

import com.google.api.client.json.GenericJson;
import com.google.api.client.json.JsonObjectParser;
import com.google.api.client.json.gson.GsonFactory;

import java.io.IOException;
import java.io.StringReader;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Map;

/** Checks the JSON fields the Google SDK consumes without resolving credential sources. */
final class IcebergGoogleCredentialValidator {
    private static final String DEFAULT_TOKEN_ENDPOINT = "https://oauth2.googleapis.com/token";
    // Surfaces are built with enforcement off too; defer unsupported routing to the engine's port validator.
    private static final String UNMODELED_TOKEN_ENDPOINT = "unmodeled-google-credentials:0";

    private IcebergGoogleCredentialValidator() {
    }

    static void validate(Map<String, String> properties) {
        String json = properties.get("gcp.auth.credentials-json");
        // The SDK treats empty JSON as unset; ALTER uses it to fall back to a credential path or ADC.
        if (json == null || json.isEmpty()) {
            return;
        }
        GenericJson credential = parseCredential(json);
        // The SDK casts these fields to String; its JSON-null sentinel is also a non-String value.
        // Keep credential type, file and endpoint selection with the SDK, as existing catalogs require.
        for (String field : new String[] {"client_id", "client_email", "private_key", "private_key_id", "project_id",
                "token_uri", "quota_project_id", "universe_domain"}) {
            validateStringField(credential, field);
        }
        // UserCredentials casts these fields too; accepting a JSON number postpones failure until catalog use.
        String type = (String) credential.get("type");
        if ("authorized_user".equals(type) || "external_account_authorized_user".equals(type)) {
            for (String field : new String[] {"refresh_token", "client_secret"}) {
                validateStringField(credential, field);
            }
        }
        if ("authorized_user".equals(type)) {
            validateStringField(credential, "account");
        }
    }

    static List<String> ssrfTokenEndpoints(String json) {
        if (json == null || json.isEmpty()) {
            return List.of();
        }
        try {
            GenericJson credential = parseCredential(json);
            String type = (String) credential.get("type");
            boolean defaultTokenUri = "service_account".equals(type) || "authorized_user".equals(type);
            boolean externalUser = "external_account_authorized_user".equals(type);
            if (!defaultTokenUri && !externalUser && !"gdch_service_account".equals(type)) {
                // External and impersonated credentials can resolve several nested or discovered peers.
                return List.of(UNMODELED_TOKEN_ENDPOINT);
            }
            String field = externalUser ? "token_url" : "token_uri";
            Object value = credential.get(field);
            String endpoint;
            if ((defaultTokenUri && !credential.containsKey(field))
                    || ("authorized_user".equals(type) && "".equals(value))) {
                // The pinned SDK defaults missing token_uri; only UserCredentials also defaults an empty one.
                endpoint = DEFAULT_TOKEN_ENDPOINT;
            } else if (value instanceof String) {
                endpoint = (String) value;
            } else {
                return List.of(UNMODELED_TOKEN_ENDPOINT);
            }
            URI uri = new URI(endpoint);
            if (!("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
                    || uri.getRawAuthority() == null) {
                return List.of(UNMODELED_TOKEN_ENDPOINT);
            }
            return List.of(endpoint);
        } catch (IllegalArgumentException | URISyntaxException failure) {
            // Parser/URI messages can contain private keys or URL credentials; retain neither bytes nor causes.
            return List.of(UNMODELED_TOKEN_ENDPOINT);
        }
    }

    private static GenericJson parseCredential(String json) {
        GenericJson credential;
        try {
            // Use the SDK parser so duplicate fields have the same final type at validation and consumption.
            credential = new JsonObjectParser(GsonFactory.getDefaultInstance())
                    .parseAndClose(new StringReader(json), GenericJson.class);
        } catch (IOException | RuntimeException failure) {
            // Parser messages and causes may contain private keys; expose only the fixed property name.
            throw new IllegalArgumentException("Invalid gcp.auth.credentials-json");
        }
        if (credential == null || !(credential.get("type") instanceof String)) {
            throw new IllegalArgumentException("gcp.auth.credentials-json type must contain a string");
        }
        return credential;
    }

    private static void validateStringField(GenericJson credential, String field) {
        if (credential.containsKey(field) && !(credential.get(field) instanceof String)) {
            throw new IllegalArgumentException("gcp.auth.credentials-json " + field + " must contain a string");
        }
    }
}
