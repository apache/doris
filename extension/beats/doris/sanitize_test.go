/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package doris

import (
	"encoding/base64"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSanitizeHeaders(t *testing.T) {
	rawBasic := "Basic " + base64.StdEncoding.EncodeToString([]byte("doris_user:s3cr3t_p@ss!"))
	headers := map[string]string{
		"Expect":              "100-continue",
		"Content-Type":        "text/plain;charset=utf-8",
		"format":              "json",
		"read_json_by_line":   "true",
		"Authorization":       rawBasic,
		"authorization":       "Basic b3RoZXI=",
		"AUTHORIZATION":       "Basic dXBwZXI=",
		"Proxy-Authorization": "Basic cHJveHk=",
		"Cookie":              "session=secret",
		"Set-Cookie":          "session=secret",
		"token":               "cluster-secret-token",
		"Auth-Token":          "auth-secret-token",
	}

	sanitized := sanitizeHeaders(headers)

	require.Equal(t, "100-continue", sanitized["Expect"])
	require.Equal(t, "text/plain;charset=utf-8", sanitized["Content-Type"])
	require.Equal(t, "json", sanitized["format"])
	require.Equal(t, "true", sanitized["read_json_by_line"])

	require.Equal(t, maskedHeaderValue, sanitized["Authorization"])
	require.Equal(t, maskedHeaderValue, sanitized["authorization"])
	require.Equal(t, maskedHeaderValue, sanitized["AUTHORIZATION"])
	require.Equal(t, maskedHeaderValue, sanitized["Proxy-Authorization"])
	require.Equal(t, maskedHeaderValue, sanitized["Cookie"])
	require.Equal(t, maskedHeaderValue, sanitized["Set-Cookie"])
	require.Equal(t, maskedHeaderValue, sanitized["token"])
	require.Equal(t, maskedHeaderValue, sanitized["Auth-Token"])

	// Original headers must remain untouched for outbound HTTP requests.
	require.Equal(t, rawBasic, headers["Authorization"])
	require.Equal(t, "cluster-secret-token", headers["token"])
}

func TestSanitizeURL(t *testing.T) {
	require.Equal(t, "", sanitizeURL(""))
	require.Equal(t, "localhost:8030", sanitizeURL("localhost:8030"))
	require.Equal(t, "http://fe1:8030/api", sanitizeURL("http://fe1:8030/api"))

	redactedHTTP := sanitizeURL("http://root:s3cr3t@fe1:8030/api")
	require.NotContains(t, redactedHTTP, "s3cr3t")
	require.Contains(t, redactedHTTP, "fe1:8030/api")

	redactedNoScheme := sanitizeURL("root:s3cr3t@fe1:8030")
	require.NotContains(t, redactedNoScheme, "s3cr3t")
	require.Contains(t, redactedNoScheme, "fe1:8030")

	redactedMalformed := sanitizeURL("http://root:s3cr3t@p@ss@bad host:8030")
	require.NotContains(t, redactedMalformed, "s3cr3t")
	require.NotContains(t, redactedMalformed, "p@ss")
	require.Contains(t, redactedMalformed, "bad host:8030")

	redactedMalformedWithQueryAt := sanitizeURL("http://root:s3cr3t@bad host:8030/api?email=a@b")
	require.NotContains(t, redactedMalformedWithQueryAt, "s3cr3t")
	require.Contains(t, redactedMalformedWithQueryAt, "bad host:8030/api?email=a@b")
}

func TestClientAndSettingsStringMasksSensitiveInfo(t *testing.T) {
	rawPass := "s3cr3t_p@ss!"
	encodedBasic := base64.StdEncoding.EncodeToString([]byte("doris_user:" + rawPass))

	cfg := config{
		User:     "doris_user",
		Password: rawPass,
		Headers: map[string]string{
			"format":        "json",
			"authorization": "Basic b3RoZXJfc2VjcmV0",
			"token":         "cluster-secret-token",
			"Auth-Token":    "auth-secret-token",
		},
	}
	headers := cfg.createHeaders()

	settings := clientSettings{
		URLPrefix:   "http://root:url_secret@fe1:8030/api",
		Timeout:     30 * time.Second,
		Headers:     headers,
		Database:    "test_db",
		LabelPrefix: "beats",
	}

	c := &client{
		urlPrefix:   settings.URLPrefix,
		headers:     headers,
		database:    settings.Database,
		labelPrefix: settings.LabelPrefix,
	}

	for _, rendered := range []string{settings.String(), c.String()} {
		require.Contains(t, rendered, "Authorization:"+maskedHeaderValue)
		require.Contains(t, rendered, "authorization:"+maskedHeaderValue)
		require.Contains(t, rendered, "token:"+maskedHeaderValue)
		require.Contains(t, rendered, "Auth-Token:"+maskedHeaderValue)
		require.Contains(t, rendered, "format:json")
		require.Contains(t, rendered, "/test_db/{table}/_stream_load")

		require.NotContains(t, rendered, rawPass)
		require.NotContains(t, rendered, encodedBasic)
		require.NotContains(t, rendered, "b3RoZXJfc2VjcmV0")
		require.NotContains(t, rendered, "cluster-secret-token")
		require.NotContains(t, rendered, "auth-secret-token")
		require.NotContains(t, rendered, "url_secret")
	}

	// Outbound headers must keep real credentials.
	require.Equal(t, "Basic "+encodedBasic, c.headers["Authorization"])
	require.Equal(t, "cluster-secret-token", c.headers["token"])
}
