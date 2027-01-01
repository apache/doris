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
	"net/url"
	"strings"
)

const maskedHeaderValue = "***MASKED***"

func parseURL(raw string) (*url.URL, error) {
	if raw == "" {
		return nil, nil
	}
	parsedUrl, err := url.Parse(raw)
	if err == nil && strings.HasPrefix(parsedUrl.Scheme, "http") {
		return parsedUrl, err
	}
	// Proxy was bogus. Try prepending "http://" to it and
	// see if that parses correctly.
	return url.Parse("http://" + raw)
}

func isSensitiveHeader(name string) bool {
	return strings.EqualFold(name, "Authorization") ||
		strings.EqualFold(name, "Proxy-Authorization") ||
		strings.EqualFold(name, "Cookie") ||
		strings.EqualFold(name, "Set-Cookie") ||
		strings.EqualFold(name, "token") ||
		strings.EqualFold(name, "Auth-Token")
}

func sanitizeHeaders(headers map[string]string) map[string]string {
	sanitized := make(map[string]string, len(headers))
	for k, v := range headers {
		if isSensitiveHeader(k) {
			sanitized[k] = maskedHeaderValue
		} else {
			sanitized[k] = v
		}
	}
	return sanitized
}

func sanitizeURL(raw string) string {
	if raw == "" {
		return ""
	}
	toParse := raw
	if !strings.Contains(raw, "://") {
		toParse = "http://" + raw
	}
	parsed, err := url.Parse(toParse)
	if err == nil && parsed != nil {
		if parsed.User == nil {
			return raw
		}
		return parsed.Redacted()
	}
	// Fallback for malformed URLs that still embed credentials in the authority segment.
	prefix := ""
	rest := raw
	if schemeIdx := strings.Index(raw, "://"); schemeIdx != -1 {
		prefix = raw[:schemeIdx+3]
		rest = raw[schemeIdx+3:]
	}
	authEnd := strings.IndexAny(rest, "/?#")
	if authEnd == -1 {
		authEnd = len(rest)
	}
	authority := rest[:authEnd]
	if atIdx := strings.LastIndex(authority, "@"); atIdx != -1 {
		if colonIdx := strings.Index(authority[:atIdx], ":"); colonIdx != -1 {
			return prefix + authority[:colonIdx+1] + "xxxxx" + rest[atIdx:]
		}
	}
	return raw
}
