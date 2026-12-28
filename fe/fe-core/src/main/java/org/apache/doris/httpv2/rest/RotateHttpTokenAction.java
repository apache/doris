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

package org.apache.doris.httpv2.rest;

import org.apache.doris.httpv2.HttpTokenManager;
import org.apache.doris.httpv2.entity.ResponseEntityBuilder;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import jakarta.servlet.http.HttpServletRequest;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RestController;

import java.util.Collections;

/**
 * Node-local POST /api/rotate_http_token endpoint for FE.
 * Authenticates exclusively via query parameter `?token=<token>`.
 * Optional JSON body accepts `{"grace_period_seconds": <non-negative int>}` (defaults to 10800s).
 */
@RestController
public class RotateHttpTokenAction {
    private static final Logger LOG = LogManager.getLogger(RotateHttpTokenAction.class);

    @RequestMapping(path = "/api/rotate_http_token", method = RequestMethod.POST)
    public ResponseEntity rotateHttpToken(
            HttpServletRequest request,
            @RequestBody(required = false) String requestBody) {
        String token = request.getParameter("token");
        if (!HttpTokenManager.getInstance().verify(token)) {
            LOG.warn("Rejected rotate_http_token request: unauthorized");
            return ResponseEntityBuilder.unauthorized("incorrect token");
        }

        long gracePeriodSeconds;
        try {
            gracePeriodSeconds = parseGracePeriodSeconds(requestBody);
        } catch (IllegalArgumentException e) {
            return ResponseEntityBuilder.badRequest(e.getMessage());
        }

        HttpTokenManager.RotateResult res = HttpTokenManager.getInstance().rotate(gracePeriodSeconds);
        if (!res.ok) {
            return res.badRequest
                    ? ResponseEntityBuilder.badRequest(res.errorMsg)
                    : ResponseEntityBuilder.internalError(res.errorMsg);
        }
        return ResponseEntityBuilder.ok(res.previousExpireAtMs > 0L
                ? Collections.singletonMap("previous_expire_at_ms", String.valueOf(res.previousExpireAtMs))
                : Collections.emptyMap());
    }

    private static long parseGracePeriodSeconds(String body) {
        if (body == null || body.trim().isEmpty()) {
            return HttpTokenManager.DEFAULT_GRACE_PERIOD_SECONDS;
        }
        JsonElement root;
        try {
            root = JsonParser.parseString(body);
        } catch (Exception e) {
            throw new IllegalArgumentException("invalid request JSON");
        }
        if (root == null || !root.isJsonObject()) {
            throw new IllegalArgumentException("invalid request JSON");
        }
        JsonObject obj = root.getAsJsonObject();
        if (!obj.has("grace_period_seconds")) {
            return HttpTokenManager.DEFAULT_GRACE_PERIOD_SECONDS;
        }
        JsonElement elem = obj.get("grace_period_seconds");
        if (elem == null || !elem.isJsonPrimitive() || !elem.getAsJsonPrimitive().isNumber()) {
            throw new IllegalArgumentException("grace_period_seconds must be an integer");
        }
        String raw = elem.getAsString();
        if (!raw.matches("\\d+")) {
            throw new IllegalArgumentException("invalid grace_period_seconds");
        }
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid grace_period_seconds");
        }
    }
}
