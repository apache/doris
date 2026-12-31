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

package org.apache.doris.regression.action

import java.util.regex.Pattern

import groovy.json.JsonSlurper
import groovy.transform.stc.ClosureParams
import groovy.transform.stc.FromString
import groovy.util.logging.Slf4j
import org.apache.doris.regression.suite.SuiteContext
import org.apache.doris.regression.util.JdbcUtils

@Slf4j
class ProfileAction implements SuiteAction {
    private static final long DEFAULT_PROFILE_WAIT_TIMEOUT_MS = 60000
    private static final long DEFAULT_PROFILE_WAIT_INTERVAL_MS = 500
    private static final String PROFILE_COMPLETION_STATE = "Profile Completion State:"
    private static final String PROFILE_LIST_COMPLETE = "COMPLETE"
    private static final String PROFILE_COMPLETE = "Profile Completion State: COMPLETE"

    private String tag
    private Runnable runCallback
    private Closure<String> check
    private SuiteContext context
    private InetSocketAddress profileAddress

    ProfileAction(SuiteContext context, String tag) {
        this.context = context
        this.tag = Objects.requireNonNull(tag, "tag can not be null")
    }

    ProfileAction(SuiteContext context) {
        this.context = context
        this.tag = null
    }

    /** Query profiles are local to the FE that executed the SQL. */
    ProfileAction(SuiteContext context, InetSocketAddress profileAddress) {
        this.context = context
        this.tag = null
        this.profileAddress = Objects.requireNonNull(profileAddress, "profileAddress can not be null")
    }

    void run(@ClosureParams(value = FromString, options = []) Runnable run) {
        runCallback = run
    }

    void check(
        @ClosureParams(value = FromString, options = ["String, Throwable"]) Closure check) {
        this.check = check
    }

    static List parseProfileRows(String body) {
        // The FE also returns HTTP 200 for errors. Its data field can contain sensitive text.
        def response
        try {
            response = new JsonSlurper().parseText(body)
        } catch (groovy.json.JsonException | IllegalArgumentException ignored) {
            throw new IllegalStateException("Invalid JSON from /rest/v1/query_profile")
        }
        if (!(response instanceof Map) || !(response.code instanceof Number)) {
            throw new IllegalStateException("Missing numeric code from /rest/v1/query_profile")
        }
        if (response.code != 0) {
            def reason = [1: "common error", 401: "unauthorized", 403: "bad request",
                          404: "not found", 500: "internal error", 503: "unavailable"][response.code]
            throw new IllegalStateException("Get profile list failed, FE code ${response.code} (${reason ?: 'unknown error'})")
        }
        if (!(response.data instanceof Map) || !(response.data.rows instanceof List)) {
            throw new IllegalStateException("Expected data.rows list from /rest/v1/query_profile")
        }
        return response.data.rows
    }

    List getProfileList() {
        def httpCli = new HttpCliAction(context)
        def addr = profileAddress ?: context.getFeHttpAddress()
        httpCli.endpoint("${addr.hostString}:${addr.port}")
        httpCli.uri("/rest/v1/query_profile")
        httpCli.op("get")
        httpCli.printResponse(false)

        httpCli.basicAuthorization(context.config.feHttpUser, context.config.feHttpPassword)
        List profileData = []
        httpCli.check { code, body ->
            if (code != 200) {
                throw new IllegalStateException("Get profile list failed, HTTP status: ${code}")
            }

            profileData = ProfileAction.parseProfileRows(body)
        }
        httpCli.run()
        return profileData
    }

    private String normalizeProfileText(String profileText) {
        // Convert HTML entities and actual NBSPs to regular spaces,
        // retain line breaks, and then compress multiple consecutive spaces into a single space.
        profileText = profileText.replace("&nbsp;", " ")
        profileText = profileText.replace("</br>", "\n")
        profileText = profileText.replace('\u00A0' as char, ' ' as char)
        return profileText.replaceAll(" {2,}", " ")
    }

    // The merged tree may omit counters that are only present on some scanners.
    // Use one representation only, and distinguish a missing counter from an explicit zero.
    static Long sumProfileCounter(String profile, String name) {
        int detail = profile.indexOf("DetailProfile(")
        int start = detail >= 0 ? detail : Math.max(0, profile.indexOf("MergedProfile:"))
        int end = profile.indexOf("Appendix:", start)
        String section = profile.substring(start, end < 0 ? profile.length() : end)
        def entries = section =~ /(?m)^\h*(?:-\h*)?${Pattern.quote(name)}:\h*(?:sum\h+)?([^\r\n]+)/
        Long total = null
        while (entries.find()) {
            // For a scaled value such as 1.024K (1024), use the exact integer.
            def value = entries.group(1) =~ /^(?:[\d.]+[KMBT]\s+\()?([\d,]+)/
            if (value.find()) {
                total = (total ?: 0L) + Long.parseLong(value.group(1).replace(",", ""))
            }
        }
        return total
    }

    boolean isProfileReady(String profileText, List<String> requiredContents = []) {
        if (profileText == null || profileText.isEmpty()) {
            return false
        }
        if (profileText.contains(PROFILE_COMPLETION_STATE) && !profileText.contains(PROFILE_COMPLETE)) {
            return false
        }
        return requiredContents == null || requiredContents.isEmpty()
                || requiredContents.every { profileText.contains(it) }
    }

    String getProfile(String profileId) {
        def profileCli = new HttpCliAction(context)
        def addr = profileAddress ?: context.getFeHttpAddress()
        profileCli.endpoint("${addr.hostString}:${addr.port}")
        profileCli.uri("/rest/v1/query_profile/${profileId}")
        profileCli.op("get")
        profileCli.printResponse(false)

        profileCli.basicAuthorization(context.config.feHttpUser, context.config.feHttpPassword)
        def result = [text: ""]
        profileCli.check { profileCode, profileResp ->
            if (profileCode != 200) {
                throw new IllegalStateException("Get profile failed, url: ${"/rest/v1/query_profile/${profileId}"}, code: ${profileCode}, body:\n${profileResp}")
            }

            def jsonSlurper2 = new JsonSlurper()
            def profileText = jsonSlurper2.parseText(profileResp).data
            result.text = normalizeProfileText(profileText)
        }
        profileCli.run()
        return result.text
    }

    String getProfile(String profileId, List<String> requiredContents, long timeoutMs = DEFAULT_PROFILE_WAIT_TIMEOUT_MS,
            long intervalMs = DEFAULT_PROFILE_WAIT_INTERVAL_MS) {
        return waitProfile({ getProfile(profileId) }, requiredContents, "Profile ${profileId}", timeoutMs, intervalMs)
    }

    String waitProfile(Closure<String> profileFetcher, List<String> requiredContents = [],
            String profileDescription = "Profile", long timeoutMs = DEFAULT_PROFILE_WAIT_TIMEOUT_MS,
            long intervalMs = DEFAULT_PROFILE_WAIT_INTERVAL_MS) {
        String profileText = ""
        long deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() <= deadline) {
            String currentProfileText = profileFetcher.call()
            if (currentProfileText != null && !currentProfileText.isEmpty()) {
                profileText = currentProfileText
            }
            if (isProfileReady(currentProfileText, requiredContents)) {
                return currentProfileText
            }
            log.info("{} is not ready, required contents: {}", profileDescription, requiredContents)
            Thread.sleep(intervalMs)
        }
        throw new IllegalStateException("${profileDescription} is not ready after ${timeoutMs} ms, " +
                "required contents: ${requiredContents}, last profile:\n${profileText}")
    }

    String getProfileBySql(String sqlPattern, List<String> requiredContents = [],
            long timeoutMs = DEFAULT_PROFILE_WAIT_TIMEOUT_MS, long intervalMs = DEFAULT_PROFILE_WAIT_INTERVAL_MS) {
        String profileId = ""
        String profileText = ""
        Throwable lastException = null
        long deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() <= deadline) {
            for (final def profileItem in getProfileList()) {
                if (profileItem["Sql Statement"].toString().contains(sqlPattern)) {
                    profileId = profileItem["Profile ID"].toString()
                    def profileCompletionState = profileItem["Profile Completion State"]?.toString()
                    if (profileCompletionState != null && profileCompletionState != PROFILE_LIST_COMPLETE) {
                        break
                    }
                    try {
                        profileText = getProfile(profileId)
                        lastException = null
                    } catch (Throwable t) {
                        lastException = t
                        log.info("Profile {} with sql pattern {} is not available yet: {}",
                                profileId, sqlPattern, t.getMessage())
                        break
                    }
                    if (isProfileReady(profileText, requiredContents)) {
                        return profileText
                    }
                    break
                }
            }
            if (profileId == "") {
                log.info("Profile with sql pattern {} is not found yet", sqlPattern)
            } else {
                log.info("Profile {} with sql pattern {} is not ready", profileId, sqlPattern)
            }
            Thread.sleep(intervalMs)
        }

        if (profileId == "") {
            throw new IllegalStateException("Missing profile with sql pattern: " + sqlPattern)
        }
        String message = "Profile ${profileId} with sql pattern ${sqlPattern} is not ready after ${timeoutMs} ms, " +
                "required contents: ${requiredContents}"
        if (lastException != null) {
            message += ", last error: ${lastException.getMessage()}"
        }
        throw new IllegalStateException("${message}, last profile:\n${profileText}")
    }

    @Override
    void run() {
        if (runCallback.is(null)) {
            throw new IllegalStateException("Missing tag")
        }
        if (check.is(null)) {
            throw new IllegalStateException("Missing check")
        }
        def conn = context.getConnection()
        try {
            JdbcUtils.executeToList(conn, "set enable_profile=true")

            Throwable exception = null
            try {
                this.runCallback.run()
            } catch (Throwable t) {
                exception = t
            }

            def httpCli = new HttpCliAction(context)
            def addr = profileAddress ?: context.getFeHttpAddress()
            httpCli.endpoint("${addr.hostString}:${addr.port}")
            httpCli.uri("/rest/v1/query_profile")
            httpCli.op("get")
            httpCli.printResponse(false)

            httpCli.basicAuthorization(context.config.feHttpUser, context.config.feHttpPassword)
            httpCli.check { code, body ->
                if (code != 200) {
                    throw new IllegalStateException("Get profile list failed, HTTP status: ${code}")
                }

                List profileData = ProfileAction.parseProfileRows(body)
                def canFindProfile = false;
                for (final def profileItem in profileData) {
                    if (profileItem["Sql Statement"].toString().contains(tag)) {
                        canFindProfile = true
                        def profileId = profileItem["Profile ID"].toString()

                        def profileCli = new HttpCliAction(context)
                        profileCli.endpoint("${addr.hostString}:${addr.port}")
                        profileCli.uri("/rest/v1/query_profile/${profileId}")
                        profileCli.op("get")
                        profileCli.printResponse(false)

                        profileCli.basicAuthorization(context.config.feHttpUser, context.config.feHttpPassword)
                        profileCli.check { profileCode, profileResp ->
                            if (profileCode != 200) {
                                throw new IllegalStateException("Get profile failed, url: ${"/rest/v1/query_profile/${profileId}"}, code: ${profileCode}, body:\n${profileResp}")
                            }

                            def jsonSlurper2 = new JsonSlurper()
                            def profileText = jsonSlurper2.parseText(profileResp).data
                            profileText = profileText.replace("&nbsp;", " ")
                            profileText = profileText.replace("</br>", "\n")
                            this.check(profileText, exception)
                        }
                        profileCli.run()

                        break
                    }
                }
                if (!canFindProfile) {
                    throw new IllegalStateException("Missing profile with tag: " + tag)
                }
            }
            httpCli.run()
        } finally {
            JdbcUtils.executeToList(conn, "set enable_profile=false")
        }
    }
}
