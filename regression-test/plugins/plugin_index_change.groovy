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

import org.apache.doris.regression.suite.Suite
import org.apache.doris.regression.util.Http

import groovy.json.JsonSlurper
import org.awaitility.core.ConditionTimeoutException
import java.sql.SQLException
import java.util.regex.Matcher;
import java.util.regex.Pattern;

def delta_time = 1000

// Use the FE roster even while a restarting BE reports a local BE_ID of zero.
// A standalone TOKENIZE can run on any queryable BE in shared-nothing mode.
def analyzerBackends = { Suite suite ->
    def candidates = suite.sql_return_maparray("SHOW BACKENDS").findAll { be ->
        def status = suite.parseJson(be.Status)
        be.Alive.toBoolean() && !status.isQueryDisabled && !status.isShutdown
    }
    if (suite.isCloudMode()) {
        def group = suite.sql_return_maparray("SHOW COMPUTE GROUPS").find { it.IsCurrent.toBoolean() }
        if (!group) {
            return [:]
        }
        def byGroup = candidates.groupBy { suite.parseJson(it.Tag).compute_group_name }
        candidates = byGroup[group.Name] ?: []
        if (group.SubComputeGroups) {
            // A virtual group can fail over. Use one row to identify the serving physical
            // group, then check its full FE roster, including BEs that did not return a row.
            def groups = group.SubComputeGroups.split(',')*.trim()
            def ids = groups.collectMany { byGroup[it] ?: [] }*.BackendId
            if (!ids) {
                return [:]
            }
            def rows = suite.sql("""SELECT /*+ SET_VAR(enable_sql_cache=false, sql_select_limit='-1') */ BE_ID
                                    FROM information_schema.backend_configuration
                                    WHERE CONFIG_NAME = 'be_port' AND BE_ID IN (${ids.join(',')}) LIMIT 1""")
            def serving = groups.find { name ->
                rows && byGroup[name]?.any { it.BackendId.toLong() == rows[0][0] }
            }
            candidates = serving ? byGroup[serving] : []
        }
    }
    candidates.collectEntries { [(it.BackendId.toLong()): it.LastStartTime] }
}

// A successful unqualified TOKENIZE only checks one BE. On same-name recreation,
// pass a sample and ordered tokens that distinguish the new analyzer from the old one.
Suite.metaClass.waitAnalyzerReady = { String name, String text = "abcdefgh", List<String> expectedTokens = null ->
    Suite suite = delegate as Suite
    String input = text.replace('\\', '\\\\').replace("'", "\\'")
    def pending = [:]
    try {
        suite.awaitUntil(180) {
            def targets = analyzerBackends(suite)
            pending.clear()
            if (targets.isEmpty()) {
                pending["targets"] = "no queryable backends in scope"
                return false
            }
            for (def beId : targets.keySet()) {
                def rows
                try {
                    // BE_ID pins the scan. Constant folding could evaluate TOKENIZE on another BE.
                    rows = suite.sql("""SELECT /*+ SET_VAR(enable_fold_constant_by_be=false, enable_sql_cache=false,
                                                       sql_select_limit='-1') */
                                          BE_ID, TOKENIZE('${input}', '"analyzer"="${name}"')
                                      FROM information_schema.backend_configuration
                                      WHERE CONFIG_NAME = 'be_port' AND BE_ID = ${beId}""")
                } catch (SQLException e) {
                    if (!e.message.contains("[E33] Policy not found with name: ${name}")) {
                        throw e
                    }
                    pending[beId] = "policy not found"
                    continue
                }
                if (rows.size() != 1 || rows[0][0] != beId) {
                    pending[beId] = "unexpected result: ${rows}"
                } else if (expectedTokens != null) {
                    def tokens = suite.parseJson(rows[0][1])*.token
                    if (tokens != expectedTokens) {
                        pending[beId] = tokens
                    }
                }
            }
            if (pending.isEmpty() && targets != analyzerBackends(suite)) {
                pending["targets"] = "backend membership or start time changed"
            }
            return pending.isEmpty()
        }
    } catch (ConditionTimeoutException e) {
        throw new IllegalStateException("Analyzer ${name} not ready on all queryable BEs, expected tokens: ${expectedTokens}, " +
                "pending: ${pending}", e)
    }
}

Suite.metaClass.wait_for_last_build_index_finish = {table_name, OpTimeout ->
    def useTime = 0
    for(int t = delta_time; t <= OpTimeout; t += delta_time){
        def alter_res = sql """SHOW BUILD INDEX WHERE TableName = "${table_name}" ORDER BY CreateTime DESC LIMIT 1;"""
        alter_res = alter_res.toString()
        if(alter_res.contains("FINISHED")) {
            logger.info(table_name + " latest alter job finished, detail: " + alter_res)
            break
        } else if (alter_res.contains("CANCELLED")) {
            logger.info(table_name + " latest alter job failed, detail: " + alter_res)
            assertTrue(false)
        }
        useTime = t
        sleep(delta_time)
    }
    assertTrue(useTime <= OpTimeout, "wait for last build index finish timeout")
}

Suite.metaClass.build_index_on_table = {index_name, table_name ->
    if (isCloudMode()) {
        sql """build index on ${table_name}"""
    } else {
        sql """build index ${index_name} on ${table_name}"""
    }

}

Suite.metaClass.wait_for_last_col_change_finish = { table_name, OpTimeout ->
    def useTime = 0

    for (int t = delta_time; t <= OpTimeout; t += delta_time) {
        def alter_res = sql """SHOW ALTER TABLE COLUMN WHERE TableName = "${table_name}" ORDER BY CreateTime DESC LIMIT 1;"""
        alter_res = alter_res.toString()
        if (alter_res.contains("FINISHED")) {
            sleep(3000) // wait change table state to normal
            logger.info(table_name + " latest alter job finished, detail: " + alter_res)
            break
        }
        useTime = t
        sleep(delta_time)
    }
    assertTrue(useTime <= OpTimeout, "wait_for_last_col_change_finish timeout")
}

Suite.metaClass.wait_for_last_schema_change_finish = {table_name, OpTimeout ->
    wait_for_last_col_change_finish(table_name, OpTimeout)
    wait_for_last_build_index_finish(table_name, OpTimeout)
}


Suite.metaClass.http_get = { url ->
    def dst = 'http://' + context.config.feHttpAddress
    def conn = Http.openConnection(dst + url)
    conn.setRequestMethod("GET")
    def encoding = Base64.getEncoder().encodeToString((context.config.feHttpUser + ":" +
            (context.config.feHttpPassword == null ? "" : context.config.feHttpPassword)).getBytes("UTF-8"))
    conn.setRequestProperty("Authorization", "Basic ${encoding}")
    return conn.getInputStream().getText()
}

Suite.metaClass.check_inverted_index_filter_rows = { sql, expectedRowsInvertedIndexFiltered ->
    order_qt_sql sql
    Thread.sleep(5000)
    def profileUrl = '/rest/v1/query_profile/'
    def profiles = http_get(profileUrl)
    log.debug("profiles:{}", profiles);
    profiles = new JsonSlurper().parseText(profiles)
    assertEquals(0, profiles.code)

    def profileId = null;
    for (def profile in profiles["data"]["rows"]) {
        if (profile["Sql Statement"].contains(sql)) {
            profileId = profile["Profile ID"]
            break;
        }
    }
    log.info("profileId:{}", profileId);
    def profileDetail = http_get("/rest/v1/query_profile/" + profileId)
    String regex = "RowsInvertedIndexFiltered:&nbsp;&nbsp;(\\d+)"
    Pattern pattern = Pattern.compile(regex)
    Matcher matcher = pattern.matcher(profileDetail)
    while (matcher.find()) {
        int number = Integer.parseInt(matcher.group(1))
        log.info("filter number:{}", number)
        assertEquals(expectedRowsInvertedIndexFiltered, number)
    }
}


Suite.metaClass.check_bf_index_filter_rows = { sql, expectedRowsBfFiltered ->
    order_qt_sql sql
    def profileUrl = '/rest/v1/query_profile/'
    def profiles = http_get(profileUrl)
    log.debug("profiles:{}", profiles);
    profiles = new JsonSlurper().parseText(profiles)
    assertEquals(0, profiles.code)

    def profileId = null;
    for (def profile in profiles["data"]["rows"]) {
        if (profile["Sql Statement"].contains(sql)) {
            profileId = profile["Profile ID"]
            break;
        }
    }
    log.info("profileId:{}", profileId);
    def profileDetail = http_get("/rest/v1/query_profile/" + profileId)
    String regex = "RowsBloomFilterFiltered:&nbsp;&nbsp;(\\d+)"
    Pattern pattern = Pattern.compile(regex)
    Matcher matcher = pattern.matcher(profileDetail)
    while (matcher.find()) {
        int number = Integer.parseInt(matcher.group(1))
        log.info("filter number:{}", number)
        assertEquals(expectedRowsBfFiltered, number)
    }
}
