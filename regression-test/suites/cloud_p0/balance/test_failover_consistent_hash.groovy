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

import groovy.json.JsonSlurper

// A table is first placed while one backend of the compute group is not query-available, and that
// backend later gets its share from the rebalancer. Then an original backend stops serving queries,
// the way a draining backend does. With the modulo hash every tablet of that backend fails over to
// the same backend; with enable_cloud_failover_consistent_hash they spread. Every FE must pick the
// same backends either way. The suite checks whichever value the FEs run with (the config is
// restart-only), so run it once per value.
suite('test_failover_consistent_hash', 'nonConcurrent') {
    if (!isCloudMode()) {
        return
    }

    def tbl = 'tbl_failover_consistent_hash'
    def unavailableDebugPoint = 'Backend.isQueryAvailable'

    def getConfig = { String name ->
        def rows = sql_return_maparray "ADMIN SHOW FRONTEND CONFIG LIKE '${name}'"
        return rows.isEmpty() ? null : rows[0].Value
    }
    def setConfig = { String name, String value ->
        sql "ADMIN SET ALL FRONTENDS CONFIG ('${name}' = '${value}')"
    }

    def currentGroup = sql_return_maparray('SHOW COMPUTE GROUPS').find { it.IsCurrent == 'TRUE' }.Name
    def beIds = sql_return_maparray('SHOW BACKENDS').findAll {
        it.Alive == 'true' && new JsonSlurper().parseText(it.Tag as String).compute_group_name == currentGroup
    }.collect { it.BackendId as long }.sort()
    if (beIds.size() < 3) {
        logger.info("skip: compute group ${currentGroup} has ${beIds.size()} alive backends, need at least 3")
        return
    }

    def consistentHash = getConfig('enable_cloud_failover_consistent_hash') == 'true'
    def bucketNum = 8 * beIds.size()
    def lateBeId = beIds[-1]
    def drainedBeId = beIds[0]
    logger.info("compute group ${currentGroup}, backends ${beIds}, consistentHash ${consistentHash}")

    def getPrimaries = {
        return sql_return_maparray("SHOW TABLETS FROM ${tbl}").collectEntries {
            [(it.TabletId as long), (it.PrimaryBackendId as long)]
        }
    }

    def getRoutesFromEachFe = {
        def routes = [:]
        def baseUrl = context.config.jdbcUrl
        for (def fe : sql_return_maparray('SHOW FRONTENDS')) {
            def feUrl = baseUrl.replaceFirst('//[^/?]+', "//${fe.Host}:${fe.QueryPort}")
            feUrl = context.config.buildUrlWithDb(feUrl, context.dbName)
            connect(context.config.jdbcUser, context.config.jdbcPassword, feUrl) {
                sql 'SET forward_to_master=false'
                sql "SELECT * FROM ${tbl}"
                routes[fe.Host] = sql_return_maparray("SHOW TABLETS FROM ${tbl}").collectEntries {
                    [(it.TabletId as long), [primary: it.PrimaryBackendId as long, current: it.BackendId as long]]
                }
            }
        }
        return routes
    }

    def rebalanceConfigs = [
        'cloud_tablet_rebalancer_interval_second': '1',
        'cloud_balance_tablet_percent_per_run': '1.0',
        'cloud_warm_up_for_rebalance_type': 'without_warmup',
    ]
    def balanceSwitches = ['enable_cloud_partition_balance', 'enable_cloud_table_balance', 'enable_cloud_global_balance']
    def savedConfigs = (rebalanceConfigs.keySet() + balanceSwitches).collectEntries { [(it): getConfig(it)] }

    try {
        rebalanceConfigs.each { name, value -> setConfig(name, value) }

        // Initial placement over every backend but the last one. The rebalancer only checks that a
        // backend is alive, so keep it from moving tablets to the last backend meanwhile.
        balanceSwitches.each { setConfig(it, 'false') }
        sleep(5000)
        GetDebugPoint().enableDebugPointForAllFEs(unavailableDebugPoint, [unavailableBeIds: "${lateBeId}"])
        sql "DROP TABLE IF EXISTS ${tbl} FORCE"
        sql "CREATE TABLE ${tbl} (a INT) DISTRIBUTED BY HASH(a) BUCKETS ${bucketNum}"
        sql "INSERT INTO ${tbl} VALUES (1)"
        awaitUntil(60) {
            getPrimaries().values().every { it > 0 }
        }
        assertFalse(getPrimaries().values().contains(lateBeId))

        // The last backend becomes available and the rebalancer gives it its share.
        GetDebugPoint().disableDebugPointForAllFEs(unavailableDebugPoint)
        balanceSwitches.each { setConfig(it, 'true') }
        def perBe = bucketNum.intdiv(beIds.size())
        awaitUntil(300) {
            def primaries = getPrimaries().values()
            beIds.every { beId -> Math.abs(primaries.count { it == beId } - perBe) <= 1 }
        }

        // Freeze balancing, so only the failover pick changes routes from here on.
        balanceSwitches.each { setConfig(it, 'false') }
        sleep(5000)
        def drainedTablets = getPrimaries().findAll { it.value == drainedBeId }.keySet()
        assertTrue(drainedTablets.size() >= perBe - 1, "tablets on ${drainedBeId}: ${drainedTablets}")

        // An original backend stops serving queries but stays the primary, like a drain.
        GetDebugPoint().enableDebugPointForAllFEs(unavailableDebugPoint, [unavailableBeIds: "${drainedBeId}"])
        def routes = getRoutesFromEachFe()
        logger.info("routes per fe: {}", routes)
        def firstFeRoutes = routes.values().first()
        routes.each { feHost, feRoutes ->
            assertEquals(firstFeRoutes, feRoutes, "FE ${feHost} routes differently from the first FE")
        }

        def targets = drainedTablets.collect { tabletId ->
            def route = firstFeRoutes[tabletId]
            assertEquals(drainedBeId, route.primary)
            route.current
        }
        def targetCounts = targets.countBy { it }
        logger.info("consistentHash ${consistentHash}: ${drainedTablets.size()} tablets of ${drainedBeId} "
                + "failed over to ${targetCounts}")
        assertFalse(targetCounts.containsKey(drainedBeId))
        if (consistentHash) {
            assertTrue(targetCounts.size() >= 2, "tablets should spread, got ${targetCounts}")
        } else {
            assertEquals(1, targetCounts.size(), "modulo sends every tablet to one backend, got ${targetCounts}")
        }
    } finally {
        GetDebugPoint().disableDebugPointForAllFEs(unavailableDebugPoint)
        savedConfigs.each { name, value ->
            if (value != null) {
                setConfig(name, value)
            }
        }
        sql "DROP TABLE IF EXISTS ${tbl} FORCE"
    }
}
