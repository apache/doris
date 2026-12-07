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

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

suite("test_catalog_property_update_concurrency", "p0,external") {
    sql "DROP CATALOG IF EXISTS test_property_update_concurrency"
    sql "DROP CATALOG IF EXISTS test_property_update_unrelated"
    // This branch measures partition-values entries by weight; file-listing entries have no weight estimator.
    sql """
        CREATE CATALOG test_property_update_concurrency PROPERTIES (
            "type" = "hms",
            "hive.metastore.uris" = "thrift://127.0.0.1:9083",
            "test_connection" = "false",
            "meta.cache.max-weight" = "128MB",
            "meta.cache.hive.partition_values.max-weight" = "64MB"
        )
    """
    sql """
        CREATE CATALOG test_property_update_unrelated PROPERTIES (
            "type" = "hms",
            "hive.metastore.uris" = "thrift://127.0.0.1:9083",
            "test_connection" = "false"
        )
    """

    CountDownLatch ready = new CountDownLatch(2)
    CountDownLatch start = new CountDownLatch(1)
    // A single shared action worker cannot run both sides of the dispatch barrier.
    def updateBudget = extraThread("catalog-update-total-budget") {
        ready.countDown()
        start.await()
        sql """ALTER CATALOG test_property_update_concurrency
            SET PROPERTIES ("meta.cache.max-weight" = "96MB")"""
    }
    def updateEntry = extraThread("catalog-update-entry-budget") {
        ready.countDown()
        start.await()
        sql """ALTER CATALOG test_property_update_concurrency
            SET PROPERTIES ("meta.cache.hive.partition_values.max-weight" = "48MB")"""
    }
    try {
        assertTrue(ready.await(30, TimeUnit.SECONDS), "Both ALTER statements must reach the dispatch barrier")
        start.countDown()
        updateBudget.get(30, TimeUnit.SECONDS)
        updateEntry.get(30, TimeUnit.SECONDS)
    } finally {
        start.countDown()
        updateBudget.cancel(true)
        updateEntry.cancel(true)
    }
    // Independent accepted updates must survive either publication order.
    qt_after_concurrent_updates "SHOW CREATE CATALOG test_property_update_concurrency"

    test {
        sql """ALTER CATALOG test_property_update_concurrency
            SET PROPERTIES ("meta.cache.hive.partition_values.max-weight" = "256MB")"""
        exception "entry max weight can not exceed its parent max weight"
    }
    qt_after_rejected_update "SHOW CREATE CATALOG test_property_update_concurrency"

    sql """ALTER CATALOG test_property_update_unrelated MODIFY COMMENT 'still available'"""
    qt_unrelated_catalog "SHOW CREATE CATALOG test_property_update_unrelated"
    sql """ALTER CATALOG test_property_update_concurrency
        SET PROPERTIES ("meta.cache.hive.partition_values.max-weight" = "32MB")"""
    qt_after_valid_retry "SHOW CREATE CATALOG test_property_update_concurrency"
}
