suite("test_restore_short_auto_range_partition", "backup_restore") {
    if (isCloudMode()) {
        return
    }

    String dbName = "restore_short_auto_range_db"
    String snapshot = "restore_short_auto_range_" + UUID.randomUUID().toString().replace("-", "")
    sql "CREATE DATABASE IF NOT EXISTS ${dbName}"
    sql "USE ${dbName}"

    sql "DROP TABLE IF EXISTS restore_short_auto_range_partition"
    sql """
        CREATE TABLE restore_short_auto_range_partition (event_day DATE NOT NULL, id INT NOT NULL)
        DUPLICATE KEY(event_day, id)
        AUTO PARTITION BY RANGE(date_trunc(event_day, 'day')) (
            PARTITION p20261218000000 VALUES [('2026-12-18'), ('2026-12-19'))
        )
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO restore_short_auto_range_partition VALUES ('2026-12-18', 301)"
    sql """
        BACKUP SNAPSHOT ${dbName}.${snapshot} TO `__keep_on_local__`
        ON (restore_short_auto_range_partition)
    """

    def syncer = getSyncer()
    syncer.context.db = dbName
    syncer.waitSnapshotFinish(dbName)

    sql "DROP TABLE restore_short_auto_range_partition"
    sql """
        CREATE TABLE restore_short_auto_range_partition (event_day DATE NOT NULL, id INT NOT NULL)
        DUPLICATE KEY(event_day, id)
        AUTO PARTITION BY RANGE(date_trunc(event_day, 'day')) ()
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql "INSERT INTO restore_short_auto_range_partition VALUES ('2026-12-18', 999), ('2026-12-19', 777)"
    def targetBefore = sql_return_maparray """
        SHOW PARTITIONS FROM restore_short_auto_range_partition WHERE PartitionName = 'p20261218'
    """
    assertEquals(1, targetBefore.size())
    assertNotNull(targetBefore[0].PartitionId)

    assertTrue(syncer.getSnapshot(snapshot, "restore_short_auto_range_partition"))
    assertTrue(syncer.restoreSnapshot())
    syncer.waitAllRestoreFinish(dbName)
    def restoreRows = sql_return_maparray "SHOW RESTORE FROM ${dbName}"
    assertEquals("FINISHED", restoreRows.last().State, restoreRows.last().toString())

    def targetAfter = sql_return_maparray """
        SHOW PARTITIONS FROM restore_short_auto_range_partition WHERE PartitionName = 'p20261218'
    """
    assertEquals(targetBefore[0].PartitionId, targetAfter[0].PartitionId)
    order_qt_partition_data """
        SELECT event_day, id FROM restore_short_auto_range_partition ORDER BY event_day, id
    """
}
