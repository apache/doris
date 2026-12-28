# Experimental Kafka share consumption

By default, Routine Load gives each Kafka partition to one reader. With
`"kafka_consumer_type" = "share"`, many readers share a partition through a Kafka
share group. Use it when you need more readers than partitions. With the default settings
it does not speed up a hot partition, see [Hot partitions](#hot-partitions). Jobs without
this property are not affected.

```sql
CREATE ROUTINE LOAD events_share ON events
PROPERTIES ("desired_concurrent_number" = "9")
FROM KAFKA (
    "kafka_broker_list" = "kafka:9092",
    "kafka_topic" = "events",
    "kafka_consumer_type" = "share",
    "property.group.id" = "doris-events-share"
);
```

## Before you start

- Upgrade all FEs and BEs first. An older BE pauses a share job instead of loading it.
- Stop share jobs before a downgrade. An older FE ignores the setting and runs them as
  standard jobs from the latest offset.
- Use a broker with share groups enabled (Kafka 4.2.1 or later). Kafka 4.2.0 can deadlock
  (KAFKA-20505). librdkafka 2.16 still marks its share consumer as a preview.
- `desired_concurrent_number` is required. Kafka admits 200 readers per group by default
  (`group.share.max.size`).
- Use one share group per job. Jobs in the same group divide the records.
- Configure the share group in Kafka before creating the job:

| Group setting | Suggested value | Why |
| --- | --- | --- |
| `share.auto.offset.reset` | `earliest` | The default, `latest`, skips existing records |
| `share.isolation.level` | `read_committed` | The default also reads aborted transactions |
| `share.delivery.count.limit` | `10` | Kafka drops a record at this limit; the default is 5 |
| `share.record.lock.duration.ms` | `60000` | Should cover one load and commit; the default is 30 s |

## Delivery

Delivery is **at least once**.

```text
poll -> load -> commit in Doris -> ACCEPT in Kafka
          |
          +-> failed -> records stay locked for up to 30 s -> another reader retries
```

- A crash between the Doris commit and ACCEPT, or a load that outlasts the lock, can
  load a row twice. Doris may not see an error in the second case.
- A failed load does not release its records at once, and its task waits 30 s before the
  next try. Kafka counts every delivery, and idle readers could otherwise use up the
  limit within seconds.
- Failed readers stay in the group while they wait, so the group can briefly have twice
  as many members as `desired_concurrent_number`.
- When a record in a failed batch reaches 3 deliveries
  (`routine_load_share_max_failed_deliveries` in `be.conf`), the job pauses. Fix the
  cause, then run `RESUME ROUTINE LOAD`. Keep this value below
  `share.delivery.count.limit`.
- Kafka still drops a record if deliveries run out another way: resuming the job again and
  again while loads keep failing, or several BE crashes in a row. Topic retention also
  applies. A higher `share.delivery.count.limit` leaves more room.
- Each reader loads one polled batch per transaction. Raise `property.max.poll.records`
  for larger transactions.
- A task waits for its first record for `max_batch_interval`, but at most 30 s. On an idle
  topic it commits an empty transaction and starts again.
- Empty messages are skipped. Rows that fail to parse follow the usual
  `max_error_number` and `max_filter_ratio` rules.

## Hot partitions

Kafka locks at most 2,000 records of a partition at a time for the whole group and frees
them after ACCEPT. More readers cannot get past this limit:

```text
highest rows per second of a partition = locked records / seconds per load

2,000 locked records, 0.05 s per load -> about 40,000 rows per second
```

A standard job has no such limit, so it is faster when rows are small. To speed up a share
job, raise both settings:

| Setting | Default | Where |
| --- | --- | --- |
| `property.max.poll.records` | 500 | The job. Records per load of one reader |
| `share.partition.max.record.locks` | 2,000 | The share group, Kafka 4.3 or later. Up to 4,000, or 10,000 if the brokers raise `group.share.max.partition.max.record.locks` |

With the defaults, 4 readers per partition (2,000 / 500) use all locks. More readers only
wait.

## Limits

- Non-cloud, single-table jobs only.
- Not supported: partition lists, start offsets, `property.isolation.level`, AWS IAM,
  OAuth or JAAS settings, `FILE:` values, and changing source properties with `ALTER`.
- Pause, resume and stop do not change the position of the share group. Use Kafka's
  `kafka-share-groups.sh` to reset it.
- `SHOW ROUTINE LOAD` shows no lag for share jobs. The `routine_load_lag` metric counts
  them as 0.

BE exposes `routine_load_share_consumers`, `routine_load_share_polling_consumers`,
`routine_load_share_received_records`, `routine_load_share_committed_records` and
`routine_load_share_ack_failures`. Record counts include redeliveries.

## Regression test

`test_kafka_share_at_least_once` needs a non-cloud Doris cluster with debug points
enabled and a broker with share groups. Set `enableKafkaTest`, `externalEnvIp`,
`kafka_port` and `kafkaTrunkHome` (an unpacked Kafka of the broker's version), then run:

```bash
./run-regression-test.sh --run -d load_p0/routine_load -s test_kafka_share_at_least_once
```

To also test a BE crash and a broker restart, set `kafkaShareRestartBeCommand` and
`kafkaShareRestartKafkaCommand` to a JSON array, for example
`'["bash", "/path/to/restart_be.sh"]'`.
