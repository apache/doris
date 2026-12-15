// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  You may obtain a copy of the
// License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// The cumulative layer point is monotonic: Tablet::set_cumulative_layer_point CHECKs
// that a new point never decreases the current one and aborts the BE process otherwise.
// A changelog tablet's cumulative compaction candidates are not filtered by the point
// (Tablet::pick_candidate_rowsets_to_changelog_compaction), so after the changelog
// compaction coalesces the initial empty [0-1] rowset with the first delta into a
// single [0-2] rowset, the "increase the cumulative point after a long idle interval"
// branch of CumulativeCompaction::pick_rowsets_to_compact computes 0 + 1 = 1 while the
// current point is 2 (set by Tablet::create_initial_rowset). Before the fix that CHECK
// failure aborted the BE.
suite("test_changelog_cumulative_point_monotonic", "nonConcurrent") {
    if (isCloudMode()) {
        return
    }

    // pick_rowset_to_compact_interval_sec = 1: reach the idle branch without waiting a day.
    // The debug point scopes the branch hit to this suite's single tablet, so other
    // tablets' compactions keep their real timing.
    setBeConfigTemporary([
        changelog_compaction_goal_size_mbytes: 0,
        changelog_compaction_file_count_threshold: 2,
        changelog_compaction_wait_timesec_after_visible: 0,
        changelog_compaction_time_threshold_seconds: 86400,
        pick_rowset_to_compact_interval_sec: 1
    ]) {
        sql "DROP TABLE IF EXISTS test_changelog_cumulative_point_monotonic FORCE"
        sql """
            CREATE TABLE test_changelog_cumulative_point_monotonic (
                k1 INT,
                v1 INT,
                v2 STRING
            )
            DUPLICATE KEY(k1)
            DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES (
                "replication_num" = "1",
                "disable_auto_compaction" = "true",
                "changelog.enable" = "true"
            )
        """

        sql """
            INSERT INTO test_changelog_cumulative_point_monotonic VALUES
                (1, 10, 'a'),
                (2, 20, 'b')
        """

        // Round 1: the changelog compaction coalesces the initial empty [0-1] rowset
        // with the [2-2] delta into one Level1 [0-2] rowset. The cumulative point stays
        // at 2, which no longer matches the rowset layout the idle branch expects.
        trigger_and_wait_compaction("test_changelog_cumulative_point_monotonic", "cumulative")

        def tabletId = sql_return_maparray(
                "SHOW TABLETS FROM test_changelog_cumulative_point_monotonic").get(0).TabletId
        sleep(2000)
        GetDebugPoint().enableDebugPointForAllBEs(
                "CumulativeCompaction::pick_rowsets_to_compact.idle_interval_elapsed",
                [tablet_id: "${tabletId}"])
        try {
            // Round 2: a single [0-2] rowset left, nothing to compact. Before the fix the
            // idle branch bumps the cumulative point to 0 + 1 = 1 < 2 and the BE aborts;
            // with the fix the point is only ever increased and this round is a no-op.
            trigger_and_wait_compaction("test_changelog_cumulative_point_monotonic", "cumulative")
        } finally {
            GetDebugPoint().disableDebugPointForAllBEs(
                    "CumulativeCompaction::pick_rowsets_to_compact.idle_interval_elapsed")
        }

        order_qt_changelog_after_compaction """
            SELECT __DORIS_CHANGELOG_OP__ AS op,
                   k1,
                   v1,
                   v2
            FROM changelog("table" = "test_changelog_cumulative_point_monotonic")
            ORDER BY k1
        """
    }
}
