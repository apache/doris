#!/bin/sh
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

set -eu

attempts=0
until mc alias set minio http://minio:9000 "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY"; do
    attempts=$((attempts + 1))
    [ "$attempts" -lt 60 ] || exit 1
    sleep 1
done

if [ "${ICEBERG_PREBAKE_RESTORED:-0}" = 1 ]; then
    # Only probe known objects. Never repair a partial snapshot by copying seeds.
    echo "Checking restored warehouse (read-only)"
    mc ls minio/warehouse >/dev/null
    for key in \
        lance/all_types.lance/_versions/latest_version_hint.json \
        lance_uuid/uuid_canonical.lance/_versions/latest_version_hint.json \
        lance_uuid/uuid_metadata.lance/_versions/latest_version_hint.json \
        wh/multi_catalog/equality_delete_par_1/metadata/00011-f7268cac-dd2f-4061-a2c9-b5aa54ab52f4.metadata.json \
        wh/flink_paimon.db/timestamp_precision_evolution_parquet/snapshot/LATEST; do
        mc stat "minio/warehouse/$key" >/dev/null
    done
    echo "Verified Lance, Lance UUID, Iceberg and Paimon objects"
    exit 0
fi

if mc ls minio/warehouse >/dev/null 2>&1; then
    echo "minio/warehouse already exists, skipping creation and copy."
else
    echo "Creating minio/warehouse and copying data..."
    mc mb minio/warehouse
    # Keep the legacy best-effort policy command. New mc releases only print a deprecation notice.
    mc policy set public minio/warehouse || true
    mc cp -r /mnt/data/input/minio/warehouse/* minio/warehouse/
fi

# Lance version names sort newest first. Remove stale manifests from a reused bucket.
mc mirror --overwrite --remove /mnt/preinstalled_data/lance_uuid/ minio/warehouse/lance_uuid/
mc mirror --overwrite --remove /mnt/preinstalled_data/lance/ minio/warehouse/lance/
mc mv --recursive minio/warehouse/lance/unicode_branch.lance/tree/dev_u1c89/ minio/warehouse/lance/unicode_branch.lance/tree/devᲉ/
mc cp -r /mnt/preinstalled_data/iceberg/ minio/warehouse/wh/multi_catalog/
mc cp -r /mnt/preinstalled_data/paimon/ minio/warehouse/wh/
