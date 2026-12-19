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

import inspect
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import cluster
import command
import database


class CloudStoragePrefixTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.ini = Path(tmp.name) / "cloud.ini"
        paths = patch.multiple(cluster, LOCAL_DORIS_PATH=tmp.name,
                               CLOUD_CFG_FILE=str(self.ini))
        paths.start()
        self.addCleanup(paths.stop)

    def make_cluster(self, name="local", ini=None, env=None, override=None,
                     external=False, sql=False):
        keys = ("USER", "AK", "SK", "BUCKET", "ENDPOINT", "EXTERNAL_ENDPOINT",
                "REGION", "PROVIDER")
        data = "".join(f"DORIS_CLOUD_{key}=dummy\n" for key in keys)
        if ini is not None:
            data += f"DORIS_CLOUD_PREFIX={ini}\n"
        self.ini.write_text(data)
        up = command.UpCommand("up")
        overrides = [f"DORIS_CLOUD_PREFIX={override}"] if override else []
        config = up._merge_cloud_store_config(
            up._get_cloud_store_config(), overrides)
        args = {key: None for key, p in inspect.signature(cluster.Cluster).parameters.items()
                if p.default is inspect.Parameter.empty}
        args.update(name=name, subnet="172.99", is_cloud=True, is_root_user=True,
                    sql_mode_node_mgr=sql, external_ms_cluster="shared" if external else None,
                    cloud_store_config=config, env=[f"DORIS_CLOUD_PREFIX={env}"] if env else [])
        return cluster.Cluster(**args)

    def prefix(self, obj, node_id=1):
        cls = cluster.FE if obj.external_ms_cluster else cluster.MS
        node = cls(obj, node_id, {"is_cloud_follower": False})
        node.init_ports()
        with patch.object(obj, "get_meta_server_addr", return_value="localhost:5000"):
            return node.docker_env()["DORIS_CLOUD_PREFIX"]

    def vault_sql(self, obj):
        db = Mock()
        database.DBManager.create_default_storage_vault(db, obj.cloud_store_config)
        return db._exec_query.call_args_list[0][0][0]

    def test_env_fallback(self):
        for ini in [None, "", "  ", "/", "///", "  ///  ", "/ /"]:
            for mode in ("ms", "external", "sql"):
                with self.subTest(mode=mode, ini=ini):
                    obj = self.make_cluster(ini=ini, env="/ci/env42/",
                                            external=mode == "external", sql=mode == "sql")
                    self.assertEqual(obj.cloud_store_config["DORIS_CLOUD_PREFIX"], "ci/env42")
                    if mode == "sql":
                        self.assertIn('"s3.root.path" = "ci/env42/doris_docker_env_sql_',
                                      self.vault_sql(obj))
                    else:
                        self.assertTrue(self.prefix(obj).startswith("ci/env42/doris_docker_env_"))

    def test_config_priority(self):
        obj = self.make_cluster(ini="/ci/build42/", env="ci/env42")
        self.assertTrue(self.prefix(obj).startswith("ci/build42/doris_docker_env_"))
        obj = self.make_cluster(ini="ci/build42", env="ci/env42", override="ci/explicit")
        self.assertTrue(self.prefix(obj).startswith("ci/explicit/doris_docker_env_"))

    def test_external_cluster_isolation(self):
        a, b = [self.make_cluster(name=n, ini="ci/build42", external=True)
                for n in ("a", "b")]
        first, second = self.prefix(a), self.prefix(b)
        for path in [first, second]:
            self.assertTrue(path.startswith("ci/build42/doris_docker_env_"))
        self.assertNotEqual(first, second)
        self.assertEqual(first, self.prefix(a, 2))
        self.assertEqual(first, self.prefix(a))

    def test_prefix_survives_reload(self):
        for external in [False, True]:
            with self.subTest(external=external):
                obj = self.make_cluster(name="external" if external else "local",
                                        ini="ci/build42", external=external)
                Path(obj.get_path()).mkdir()
                # Cluster.new saves metadata before rendering any node environment.
                obj._save_meta()
                restored = cluster.Cluster.load(obj.name)
                self.assertEqual(self.prefix(obj), self.prefix(restored))

    def test_slash_only_prefix_without_fallback(self):
        for external in (False, True):
            obj = self.make_cluster(ini="///", external=external)
            self.assertTrue(self.prefix(obj).startswith("doris_docker_env_"))
        obj = self.make_cluster(ini="///", sql=True)
        self.assertRegex(self.vault_sql(obj), r'"s3.root.path" = "[0-9a-f-]{36}"')

    def test_no_parent(self):
        self.assertTrue(self.prefix(self.make_cluster()).startswith("doris_docker_env_"))
        self.assertRegex(self.vault_sql(self.make_cluster(sql=True)),
                         r'"s3.root.path" = "[0-9a-f-]{36}"')


if __name__ == "__main__":
    unittest.main()
