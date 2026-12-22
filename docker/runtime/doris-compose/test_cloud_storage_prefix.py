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

import ast
import inspect
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit
from uuid import UUID

import jsonpickle
import pymysql

import cluster
import command
import database
import utils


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
                     external=False, sql=False, extra_env=()):
        keys = ("USER", "AK", "SK", "BUCKET", "ENDPOINT", "EXTERNAL_ENDPOINT",
                "REGION", "PROVIDER")
        data = "".join(f"DORIS_CLOUD_{key}=dummy\n" for key in keys)
        if ini is not None:
            data += f"DORIS_CLOUD_PREFIX={ini}\n"
        self.ini.write_text(data)
        up = command.UpCommand("up")
        overrides = [f"DORIS_CLOUD_PREFIX={override}"] if override is not None else []
        config = up._merge_cloud_store_config(
            up._get_cloud_store_config(), overrides)
        args = {key: None for key, p in inspect.signature(cluster.Cluster).parameters.items()
                if p.default is inspect.Parameter.empty}
        args.update(name=name, subnet="172.99", is_cloud=True, is_root_user=True,
                    sql_mode_node_mgr=sql, external_ms_cluster="shared" if external else None,
                    cloud_store_config=config, env=list(extra_env))
        if env is not None:
            args["env"].append(f"DORIS_CLOUD_PREFIX={env}")
        return cluster.Cluster(**args)

    def creator_env(self, obj, node_id=1):
        cls = cluster.FE if obj.external_ms_cluster else cluster.MS
        node = cls(obj, node_id, {"is_cloud_follower": False})
        node.init_ports()
        with patch.object(obj, "get_meta_server_addr", return_value="localhost:5000"):
            return node.docker_env()

    def prefix(self, obj, node_id=1):
        return self.creator_env(obj, node_id)["DORIS_CLOUD_PREFIX"]

    def add_services(self, obj):
        # Exercise real Compose serialization without initializing containers.
        Path(obj.get_path()).mkdir(exist_ok=True)
        if obj.external_ms_cluster:
            shared = self.make_cluster(name=obj.external_ms_cluster)
            self.add_services(shared)
            shared._save_meta()
            types = [cluster.Node.TYPE_FE, cluster.Node.TYPE_BE]
        else:
            types = cluster.Node.TYPE_ALL
        for node_type in types:
            obj.get_group(node_type).add(1, {"image": "dummy", "is_cloud_follower": False,
                                           "cluster_name": "compute_cluster"})
            obj.get_node(node_type, 1).init_ports()

    def vault_root(self, obj):
        # Capture SQL after cursor.execute binds parameters, before network I/O.
        conn = pymysql.connect(defer_connect=True)
        conn.server_status = 0
        with patch.object(pymysql, "connect", return_value=conn), \
                patch.object(pymysql.cursors.Cursor, "_query") as query:
            database.DBManager([]).create_default_storage_vault(obj.cloud_store_config)
        sql = query.call_args_list[0].args[0]
        prop = next(line for line in sql.splitlines() if '"s3.root.path"' in line)
        return ast.literal_eval(prop.split("=", 1)[1].strip().rstrip(","))

    def assert_sql_root(self, root, parent=""):
        prefix = f"{parent}/doris_docker_env_sql_" if parent else ""
        self.assertTrue(root.startswith(prefix))
        suffix = root[len(prefix):]
        self.assertEqual(suffix, str(UUID(suffix, version=4)))

    def test_env_fallback(self):
        for ini in [None, "", "  ", "/", "///", "  ///  ", "/ /"]:
            for mode in ("ms", "external", "sql"):
                with self.subTest(mode=mode, ini=ini):
                    obj = self.make_cluster(ini=ini, env="/ci/env42/",
                                            external=mode == "external", sql=mode == "sql")
                    self.assertEqual(obj.cloud_store_config["DORIS_CLOUD_PREFIX"], "ci/env42")
                    if mode == "sql":
                        self.assert_sql_root(self.vault_root(obj), "ci/env42")
                    else:
                        self.assertTrue(self.prefix(obj).startswith("ci/env42/doris_docker_env_"))

    def test_config_priority(self):
        obj = self.make_cluster(ini="/ci/build42/", env="ci/env42")
        self.assertTrue(self.prefix(obj).startswith("ci/build42/doris_docker_env_"))
        obj = self.make_cluster(ini="ci/build42", env="ci/env42", override="ci/explicit")
        self.assertTrue(self.prefix(obj).startswith("ci/explicit/doris_docker_env_"))

    def test_empty_override(self):
        obj = self.make_cluster(ini="file", override="", env="from-env")
        self.assertTrue(self.prefix(obj).startswith("from-env/"))
        self.assert_sql_root(self.vault_root(self.make_cluster(ini="file", override="", sql=True)))
        with self.assertRaisesRegex(Exception, "DORIS_CLOUD_BUCKET"):
            command.UpCommand._merge_cloud_store_config(
                obj.cloud_store_config, ["DORIS_CLOUD_BUCKET="])

    def test_unicode_whitespace(self):
        for source in ("ini", "override", "env"):
            with self.subTest(source=source):
                obj = self.make_cluster(**{source: "/\u00a0/ci/build\u00a0/\u3000"})
                self.assertTrue(self.prefix(obj).startswith("ci/build/"))

    def test_reject_uri_delimiters(self):
        for source in ("ini", "override", "env"):
            for parent in ("ci/build#42", "ci/build?42", "${LABEL:?missing}"):
                for sql in (False, True):
                    with self.subTest(source=source, parent=parent, sql=sql):
                        with self.assertRaisesRegex(ValueError, "DORIS_CLOUD_PREFIX"):
                            self.make_cluster(sql=sql, **{source: parent})

    def test_mode_override(self):
        for sql in (False, True):
            with self.subTest(sql=sql):
                matching = f"SQL_MODE_NODE_MGR={int(sql)}"
                conflict = f"SQL_MODE_NODE_MGR={int(not sql)}"
                with self.assertRaisesRegex(ValueError, "SQL_MODE_NODE_MGR"):
                    self.make_cluster(sql=sql, extra_env=[matching, conflict])
                obj = self.make_cluster(sql=sql, extra_env=[conflict, matching])
                self.add_services(obj)
                for node in obj.get_all_nodes():
                    self.assertEqual(str(node.docker_env()["SQL_MODE_NODE_MGR"]), str(int(sql)))

    def test_invalid_reload_keeps_metadata(self):
        obj = self.make_cluster(ini="ci/old")
        self.add_services(obj)
        meta = Path(obj.get_path(), "meta")
        for field, value in (("env", ["SQL_MODE_NODE_MGR=1"]),
                             ("_instance_storage_prefix", "ci/old#invalid")):
            with self.subTest(field=field):
                with patch.object(obj, field, value):
                    original = jsonpickle.dumps(obj)
                meta.write_text(original)
                with self.assertRaises(ValueError):
                    cluster.Cluster.load(obj.name).save()
                self.assertEqual(meta.read_text(), original)
                self.assertFalse(Path(obj.get_compose_file()).exists())

    @patch("cluster.time.strftime", return_value="20261222_120000")
    def test_http_cluster_isolation(self, _):
        for external in (False, True):
            with self.subTest(external=external):
                a, b = [self.make_cluster(ini="ci/build42", external=external) for _ in range(2)]
                first, second = self.prefix(a), self.prefix(b)
                for path in (first, second):
                    self.assertTrue(path.startswith("ci/build42/doris_docker_env_"))
                self.assertNotEqual(first, second)
                self.assertEqual(first, self.prefix(a, 2))
                self.assertEqual(first, self.prefix(a))

    def test_sql_cluster_isolation(self):
        parent = "ci/build42"
        roots = [self.vault_root(self.make_cluster(ini=parent, sql=True)) for _ in range(2)]
        for root in roots:
            self.assert_sql_root(root, parent)
        self.assertNotEqual(*roots)

    def test_sql_literal(self):
        parent = 'ci/build"42/it\'s\\new$TAG%20'
        self.assert_sql_root(self.vault_root(self.make_cluster(ini=parent, sql=True)), parent)

    def test_object_keys_preserve_filenames(self):
        for mode in ("ms", "external", "sql"):
            obj = self.make_cluster(ini="ci/build42", external=mode == "external", sql=mode == "sql")
            root = self.vault_root(obj) if mode == "sql" else self.prefix(obj)
            # Like S3URI, URL parsing discards queries and fragments.
            files = [f"{root}/data/{name}" for name in ("a.dat", "b.dat", "pack-1", "pack-2")]
            keys = [urlsplit(f"s3://bucket/{path}").path.lstrip("/") for path in files]
            self.assertEqual(keys, files)
            self.assertEqual(len(set(keys)), len(files))

    @unittest.skipUnless(shutil.which("jq"), "the HTTP startup script requires jq")
    def test_http_json(self):
        parent = 'ci/build"42\\new$TAG'
        for vault in (False, True):
            with self.subTest(vault=vault):
                obj = self.make_cluster(ini=parent, external=vault)
                obj.enable_storage_vault = vault
                env = {k: str(v) for k, v in self.creator_env(obj).items()}
                env["PATH"] = os.environ["PATH"]
                env["DORIS_HOME"] = str(self.ini.parent)
                # Capture the real request body, with no network or retry.
                script = r"""
                    source resource/common.sh
                    lock_cluster() { :; }
                    unlock_cluster() { :; }
                    health_log() { :; }
                    touch() { :; }
                    curl() {
                        printf '%s' "${!#}" >&3
                        echo '{"code":"OK"}'
                    }
                    create_doris_instance 3>&1
                """
                body = subprocess.check_output(["bash", "-c", script], env=env,
                                               cwd=Path(__file__).parent, timeout=5)
                payload = json.loads(body)
                self.assertEqual(payload["instance_id"], obj.instance_id)
                info = (payload["vault"] if vault else payload)["obj_info"]
                self.assertEqual(info["prefix"], self.prefix(obj))
                self.assertEqual(info["bucket"], "dummy")

    def test_compose_prefix(self):
        parent = "ci/build$REVIEW_TAG"
        for external in (False, True):
            with self.subTest(external=external):
                obj = self.make_cluster(ini=parent, external=external)
                self.add_services(obj)
                obj.save()
                services = utils.read_compose_file(obj.get_compose_file())["services"]
                prefixes = [s["environment"]["DORIS_CLOUD_PREFIX"] for s in services.values()
                            if "DORIS_CLOUD_PREFIX" in s["environment"]]
                self.assertEqual(len(prefixes), 1)
                self.assertTrue(prefixes[0].startswith("ci/build$$REVIEW_TAG/"))
                self.assertEqual(prefixes[0].replace("$$", "$"), self.prefix(obj))
                self.assertEqual(self.prefix(cluster.Cluster.load(obj.name)), self.prefix(obj))
                self.assertTrue(self.prefix(obj).startswith(parent + "/"))

    def test_sql_parent_stays_out_of_compose(self):
        parent = "ci/${LABEL:-default}"
        for external in (False, True):
            with self.subTest(external=external):
                obj = self.make_cluster(sql=True, ini=parent, env="unused/$TAG", external=external)
                self.add_services(obj)
                obj.save()
                services = utils.read_compose_file(obj.get_compose_file())["services"]
                self.assertEqual(len(services), 2 if external else 5)
                for service in services.values():
                    self.assertNotIn("DORIS_CLOUD_PREFIX", service["environment"])
                self.assert_sql_root(self.vault_root(obj), parent)

    def test_legacy_prefix_survives_two_saves(self):
        for external in (False, True):
            with self.subTest(external=external):
                obj = self.make_cluster(env="ci/old", external=external)
                self.add_services(obj)
                del obj._instance_storage_prefix
                del obj.cloud_store_config["DORIS_CLOUD_PREFIX"]
                Path(obj.get_path(), "meta").write_text(jsonpickle.dumps(obj))
                paths = []
                for _ in range(2):
                    restored = cluster.Cluster.load(obj.name)
                    restored.save()
                    paths.append(self.prefix(restored))
                    self.assertEqual(paths[-1], self.prefix(cluster.Cluster.load(obj.name)))
                self.assertTrue(paths[0].startswith("ci/old/"))
                self.assertEqual(*paths)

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
        self.assert_sql_root(self.vault_root(obj))

    def test_no_parent(self):
        self.assertTrue(self.prefix(self.make_cluster()).startswith("doris_docker_env_"))
        self.assert_sql_root(self.vault_root(self.make_cluster(sql=True)))


if __name__ == "__main__":
    unittest.main()
