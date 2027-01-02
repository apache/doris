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

import os
from pathlib import Path
import select
import socket
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from private_rpc_tls_fixture import Fixture, PORTS, engine_environment, package_root, reserve_ports


@patch.dict(os.environ, {"DORIS_JDK_21": "/test/jdk21"})
class PrivateRpcTlsFixtureTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)

    def tearDown(self):
        self.temporary.cleanup()

    def package(self, parent):
        for role in PORTS:
            (parent / role / "bin").mkdir(parents=True)
            (parent / role / "bin" / ("start_" + role + ".sh")).touch()
            (parent / role / "lib").mkdir()
            (parent / role / "lib" / ("doris-fe.jar" if role == "fe" else "doris_be")).touch()
        return parent

    def test_installed_and_checkout_package_layouts(self):
        installed = self.package(self.root / "installed")
        checkout = self.root / "checkout"
        output = self.package(checkout / "output")
        self.assertEqual(installed, package_root(installed))
        self.assertEqual(output, package_root(checkout))

    def test_missing_packages_fail_instead_of_skipping(self):
        with self.assertRaisesRegex(RuntimeError, "requires local FE and BE packages"):
            package_root(self.root)

    def test_backend_registration_retries_refused_connection_without_show(self):
        fixture = Fixture(self.package(self.root / "package"), self.root / "logs")
        self.addCleanup(fixture.close)
        fixture.clusters = {"local": {"ports": {"fe": {"query_port": 9030}},
                                      "backends": [{"heartbeat_service_port": 9050}]}}
        fixture.logs.mkdir(parents=True, exist_ok=True)
        replies = [subprocess.CompletedProcess([], 1, stderr="ERROR 2003 (HY000): Connection refused"),
                   subprocess.CompletedProcess([], 0)]
        with patch("private_rpc_tls_fixture.subprocess.run", side_effect=replies) as mysql:
            with patch("private_rpc_tls_fixture.time.sleep"):
                fixture.register_backends()
        self.assertEqual(2, mysql.call_count)
        for call in mysql.call_args_list:
            self.assertIn("ADD BACKEND", call.args[0][-1])

    def test_backend_registration_retries_a_mysql_timeout_until_ready(self):
        fixture = Fixture(self.package(self.root / "package"), self.root / "logs")
        self.addCleanup(fixture.close)
        fixture.clusters = {"local": {"ports": {"fe": {"query_port": 9030}},
                                      "backends": [{"heartbeat_service_port": 9050}]}}
        fixture.logs.mkdir(parents=True, exist_ok=True)
        adds = []

        def mysql(command, **kwargs):
            if "SHOW BACKENDS" in command[-1]:
                return subprocess.CompletedProcess(command, 0, stdout="BackendId\tHost\tHeartbeatPort\n")
            adds.append(command[-1])
            if len(adds) == 1:
                raise subprocess.TimeoutExpired(command, 10)
            return subprocess.CompletedProcess(command, 0)

        with patch("private_rpc_tls_fixture.subprocess.run", side_effect=mysql):
            with patch("private_rpc_tls_fixture.time.sleep"):
                fixture.register_backends()
        self.assertEqual(2, len(adds))

    def test_backend_registration_recovers_when_add_commits_before_timeout(self):
        fixture = Fixture(self.package(self.root / "package"), self.root / "logs")
        self.addCleanup(fixture.close)
        fixture.clusters = {"local": {"ports": {"fe": {"query_port": 9030}},
                                      "backends": [{"heartbeat_service_port": 9050}]}}
        fixture.logs.mkdir(parents=True, exist_ok=True)
        adds = []
        probes = []

        def mysql(command, **kwargs):
            statement = command[-1]
            if "SHOW BACKENDS" in statement:
                self.assertNotEqual(kwargs["stderr"], subprocess.STDOUT)
                os.write(kwargs["stderr"].fileno(), b"mysql: Deprecated program name\n")
                probes.append(statement)
                return subprocess.CompletedProcess(command, 0,
                        stdout="BackendId\tHost\tHeartbeatPort\n1\t127.0.0.1\t9050\n")
            adds.append(statement)
            raise subprocess.TimeoutExpired(command, 10, stderr=b"ADD warning\n")

        with patch("private_rpc_tls_fixture.subprocess.run", side_effect=mysql):
            with patch("private_rpc_tls_fixture.time.monotonic", side_effect=lambda: 121 if len(adds) > 1 else 0):
                with patch("private_rpc_tls_fixture.time.sleep"):
                    fixture.register_backends()
        self.assertEqual(1, len(adds), "A committed ADD must not be repeated after its reply is lost")
        self.assertEqual(1, len(probes))
        log = (fixture.logs / "local-register-backend-1.log").read_text()
        self.assertTrue(log.startswith("ADD warning\nmysql: Deprecated program name\nBackendId"), log)

    def test_duplicate_backend_after_timed_out_probe_requires_endpoint_check(self):
        fixture = Fixture(self.package(self.root / "package"), self.root / "logs")
        self.addCleanup(fixture.close)
        fixture.clusters = {"local": {"ports": {"fe": {"query_port": 9030}},
                                      "backends": [{"heartbeat_service_port": 9050}]}}
        fixture.logs.mkdir(parents=True, exist_ok=True)
        replies = [
            subprocess.TimeoutExpired("mysql", 10, stderr=b"ADD warning\n"),
            subprocess.TimeoutExpired("mysql", 10, output=b"partial SHOW\n"),
            subprocess.CompletedProcess([], 1, stderr="Backend already exists\n"),
            subprocess.CompletedProcess([], 0, stdout="Host\tHeartbeatPort\n127.0.0.1\t9050\n"),
        ]
        with patch("private_rpc_tls_fixture.subprocess.run", side_effect=replies) as mysql:
            with patch("private_rpc_tls_fixture.time.sleep"):
                fixture.register_backends()
        statements = [call.args[0][-1] for call in mysql.call_args_list]
        self.assertEqual(4, len(statements))
        for command, expected in zip(statements, ["ADD BACKEND", "SHOW BACKENDS"] * 2):
            self.assertIn(expected, command)
        log = (fixture.logs / "local-register-backend-1.log").read_text()
        self.assertEqual("ADD warning\npartial SHOW\nBackend already exists\n"
                         "Host\tHeartbeatPort\n127.0.0.1\t9050\n", log)

    def test_backend_registration_does_not_accept_another_heartbeat_endpoint(self):
        fixture = Fixture(self.package(self.root / "package"), self.root / "logs")
        self.addCleanup(fixture.close)
        fixture.clusters = {"local": {"ports": {"fe": {"query_port": 9030}},
                                      "backends": [{"heartbeat_service_port": 9050}]}}
        fixture.logs.mkdir(parents=True, exist_ok=True)
        adds = []
        probes = []

        def mysql(command, **kwargs):
            if "SHOW BACKENDS" in command[-1]:
                probes.append(command[-1])
                return subprocess.CompletedProcess(command, 0,
                        stdout="BackendId\tHost\tHeartbeatPort\n1\t127.0.0.1\t9051\n2\t127.0.0.2\t9050\n")
            adds.append(command[-1])
            raise subprocess.TimeoutExpired(command, 10)

        with patch("private_rpc_tls_fixture.subprocess.run", side_effect=mysql):
            with patch("private_rpc_tls_fixture.time.monotonic", side_effect=lambda: 121 if len(adds) > 1 else 0):
                with patch("private_rpc_tls_fixture.time.sleep"):
                    with self.assertRaisesRegex(RuntimeError, "could not register its backend"):
                        fixture.register_backends()
        self.assertEqual(1, len(probes), "Only the exact host and heartbeat port can prove registration")

    def test_backend_registration_timeout_still_obeys_the_startup_deadline(self):
        fixture = Fixture(self.package(self.root / "package"), self.root / "logs")
        self.addCleanup(fixture.close)
        fixture.clusters = {"local": {"ports": {"fe": {"query_port": 9030}},
                                      "backends": [{"heartbeat_service_port": 9050}]}}
        fixture.logs.mkdir(parents=True, exist_ok=True)
        with patch("private_rpc_tls_fixture.subprocess.run", side_effect=subprocess.TimeoutExpired("mysql", 10)):
            with patch("private_rpc_tls_fixture.time.monotonic", side_effect=[0, 121]):
                with self.assertRaisesRegex(RuntimeError, "could not register its backend"):
                    fixture.register_backends()

    def test_disposable_nodes_keep_configuration_scoped_to_their_roles(self):
        package = self.package(self.root / "package")
        configuration = package / "be/conf"
        configuration.mkdir()
        names = ("asan_suppr.conf", "ubsan_suppr.conf", "lsan_suppr.conf")
        for name in names:
            (configuration / name).write_text("# Packaged " + name + "\n")
        fixture = Fixture(package, self.root / "logs")
        try:
            fixture.prepare()
            frontends = [node for _, role, node in fixture.nodes if role == "fe"]
            self.assertEqual(2, len(frontends))
            for node in frontends:
                config = (node / "conf/fe.conf").read_text().splitlines()
                self.assertIn("allow_empty_password_for_root_admin = true", config)
            backends = [node for _, role, node in fixture.nodes if role == "be"]
            self.assertEqual(3, len(backends))
            self.assertEqual(2, len(fixture.clusters["local"]["backends"]))
            for node in backends:
                self.assertNotIn("allow_empty_password_for_root_admin", (node / "conf/be.conf").read_text())
                for name in names:
                    self.assertEqual((configuration / name).read_bytes(),
                                     (node / "conf" / name).read_bytes())
        finally:
            fixture.close()

    def test_pme_profile_owns_plugin_config_and_preserves_default_off_package(self):
        package = self.package(self.root / "package")
        configuration = package / "be/conf"
        configuration.mkdir()
        for name in ("asan_suppr.conf", "ubsan_suppr.conf", "lsan_suppr.conf"):
            (configuration / name).write_text("# Fixture suppression\n")
        plugin = package / "fe/plugins/connector/iceberg"
        (plugin / "lib").mkdir(parents=True)
        original = b"enable_encryption_read=false\n"
        (plugin / "iceberg.conf").write_bytes(original)
        (plugin / "lib/fixture.jar").write_bytes(b"immutable-jar")
        fixture = Fixture(package, self.root / "logs", profile="pme")
        try:
            with patch("private_rpc_tls_fixture.install_pme_column_key_provider") as install:
                fixture.prepare()
                install.assert_called_once()
            self.assertEqual({"local"}, set(fixture.clusters))
            self.assertEqual(2, len(fixture.clusters["local"]["backends"]))
            for _, role, node in fixture.nodes:
                conf = (node / "conf" / (role + ".conf")).read_text()
                self.assertIn("enable_tls = true", conf)
                if role == "fe":
                    child = node / "plugins/connector/iceberg"
                    self.assertFalse((child / "iceberg.conf").is_symlink())
                    self.assertIn("enable_encryption_read=true", (child / "iceberg.conf").read_text())
                    self.assertIn("parquet_column_key_provider_class=", (child / "iceberg.conf").read_text())
                    self.assertTrue((child / "lib/fixture.jar").is_symlink())
                    (child / "iceberg.conf").write_text("fixture-owned\n")
                    self.assertEqual(original, (plugin / "iceberg.conf").read_bytes())
                else:
                    self.assertIn("enable_java_support = true", conf)
                    self.assertIn("mem_limit = 32G", conf)
        finally:
            fixture.close()
        self.assertEqual(original, (plugin / "iceberg.conf").read_bytes())

    def test_port_ranges_are_distinct_and_bindable(self):
        used = set()
        first, second = reserve_ports(used), reserve_ports(used)
        self.assertTrue(set(first["fe"].values()).isdisjoint(second["fe"].values()))
        for ports in (first, second):
            offset = ports["fe"]["rpc_port"] - PORTS["fe"]["rpc_port"]
            for role, values in ports.items():
                for key, port in values.items():
                    self.assertEqual(offset, port - PORTS[role][key])
                    with socket.socket() as listener:
                        listener.bind(("127.0.0.1", port))

    def test_pme_profile_accepts_an_immutable_package(self):
        package = self.package(self.root / "immutable-package")
        configuration = package / "be/conf"
        configuration.mkdir()
        for name in ("asan_suppr.conf", "ubsan_suppr.conf", "lsan_suppr.conf"):
            (configuration / name).write_text("# Fixture suppression\n")
        plugin = package / "fe/plugins/connector/iceberg"
        (plugin / "lib").mkdir(parents=True)
        (plugin / "iceberg.conf").write_text("enable_encryption_read=false\n")
        (plugin / "lib/fixture.jar").write_bytes(b"immutable-jar")
        for path in sorted(package.rglob("*"), reverse=True):
            path.chmod(0o555 if path.is_dir() else 0o444)
        fixture = Fixture(package, self.root / "logs", profile="pme")
        try:
            with patch("private_rpc_tls_fixture.install_pme_column_key_provider"):
                fixture.prepare()
            for _, role, node in fixture.nodes:
                (node / "bin/owned-pid-probe").write_text("owned\n")
                if role == "fe":
                    (node / "plugins/connector/iceberg/lib/owned-provider-probe").write_text("owned\n")
            self.assertEqual("enable_encryption_read=false\n", (plugin / "iceberg.conf").read_text())
        finally:
            # Restore only these owned test trees so a failed permission assertion cannot hide cleanup.
            for root in (package, fixture.root):
                for path in [root, *root.rglob("*")]:
                    if path.exists() and not path.is_symlink():
                        path.chmod(0o755 if path.is_dir() else 0o644)
            fixture.close()

    def test_engines_do_not_inherit_runner_credentials(self):
        with patch.dict(os.environ, {"GH_TOKEN": "test-only", "AWS_SECRET_ACCESS_KEY": "test-only",
                                     "JAVA_HOME": "/test/jdk17", "BASH_ENV": "/test/startup"}):
            environment = engine_environment()
            self.assertEqual("/test/jdk21", environment["JAVA_HOME"])
            self.assertNotIn("GH_TOKEN", environment)
            self.assertNotIn("AWS_SECRET_ACCESS_KEY", environment)
            self.assertNotIn("BASH_ENV", environment)

    def test_engine_falls_back_only_to_jdk21_java_home(self):
        java_bin = self.root / "bin"
        java_bin.mkdir()
        for tool in ("java", "javac"):
            (java_bin / tool).touch(mode=0o755)
        release = self.root / "release"
        with patch.dict(os.environ, {"JAVA_HOME": str(self.root), "PATH": "/usr/bin"}, clear=True):
            release.write_text('JAVA_VERSION="21.0.13.1"\n')
            env = engine_environment()
            self.assertEqual(str(self.root), env["JAVA_HOME"])
            self.assertEqual(f"{java_bin}:/usr/bin", env["PATH"])
            release.write_text('JAVA_VERSION="17.0.16"\n')
            with self.assertRaisesRegex(RuntimeError, "requires JDK 21"):
                engine_environment()

    def test_ports_reject_listeners_on_other_local_addresses(self):
        used = set()
        initial = reserve_ports(used)
        fallback = reserve_ports(used)
        port = initial["fe"]["rpc_port"]
        offset = port - PORTS["fe"]["rpc_port"]
        fallback_offset = fallback["fe"]["rpc_port"] - PORTS["fe"]["rpc_port"]
        with socket.socket() as listener:
            listener.bind(("127.0.0.2", port))
            with patch("private_rpc_tls_fixture.random.SystemRandom") as random_source:
                random_source.return_value.randrange.side_effect = [offset, fallback_offset]
                ports = reserve_ports(set())
        self.assertEqual(fallback, ports)

    def test_cleanup_stops_owned_process_after_partial_startup(self):
        fixture = Fixture(self.package(self.root / "package"), self.root / "logs")
        self.addCleanup(lambda: fixture.root.exists() and fixture.close())
        node = fixture.root / "local/fe"
        (node / "bin").mkdir(parents=True)
        environment = engine_environment()
        environment["DORIS_HOME"] = str(node)
        process = subprocess.Popen([sys.executable, "-c",
                                    "import time; print('ready', flush=True); time.sleep(120)"],
                                   env=environment, stdout=subprocess.PIPE, text=True)
        fixture.nodes = [("local", "fe", node), ("local", "be", fixture.root / "local/be")]
        try:
            # Real daemons publish a PID after exec installs their ownership environment. Mirror that
            # ordering so a busy host cannot make cleanup mistake this not-yet-exec'd child for a foreign PID.
            self.assertTrue(select.select([process.stdout], [], [], 5)[0], "Child must publish readiness")
            self.assertEqual("ready", process.stdout.readline().strip())
            (node / "bin/fe.pid").write_text(str(process.pid))
            fixture.close()
            self.assertIsNotNone(process.wait(timeout=5))
            self.assertFalse(fixture.root.exists())
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
            process.stdout.close()

    def test_empty_pid_rewrite_keeps_live_process_owned_and_cleanup_stops_it(self):
        fixture = Fixture(self.package(self.root / "package"), self.root / "logs")
        node = fixture.root / "local/fe"
        (node / "bin").mkdir(parents=True)
        environment = engine_environment()
        environment["DORIS_HOME"] = str(node)
        process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"], env=environment)
        pid_file = node / "bin/fe.pid"
        pid_file.write_text(str(process.pid))
        fixture.nodes = [("local", "fe", node)]
        try:
            self.assertEqual(process.pid, fixture.owned_pid("fe", node))
            pid_file.write_text("")
            self.assertIsNone(process.poll())
            self.assertEqual(process.pid, fixture.owned_pid("fe", node))
            fixture.close()
            self.assertIsNotNone(process.wait(timeout=5))
            self.assertFalse(fixture.root.exists())
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
            if fixture.root.exists():
                fixture.close()

    def test_cached_pid_still_checks_process_ownership_and_exit(self):
        fixture = Fixture(self.package(self.root / "package"), self.root / "logs")
        node = fixture.root / "local/fe"
        (node / "bin").mkdir(parents=True)
        environment = engine_environment()
        environment["DORIS_HOME"] = str(node)
        process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"], env=environment)
        pid_file = node / "bin/fe.pid"
        pid_file.write_text(str(process.pid))
        fixture.nodes = [("local", "fe", node)]
        try:
            self.assertEqual(process.pid, fixture.owned_pid("fe", node))
            pid_file.write_text("")
            with patch("private_rpc_tls_fixture.Path.read_bytes", return_value=b"DORIS_HOME=foreign\0"):
                self.assertIsNone(fixture.owned_pid("fe", node))
            self.assertEqual(process.pid, fixture.owned_pid("fe", node))
            process.terminate()
            process.wait(timeout=5)
            self.assertIsNone(fixture.owned_pid("fe", node))
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
            fixture.close()

    def test_cleanup_never_stops_a_foreign_pid(self):
        fixture = Fixture(self.package(self.root / "package"), self.root / "logs")
        node = fixture.root / "local/fe"
        (node / "bin").mkdir(parents=True)
        environment = engine_environment()
        environment["DORIS_HOME"] = str(self.root / "foreign")
        process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"], env=environment)
        (node / "bin/fe.pid").write_text(str(process.pid))
        fixture.nodes = [("local", "fe", node)]
        try:
            fixture.close()
            self.assertIsNone(process.poll())
        finally:
            process.kill()
            process.wait(timeout=5)

    def test_log_archive_failure_still_removes_private_keys(self):
        fixture = Fixture(self.package(self.root / "package"), self.root / "logs")
        node = fixture.root / "local/fe"
        (node / "log").mkdir(parents=True)
        (fixture.root / "identity.key").write_text("test-only")
        fixture.nodes = [("local", "fe", node)]
        with patch("private_rpc_tls_fixture.shutil.copytree", side_effect=OSError("log disk full")):
            with self.assertRaisesRegex(OSError, "log disk full"):
                fixture.close()
        self.assertFalse(fixture.root.exists())


if __name__ == "__main__":
    unittest.main()
