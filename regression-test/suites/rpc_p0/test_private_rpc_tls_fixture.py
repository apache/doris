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

import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from private_rpc_tls_fixture import Fixture, PORTS, engine_environment, package_root, reserve_ports

LAUNCHER = Path(__file__).resolve().parents[3] / "run-regression-test.sh"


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

    def jdk_home(self, name, major):
        home = self.root / name
        java = home / "bin/java"
        java.parent.mkdir(parents=True)
        java.write_text(f"#!{sys.executable}\nimport sys\n"
                        f"print('    java.specification.version = {major}', file=sys.stderr)\n")
        java.chmod(0o755)
        javac = home / "bin/javac"
        javac.write_text(f"#!{sys.executable}\n")
        javac.chmod(0o755)
        (home / "release").write_text(f'JAVA_VERSION="{major}.0.1"\n')
        return home

    def run_launcher(self, jvm_dirs=(), **overrides):
        workspace = self.root / f"launcher-{len(list(self.root.glob('launcher-*')))}"
        bin_dir = workspace / "bin"
        bin_dir.mkdir(parents=True)
        script = workspace / "run-regression-test.sh"
        script.write_text(LAUNCHER.read_text())
        uname = bin_dir / "uname"
        uname.write_text("#!/bin/sh\necho Linux\n")
        uname.chmod(0o755)
        find = bin_dir / "find"
        find.write_text(f"#!{sys.executable}\nimport os, sys\n"
                        "if '/usr/lib/jvm' in sys.argv:\n"
                        "    for path in filter(None, os.environ.get('FAKE_JVM_DIRS', '').splitlines()):\n"
                        "        print(path)\n")
        find.chmod(0o755)
        dump = workspace / "launcher-env.json"
        mvn = bin_dir / "mvn"
        mvn.write_text(f"#!{sys.executable}\nimport json, os\n"
                       "with open(os.environ['LAUNCHER_ENV_DUMP'], 'w') as output:\n"
                       "    json.dump(dict(os.environ), output)\n"
                       "raise SystemExit(1)\n")
        mvn.chmod(0o755)
        env = {
            "PATH": f"{bin_dir}:/usr/bin:/bin",
            "FAKE_JVM_DIRS": "\n".join(str(path) for path in jvm_dirs),
            "LAUNCHER_ENV_DUMP": str(dump),
        }
        env.update({key: str(value) for key, value in overrides.items() if value is not None})
        result = subprocess.run(["bash", str(script)], env=env, cwd=workspace,
                                text=True, capture_output=True, timeout=30, check=False)
        captured = json.loads(dump.read_text()) if dump.is_file() else None
        return result, captured

    def fixture_engine_java_home(self, launcher_env):
        with patch.dict(os.environ, {key: launcher_env[key] for key in
                                     ("JAVA_HOME", "DORIS_JDK_21", "JDK_21", "PATH")
                                     if key in launcher_env}, clear=True):
            return engine_environment()["JAVA_HOME"]

    def test_launcher_falls_back_to_jdk21_when_only_jdk21_is_installed(self):
        jdk21 = self.jdk_home("only-jdk21", 21)
        result, env = self.run_launcher(JAVA_HOME=jdk21)
        self.assertIn(f"Using JDK 21: {jdk21}", result.stdout, result.stderr)
        self.assertEqual(str(jdk21), env["JAVA_HOME"])
        self.assertEqual(str(jdk21), self.fixture_engine_java_home(env))

    def test_launcher_prefers_jdk17_and_exports_jdk21_from_the_runner_java_home(self):
        jdk17 = self.jdk_home("both-jdk17", 17)
        jdk21 = self.jdk_home("both-jdk21", 21)
        result, env = self.run_launcher(JAVA_HOME=jdk21, JDK_17=jdk17)
        self.assertIn(f"Using JDK 17: {jdk17}", result.stdout, result.stderr)
        self.assertEqual(str(jdk17), env["JAVA_HOME"])
        self.assertEqual(str(jdk21), env.get("DORIS_JDK_21"))
        self.assertEqual(str(jdk21), self.fixture_engine_java_home(env))

    @unittest.skipUnless(Path("/usr/lib/jvm").is_dir(), "system JDK discovery uses /usr/lib/jvm on Linux")
    def test_launcher_discovers_jdk21_when_jdk17_is_the_runner_java_home(self):
        jdk17 = self.jdk_home("discover-jdk17", 17)
        jdk21 = self.jdk_home("discover-jdk21", 21)
        result, env = self.run_launcher(JAVA_HOME=jdk17, jvm_dirs=[jdk17, jdk21])
        self.assertIn(f"Using JDK 17: {jdk17}", result.stdout, result.stderr)
        self.assertEqual(str(jdk17), env["JAVA_HOME"])
        self.assertEqual(str(jdk21), env.get("DORIS_JDK_21"))
        self.assertEqual(str(jdk21), self.fixture_engine_java_home(env))

    def test_launcher_keeps_jdk17_only_when_only_jdk17_is_installed(self):
        jdk17 = self.jdk_home("only-jdk17", 17)
        result, env = self.run_launcher(JAVA_HOME=jdk17)
        self.assertIn(f"Using JDK 17: {jdk17}", result.stdout, result.stderr)
        self.assertEqual(str(jdk17), env["JAVA_HOME"])
        self.assertNotIn("DORIS_JDK_21", env)
        with self.assertRaisesRegex(RuntimeError, "requires JDK 21"):
            self.fixture_engine_java_home(env)

    def test_launcher_preserves_explicit_jdk21_overrides(self):
        jdk17 = self.jdk_home("override-jdk17", 17)
        jdk21 = self.jdk_home("override-jdk21", 21)
        result, env = self.run_launcher(JAVA_HOME=jdk17, JDK_21=jdk21)
        self.assertIn(f"Using JDK 17: {jdk17}", result.stdout, result.stderr)
        self.assertEqual(str(jdk21), env["JDK_21"])
        self.assertNotIn("DORIS_JDK_21", env)
        self.assertEqual(str(jdk21), self.fixture_engine_java_home(env))
        result, env = self.run_launcher(JAVA_HOME=jdk17, DORIS_JDK_21=jdk21)
        self.assertEqual(str(jdk21), env["DORIS_JDK_21"])
        self.assertEqual(str(jdk21), self.fixture_engine_java_home(env))

    def test_launcher_reports_when_no_supported_jdk_is_installed(self):
        jdk11 = self.jdk_home("unsupported-jdk11", 11)
        result, env = self.run_launcher(JAVA_HOME=jdk11, jvm_dirs=[jdk11])
        self.assertEqual(1, result.returncode)
        self.assertIn("JDK 17 or JDK 21 is required", result.stderr)
        self.assertIsNone(env)

    def test_installed_and_checkout_package_layouts(self):
        installed = self.package(self.root / "installed")
        checkout = self.root / "checkout"
        output = self.package(checkout / "output")
        self.assertEqual(installed, package_root(installed))
        self.assertEqual(output, package_root(checkout))

    def test_missing_packages_fail_instead_of_skipping(self):
        with self.assertRaisesRegex(RuntimeError, "requires local FE and BE packages"):
            package_root(self.root)

    def test_backend_registration_retries_a_mysql_timeout_until_ready(self):
        fixture = Fixture(self.package(self.root / "package"), self.root / "logs")
        fixture.clusters = {"local": {"ports": {"fe": {"query_port": 9030}},
                                      "backends": [{"heartbeat_service_port": 9050}]}}
        fixture.logs.mkdir(parents=True, exist_ok=True)
        with patch("private_rpc_tls_fixture.subprocess.run", side_effect=[
                subprocess.TimeoutExpired("mysql", 10), subprocess.CompletedProcess("mysql", 0)]) as run:
            with patch("private_rpc_tls_fixture.time.sleep"):
                fixture.register_backends()
        self.assertEqual(2, run.call_count)

    def test_backend_registration_timeout_still_obeys_the_startup_deadline(self):
        fixture = Fixture(self.package(self.root / "package"), self.root / "logs")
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
        node = fixture.root / "local/fe"
        (node / "bin").mkdir(parents=True)
        environment = engine_environment()
        environment["DORIS_HOME"] = str(node)
        process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"], env=environment)
        (node / "bin/fe.pid").write_text(str(process.pid))
        fixture.nodes = [("local", "fe", node), ("local", "be", fixture.root / "local/be")]
        try:
            fixture.close()
            self.assertIsNotNone(process.wait(timeout=5))
            self.assertFalse(fixture.root.exists())
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)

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
