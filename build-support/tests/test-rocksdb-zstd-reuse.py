#!/usr/bin/env python3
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

import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
import zipfile


ROOT = Path(__file__).resolve().parents[2]
HELPER = "docker/thirdparties/rocksdb-jni-helpers.sh"


class RocksDBReuseTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        for name in (HELPER, "docker/thirdparties/lance-jni-helpers.sh",
                     "build-support/python3.sh"):
            dest = self.root / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / name, dest)
        self.env = dict(os.environ, DORIS_HOME=str(self.root),
                        DORIS_THIRDPARTY=str(self.root / "sdk"),
                        DORIS_OUTPUT=str(self.root / "output"),
                        TARGET_SYSTEM=os.uname().sysname, TARGET_ARCH=os.uname().machine,
                        DORIS_BUILD_PYTHON3=sys.executable)
        self.plugin = self.root / "output/be/plugins/jni/fluss"
        self.plugin.mkdir(parents=True)
        self.entry = self.shell('. "$DORIS_HOME/' + HELPER + '"\n'
                                'rocksdb_jni_entry "$TARGET_SYSTEM" "$TARGET_ARCH"').stdout.strip()

    def shell(self, script, **kwargs):
        return subprocess.run(["bash", "-euc", script], cwd=str(self.root), env=self.env,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              universal_newlines=True, **kwargs)

    def library(self, version):
        library = self.root / ("native-" + version)
        result = subprocess.run(["cc", "-shared", "-fPIC", "-x", "c", "-", "-o", str(library)],
                                input='const char* ZSTD_versionString(void) { return "' + version + '"; }',
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                universal_newlines=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        return library

    def jar(self, library, extra=False):
        jar = self.plugin / "fluss-client.jar"
        with zipfile.ZipFile(str(jar), "w") as archive:
            archive.writestr("org/rocksdb/RocksDB.class", b"unchanged")
            archive.write(str(library), self.entry)
            if extra:
                archive.writestr("librocksdbjni-unused-platform.so", b"old")
        return jar

    def package(self, build_java):
        source = (ROOT / "build.sh").read_text()
        start = source.index('    FLUSS_BE_PLUGIN=')
        end = source.index('    unset FLUSS_BE_PLUGIN', start) + len('    unset FLUSS_BE_PLUGIN')
        self.env["BUILD_BE_JAVA_EXTENSIONS"] = str(build_java)
        return self.shell('require_zstd_provenance() { :; }\n' + source[start:end])

    def forbid_build(self):
        with (self.root / HELPER).open("a") as out:
            out.write('\nrocksdb_jni_build() { echo unexpected-native-build >&2; return 77; }\n')

    def test_retained_current_native_needs_no_cache_and_preserves_jar(self):
        jar = self.jar(self.library("1.6.0"))
        before = hashlib.sha256(jar.read_bytes()).hexdigest()
        self.forbid_build()
        result = self.package(0)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(hashlib.sha256(jar.read_bytes()).hexdigest(), before)
        self.assertFalse((self.root / ".cache").exists())

    def test_retained_old_extra_or_invalid_native_fails_without_rebuild(self):
        self.forbid_build()
        for version, extra in (("1.5.7", False), ("1.6.0", True)):
            with self.subTest(version=version, extra=extra):
                self.jar(self.library(version), extra)
                result = self.package(0)
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn("unexpected-native-build", result.stderr)
                self.assertIn("Rebuild BE Java extensions", result.stderr)
        invalid = self.root / "invalid"
        invalid.write_bytes(b"not a native library")
        self.jar(invalid)
        result = self.package(0)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Rebuild BE Java extensions", result.stderr)

    def test_new_java_package_replaces_native(self):
        jar = self.jar(self.library("1.5.7"), extra=True)
        self.library("1.6.0")
        with (self.root / HELPER).open("a") as out:
            out.write('\nrocksdb_jni_build() { echo "$DORIS_HOME/native-1.6.0"; }\n')
        result = self.package(1)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        with zipfile.ZipFile(str(jar)) as archive:
            self.assertEqual([n for n in archive.namelist() if n.startswith("librocksdbjni")],
                             [self.entry])
            self.assertEqual(archive.read(self.entry), (self.root / "native-1.6.0").read_bytes())

    def test_public_builder_does_not_write_to_read_only_sdk(self):
        sdk = self.root / "sdk/installed"
        sdk.mkdir(parents=True)
        sdk.chmod(0o555)
        self.addCleanup(sdk.chmod, 0o755)
        with (self.root / HELPER).open("a") as out:
            # Keep the public cache selection and actual interprocess lock.
            out.write('\nrocksdb_jni_build_locked() { test "$4" = 1; echo "$5"; }\n')
        result = self.shell('. "$DORIS_HOME/' + HELPER + '"\nPARALLEL=1\n'
                            'rocksdb_jni_build "$DORIS_THIRDPARTY" "$TARGET_SYSTEM" "$TARGET_ARCH"')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(result.stdout.strip(), str(self.root / ".cache/rocksdb-jni"))
        self.assertEqual(list(sdk.iterdir()), [])
        self.assertTrue((self.root / ".cache/rocksdb-jni/build.lock").is_file())
        # A previously populated SDK must not require opening its lock for writing.
        sdk.chmod(0o755)
        old_cache = sdk / "rocksdb-jni"
        old_cache.mkdir()
        old_lock = old_cache / "build.lock"
        old_lock.touch()
        old_lock.chmod(0o444)
        old_cache.chmod(0o555)
        self.addCleanup(old_cache.chmod, 0o755)
        sdk.chmod(0o555)
        result = self.shell('. "$DORIS_HOME/' + HELPER + '"\nPARALLEL=1\n'
                            'rocksdb_jni_build "$DORIS_THIRDPARTY" "$TARGET_SYSTEM" "$TARGET_ARCH"')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(old_lock.read_bytes(), b"")

    def test_relative_python_survives_chdir_and_child_shell(self):
        venv = self.root / "venv/bin"
        venv.mkdir(parents=True)
        (venv / "python").symlink_to(sys.executable)
        self.env["DORIS_BUILD_PYTHON3"] = "./venv/bin/python"
        result = self.shell('. "$DORIS_HOME/build-support/python3.sh"\n'
                            'cd "$DORIS_HOME/docker"\n'
                            'bash "$DORIS_HOME/build-support/python3.sh" -c '
                            "'import sys; print(sys.executable)'\n")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(Path(result.stdout.strip()), venv / "python")


if __name__ == "__main__":
    unittest.main()
