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

"""Exercise Rust zstd patch recovery and Cargo linkage without network access."""

import difflib
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]


class RustZstdPatchTest(unittest.TestCase):
    def test_patch_retry_after_missing_marker(self):
        for package, name in (("LANCE_C", "lance-c"), ("PAIMON_RUST", "paimon-rust")):
            with self.subTest(package=package), tempfile.TemporaryDirectory() as directory:
                work = Path(directory)
                source = work / "src" / name
                source.mkdir(parents=True)
                patches = work / "patches"
                patches.mkdir()
                old_lock = 'name = "zstd-sys"\nversion = "2.0.16+zstd.1.5.7"\n'
                new_lock = 'name = "zstd-sys"\nversion = "2.2.0+zstd.1.6.0"\n'
                (source / "Cargo.lock").write_text(old_lock)
                (source / "Cargo.toml").write_text('name = "upstream"\n')
                archive = work / "src" / (name + ".tar.gz")
                with tarfile.open(str(archive), "w:gz") as output:
                    output.add(str(source), arcname=name)
                shutil.rmtree(str(source))
                checksum = hashlib.md5(archive.read_bytes()).hexdigest()
                (work / "vars.sh").write_text(
                    'TP_SOURCE_DIR="${TP_DIR}/src"\nTP_PATCH_DIR="${TP_DIR}/patches"\n'
                    + 'TP_ARCHIVES=(' + package + ')\n'
                    + package + '_NAME=' + archive.name + '\n'
                    + package + '_SOURCE=' + name + '\n'
                    + package + '_DOWNLOAD=https://example.invalid/' + archive.name + '\n'
                    + package + '_MD5SUM=' + checksum + '\n')
                for filename, before, after, patch_name in (
                        ("Cargo.lock", old_lock, new_lock, name + "-zstd-1.6.0.patch"),
                        ("Cargo.toml", 'name = "upstream"\n', 'name = "foyer"\n',
                         "lance-c-foyer.patch")):
                    (patches / patch_name).write_text("".join(difflib.unified_diff(
                        before.splitlines(True), after.splitlines(True),
                        fromfile="a/" + filename, tofile="b/" + filename)))
                env = dict(os.environ, TP_DIR=str(work), DORIS_HOME=str(work))

                def run():
                    return subprocess.run(["bash", str(ROOT / "thirdparty/download-thirdparty.sh"),
                                           package], env=env, stdout=subprocess.PIPE,
                                          stderr=subprocess.PIPE, universal_newlines=True)

                def succeeds():
                    result = run()
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    self.assertEqual((source / "Cargo.lock").read_text(), new_lock)
                    self.assertTrue(marker.exists())

                marker = source / "patched_mark_zstd_1_6_0"
                succeeds()
                # Model interruption after Cargo.lock is published but before touch.
                marker.unlink()
                sentinel = source / "keep-local-file"
                sentinel.write_text("keep")
                succeeds()
                self.assertEqual(sentinel.read_text(), "keep")
                succeeds()
                # An unrelated lockfile must fail and must not get a completion marker.
                marker.unlink()
                (source / "Cargo.lock").write_text("incompatible lockfile\n")
                result = run()
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(marker.exists())


class RustZstdTest(unittest.TestCase):
    def test_external_provider(self):
        with tempfile.TemporaryDirectory(prefix="doris-rust-zstd-") as directory:
            work = Path(directory)
            # Exercise TOML quoting, not only a typical /opt/thirdparty prefix.
            installed = work / 'SDK with spaces and "quotes"'
            (installed / "lib64").mkdir(parents=True)
            (installed / "include").mkdir()
            config = work / "zstd.toml"
            env = dict(os.environ, PREFIX=str(installed), CONFIG=str(config),
                       HELPER=str(ROOT / "thirdparty/rust-zstd.sh"),
                       CARGO_TARGET_DIR=str(work / "target"))

            def run(*args, **kwargs):
                result = subprocess.run(args, cwd=work, env=env,
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                        universal_newlines=True, **kwargs)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                return result

            run("bash", "-ec", '. "$HELPER"; write_rust_zstd_config "$PREFIX" "$CONFIG"')
            (work / "zstd.c").write_text("unsigned ZSTD_versionNumber(void) { return 10600; }\n")
            run(os.environ.get("CC", "cc"), "-c", "zstd.c", "-o", "zstd.o")
            run(os.environ.get("AR", "ar"), "rcs", str(installed / "lib64/libzstd.a"), "zstd.o")
            cargo = os.environ.get("CARGO", "cargo")
            archives = []
            for name in ("lance_probe", "paimon_probe"):
                crate = work / name
                (crate / "src").mkdir(parents=True)
                (crate / "Cargo.toml").write_text(
                    '[package]\nname = "' + name + '"\nversion = "0.1.0"\n'
                    'edition = "2021"\nlinks = "zstd"\n[workspace]\n'
                    '[lib]\ncrate-type = ["staticlib"]\n')
                # If the override is not applied, this must fail instead of silently
                # compiling another native implementation.
                (crate / "build.rs").write_text('fn main() { panic!("override missing"); }\n')
                (crate / "src/lib.rs").write_text(
                    'extern "C" { fn ZSTD_versionNumber() -> u32; }\n'
                    '#[no_mangle]\npub extern "C" fn ' + name + '() -> u32 {\n'
                    '    unsafe { ZSTD_versionNumber() }\n}\n')
                manifest = str(crate / "Cargo.toml")
                result = subprocess.run([cargo, "build", "--offline", "--manifest-path", manifest],
                                        cwd=work, env=env, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, universal_newlines=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("override missing", result.stderr)
                run(cargo, "build", "--offline", "--manifest-path", manifest,
                    "--config", str(config))
                archive = work / "target/debug" / ("lib" + name + ".a")
                symbols = run(os.environ.get("NM", "nm"), "-g", "-P", str(archive)).stdout
                versions = [line.split()[1] for line in symbols.splitlines()
                            if line.split() and line.split()[0].lstrip("_") == "ZSTD_versionNumber"]
                self.assertTrue(versions, "The Rust archive must reference the external provider")
                self.assertEqual(set(versions), {"U"}, "The Rust archive must not bundle zstd")
                archives.append(str(archive))
            (work / "main.c").write_text(
                'extern unsigned lance_probe(void), paimon_probe(void), ZSTD_versionNumber(void);\n'
                'int main(void) { return lance_probe() != 10600 || paimon_probe() != 10600 '
                '|| ZSTD_versionNumber() != 10600; }\n')
            libraries = ["-lpthread", "-ldl", "-lm"] if os.uname().sysname == "Linux" else []
            run(os.environ.get("CC", "cc"), "main.c", *archives,
                str(installed / "lib64/libzstd.a"), *libraries, "-o", "probe")
            run(str(work / "probe"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
