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

"""Run with python3 thirdparty/test/paimon-build-test.py; no Rust downloads required."""

import hashlib
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]


class PaimonBuildTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.work = Path(self.temp.name)
        self.env = dict(os.environ)
        for key in ("CARGO", "CARGO_NET_OFFLINE", "RUSTUP_TOOLCHAIN", "DORIS_BRANCH"):
            self.env.pop(key, None)

    def write(self, name, text=""):
        path = self.work / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        return path

    def executable(self, name, text):
        path = self.write(name, "#!/bin/bash\nset -e\n" + text)
        path.chmod(0o755)
        return path

    def run_bash(self, script):
        return subprocess.run(["bash", "-ec", script], env=self.env,
                              cwd=self.work, text=True, capture_output=True)

    def check_install(self, system, missing, clean=0, empty=None, expect_rebuild=False, installed_only=False,
                      build_be=1, compile_bench=0, expect_reuse=False, stale=None, rebuild_stale=None, cloud=False,
                      expect_rejected=False, corrupt=None):
        # Subtests share the fixture directory; a prior rebuild must not mask a later skipped gate.
        (self.work / "build.log").unlink(missing_ok=True)
        if missing is not None:
            (self.work / "installed" / missing).unlink(missing_ok=True)
        script = (ROOT / "build.sh").read_text()
        gate = script[script.index("# build thirdparty libraries if necessary."):
                      script.index("update_submodule() {")]
        sentinel = re.search(r"else\n    LAST_THIRDPARTY_LIB='([^']+)'", gate)[1]
        if system == "Darwin":
            sentinel = "libbrotlienc.a"
        files = ["lib/" + sentinel, "lib64/liblance_c.a", "lib64/libpaimon_c.a",
                 "lib/libavrocpp_s.a", "include/avro/Generic.hh",
                 "include/paimon_rust/paimon.h", "lib64/libzstd.a"]
        for name in files:
            if name != missing:
                self.write("installed/" + name, "" if name == empty else "complete")
        for archive in ("libzstd.a", "liblance_c.a", "libpaimon_c.a"):
            build_id = "zstd-1.6.0" if archive == "libzstd.a" else "zstd-1.6.0-external"
            stamp = self.work / "installed/lib64" / (archive + "." + build_id + ".sha256")
            stamp.unlink(missing_ok=True)
            if archive != stale and (self.work / "installed/lib64" / archive).exists():
                entries = []
                for name in (archive,):
                    contents = (self.work / "installed/lib64" / name).read_bytes()
                    entries.append(hashlib.sha256(contents).hexdigest() + "  " + name)
                stamp.write_text("\n".join(entries) + "\n")
        if corrupt:
            self.write("installed/lib64/" + corrupt, "replaced archive")
        before = {path.relative_to(self.work): path.read_bytes()
                  for path in (self.work / "installed").rglob("*") if path.is_file()}
        # Execute the real installation gate, replacing only the expensive build.
        if not installed_only:
            self.executable("build-thirdparty.sh", '''
printf "%s\\n" "$*" > "$BUILD_LOG"
. "${DORIS_HOME}/thirdparty/zstd-provenance.sh"
mkdir -p "${DORIS_THIRDPARTY}/installed/lib64"
for archive in libzstd.a liblance_c.a libpaimon_c.a; do
    echo rebuilt > "${DORIS_THIRDPARTY}/installed/lib64/${archive}"
done
for archive in libzstd.a liblance_c.a libpaimon_c.a; do
    if [[ "${REBUILD_STALE}" != all && "${REBUILD_STALE}" != "${archive}" ]]; then
        build_id=zstd-1.6.0-external
        if [[ "${archive}" == libzstd.a ]]; then build_id=zstd-1.6.0; fi
        record_zstd_provenance "${DORIS_THIRDPARTY}/installed" "${archive}" "${build_id}"
    fi
done
''')
        self.env.update(DORIS_HOME=str(ROOT), DORIS_THIRDPARTY=str(self.work), TARGET_SYSTEM=system,
                        CLEAN=str(clean), PARALLEL="2", BUILD_LOG=str(self.work / "build.log"),
                        BUILD_BE=str(build_be), COMPILE_BENCH=str(compile_bench),
                        REBUILD_STALE=rebuild_stale or "", BUILD_CLOUD="1" if cloud else "0")
        result = self.run_bash(gate)
        if expect_rejected:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("matching this Doris revision", result.stderr)
            self.assertFalse((self.work / "build.log").exists(), "Do not invoke the external builder")
            after = {path.relative_to(self.work): path.read_bytes()
                     for path in (self.work / "installed").rglob("*") if path.is_file()}
            self.assertEqual(after, before, "Reject an incompatible SDK without changing its files")
            return
        rebuild = (missing is not None or expect_rebuild) and not expect_reuse
        if installed_only and rebuild:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("Refresh the compilation image", result.stderr)
            self.assertEqual((self.work / "installed/lib64/liblance_c.a").read_text(), "complete")
            return
        if rebuild_stale:
            self.assertNotEqual(result.returncode, 0, "A successful builder must not admit stale archives")
            self.assertIn("matching this Doris revision", result.stderr)
            self.assertTrue((self.work / "build.log").exists())
            return
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((self.work / "build.log").exists(), rebuild)
        if rebuild:
            args = (self.work / "build.log").read_text().strip()
            self.assertEqual(args, "-j 2" + (" --clean" if clean else ""))
            # A full rebuild also replaces Lance built with the previous Rust version.
            self.assertEqual((self.work / "installed/lib64/liblance_c.a").read_text(), "rebuilt\n")
        else:
            self.assertEqual((self.work / "installed/lib64/liblance_c.a").read_text(), "complete")

    def test_successful_stale_rebuild_is_rejected(self):
        for stale in ("all", "libzstd.a", "liblance_c.a", "libpaimon_c.a"):
            with self.subTest(stale=stale):
                self.check_install("Linux", "lib64/libpaimon_c.a",
                                   rebuild_stale=stale)

    def test_stale_source_sdk_preserves_dependencies(self):
        for archive in ("libzstd.a", "liblance_c.a", "libpaimon_c.a"):
            with self.subTest(archive=archive):
                self.check_install("Linux", None, stale=archive, rebuild_stale="all",
                                   expect_rejected=True)

    def test_replaced_source_sdk_preserves_dependencies(self):
        for archive in ("libzstd.a", "liblance_c.a", "libpaimon_c.a"):
            with self.subTest(archive=archive):
                self.check_install("Linux", None, corrupt=archive, expect_rejected=True)

    def test_compile_bench_preserves_stale_sdk(self):
        self.check_install("Linux", None, build_be=0, compile_bench=1,
                           stale="libzstd.a", expect_rejected=True)

    def test_stale_installed_only_image_preserves_dependencies(self):
        for archive in ("libzstd.a", "liblance_c.a", "libpaimon_c.a"):
            with self.subTest(archive=archive):
                self.check_install("Linux", None, installed_only=True, stale=archive,
                                   expect_rejected=True)

    def test_java_targets_reuse_sdk_without_zstd_provenance(self):
        self.check_install("Linux", None, installed_only=True, stale="libzstd.a", build_be=0)

    def test_cloud_target_does_not_require_rust_provenance(self):
        self.check_install("Linux", None, installed_only=True, stale="liblance_c.a",
                           build_be=0, cloud=True)

    def test_old_linux_install_rebuilds(self):
        self.check_install("Linux", "lib64/libpaimon_c.a")

    def test_old_macos_install_rebuilds(self):
        self.check_install("Darwin", "lib64/libpaimon_c.a")

    def test_missing_header_rebuilds(self):
        self.check_install("Linux", "include/paimon_rust/paimon.h")

    def test_missing_lance_rebuilds(self):
        self.check_install("Linux", "lib64/liblance_c.a")

    def test_clean_option_is_preserved(self):
        self.check_install("Linux", "lib64/libpaimon_c.a", clean=1)

    def test_complete_install_is_reused(self):
        self.check_install("Linux", None)

    def test_missing_avro_artifacts_rebuilds(self):
        for system in ("Linux", "Darwin"):
            for artifact in ("lib/libavrocpp_s.a", "include/avro/Generic.hh"):
                with self.subTest(system=system, artifact=artifact):
                    self.check_install(system, artifact)

    def test_empty_avro_artifacts_rebuilds(self):
        for artifact in ("lib/libavrocpp_s.a", "include/avro/Generic.hh"):
            with self.subTest(artifact=artifact):
                self.check_install("Linux", None, empty=artifact, expect_rebuild=True)

    def test_installed_only_missing_avro_preserves_dependencies(self):
        self.check_install("Linux", "lib/libavrocpp_s.a", installed_only=True)

    def test_fe_only_reuses_install_without_native_avro(self):
        for installed_only in (False, True):
            for artifact in ("lib/libavrocpp_s.a", "include/avro/Generic.hh"):
                with self.subTest(installed_only=installed_only, artifact=artifact):
                    self.check_install("Linux", artifact, installed_only=installed_only,
                                       build_be=0, expect_reuse=True)

    def test_fe_only_reuses_install_with_empty_native_avro(self):
        self.check_install("Linux", None, empty="lib/libavrocpp_s.a", expect_reuse=True,
                           build_be=0, installed_only=True)

    def test_compile_bench_requires_native_avro(self):
        self.check_install("Linux", "lib/libavrocpp_s.a", build_be=0, compile_bench=1)

    def test_installed_only_image_preserves_dependencies(self):
        self.check_install("Linux", "lib64/libpaimon_c.a", installed_only=True)

    def test_installed_only_complete_image_is_reused(self):
        self.check_install("Linux", None, installed_only=True)

    def test_installed_only_interrupted_pair_preserves_dependencies(self):
        self.write("installed/lib64/.paimon-installing")
        self.check_install("Linux", None, expect_rebuild=True, installed_only=True)

    def test_incomplete_pair_rebuilds(self):
        self.write("installed/lib64/.paimon-installing")
        self.check_install("Linux", None, expect_rebuild=True)

    def test_empty_header_rebuilds(self):
        self.check_install("Linux", None, empty="include/paimon_rust/paimon.h", expect_rebuild=True)

    def test_empty_archive_rebuilds(self):
        self.check_install("Linux", None, empty="lib64/libpaimon_c.a", expect_rebuild=True)

    def archive_installer(self):
        script = (ROOT / "thirdparty/build-thirdparty.sh").read_text()
        return "\n".join(re.search(r"^" + name + r"\(\) \{\n.*?^\}", script, re.M | re.S)[0]
                         for name in ("install_rust_archive", "install_paimon_rust"))

    def test_header_archive_pair_publication(self):
        archive = self.write("build/libpaimon_c.a", "new archive")
        header = self.write("build/paimon.h", "new header")
        target_archive = self.work / "installed/lib64/libpaimon_c.a"
        target_header = self.work / "installed/include/paimon_rust/paimon.h"
        marker = target_archive.parent / ".paimon-installing"
        self.env.update(TP_INSTALL_DIR=str(self.work / "installed"), STRIP_TP_LIB="OFF",
                        KERNEL="Linux", ARCHIVE=str(archive), HEADER=str(header))
        failures = {
            "header-copy": 'cp() { if [[ "$1" = -p && "$2" = "$HEADER" ]]; then '
                           'printf partial > "${@: -1}"; return 1; fi; command cp "$@"; }',
            "archive-publish": 'mv() { if [[ "${@: -1}" = */libpaimon_c.a ]]; then return 1; fi; '
                               'command mv "$@"; }',
            "header-publish": 'mv() { if [[ "${@: -1}" = */paimon.h ]]; then return 1; fi; '
                              'command mv "$@"; }',
            "success": "",
        }
        for replacement in (False, True):
            for stage, injection in failures.items():
                with self.subTest(replacement=replacement, stage=stage):
                    for path in (target_archive, target_header, marker):
                        if path.exists():
                            path.unlink()
                        path.parent.mkdir(parents=True, exist_ok=True)
                    if replacement:
                        target_archive.write_text("old archive")
                        target_header.write_text("old header")
                    result = self.run_bash(self.archive_installer() + "\n" + injection
                                           + '\ninstall_paimon_rust "$ARCHIVE" "$HEADER"')
                    if stage == "success":
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(target_header.read_text(), "new header")
                        self.assertEqual(target_archive.read_text(), "new archive")
                        self.assertFalse(marker.exists())
                    else:
                        self.assertNotEqual(result.returncode, 0)
                        if replacement:
                            self.assertEqual(target_header.read_text(), "old header")
                        else:
                            self.assertFalse(target_header.exists())
                        self.assertEqual(marker.exists(), stage != "header-copy")
                        # A retry must repair the pair and clear its incomplete marker.
                        retry = self.run_bash(self.archive_installer()
                                              + '\ninstall_paimon_rust "$ARCHIVE" "$HEADER"')
                        self.assertEqual(retry.returncode, 0, retry.stderr)
                        self.assertEqual(target_header.read_text(), "new header")
                        self.assertEqual(target_archive.read_text(), "new archive")
                        self.assertFalse(marker.exists())
                    self.assertEqual(list(target_header.parent.glob("*.tmp.*")), [])

    def check_archive_publication(self, name):
        source = self.write("build/" + name, "new archive")
        source.chmod(0o644)
        destination = self.work / "installed/lib64" / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        self.env.update(TP_INSTALL_DIR=str(self.work / "installed"),
                        STRIP_TP_LIB="ON", KERNEL="Linux", ARCHIVE=str(source))
        failures = {
            "copy": 'cp() { printf partial > "${@: -1}"; return 1; }',
            "strip": 'strip() { printf damaged > "${@: -1}"; return 1; }',
            "publish": 'mv() { return 1; }',
            "success": '',
        }
        for replacement in (False, True):
            for stage, injection in failures.items():
                with self.subTest(archive=name, replacement=replacement, stage=stage):
                    if destination.exists():
                        destination.unlink()
                    if replacement:
                        destination.write_text("old archive")
                    # Execute the production publisher with failures after partial copy/strip;
                    # neither a first install nor a replacement may expose those bytes.
                    result = self.run_bash(self.archive_installer() +
                                           '\nstrip() { :; }\n' + injection +
                                           '\ninstall_rust_archive "$ARCHIVE"')
                    if stage == "success":
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(destination.read_text(), "new archive")
                        self.assertEqual(destination.stat().st_mode & 0o777, 0o644)
                    else:
                        self.assertNotEqual(result.returncode, 0)
                        if replacement:
                            self.assertEqual(destination.read_text(), "old archive")
                        else:
                            self.assertFalse(destination.exists())
                    self.assertEqual(list(destination.parent.glob(name + ".tmp.*")), [])

    def test_atomic_lance_archive_publication(self):
        self.check_archive_publication("liblance_c.a")

    def test_atomic_paimon_archive_publication(self):
        self.check_archive_publication("libpaimon_c.a")

    def check_header(self, offline, inherited_offline="", cargo_override=True):
        script = (ROOT / "thirdparty/build-thirdparty.sh").read_text()
        function = re.search(r"^build_paimon_rust\(\) \{\n.*?^\}", script, re.M | re.S)[0]
        cargo = self.executable("custom/cargo", r'''case "$1" in
    --version) echo 'cargo 1.95.0' ;;
    build)
        test "$OPENSSL_DIR" = "$TP_INSTALL_DIR"
        [[ "$*" == *"--config $CARGO_TARGET_DIR/doris-zstd.toml"* ]]
        grep -q 'static:-bundle=zstd' "$CARGO_TARGET_DIR/doris-zstd.toml"
        mkdir -p "$CARGO_TARGET_DIR/release"
        printf 'archive' > "$CARGO_TARGET_DIR/release/libpaimon_c.a"
        ;;
    metadata) printf '%s' "${CARGO_NET_OFFLINE:-unset}" > "$METADATA_LOG" ;;
    *) exit 90 ;;
esac
''')
        # PATH's Cargo deliberately fails: metadata must use the selected executable.
        self.executable("bin/cargo", "exit 91\n")
        cbindgen = self.executable("bin/cbindgen", r'''"${CARGO:-cargo}" metadata
while [[ "$1" != --output ]]; do shift; done
printf '/* Generated test header */\n' > "$2"
''')
        self.write("src/paimon/Cargo.toml")
        self.env.update(PATH=str(self.work / "bin") + os.pathsep + os.environ["PATH"],
                        TP_SOURCE_DIR=str(self.work / "src"), PAIMON_RUST_SOURCE="paimon",
                        TP_INSTALL_DIR=str(self.work / "installed"), BUILD_DIR="build",
                        PARALLEL="1", KERNEL="Linux", STRIP_TP_LIB="OFF",
                        RUSTUP_TOOLCHAIN="1.95.0", PAIMON_RUST_CARGO_OFFLINE=offline,
                        PAIMON_RUST_CBINDGEN=str(cbindgen),
                        METADATA_LOG=str(self.work / "metadata.log"))
        if cargo_override:
            self.env["PAIMON_RUST_CARGO"] = str(cargo)
        else:
            self.env.pop("PAIMON_RUST_CARGO", None)
            self.env["CARGO"] = str(cargo)
        if inherited_offline:
            self.env["CARGO_NET_OFFLINE"] = inherited_offline
        self.write("installed/lib64/libzstd.a", "current")
        setup = '. "' + str(ROOT / "thirdparty/zstd-provenance.sh") + '"\n'
        setup += '. "' + str(ROOT / "thirdparty/rust-zstd.sh") + '"\n'
        setup += 'record_zstd_provenance "$TP_INSTALL_DIR" libzstd.a\n'
        result = self.run_bash(setup + "check_if_source_exist() { :; }\n" + self.archive_installer()
                               + "\n" + function + "\nbuild_paimon_rust")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        expected = "true" if offline.upper() == "ON" else inherited_offline or "unset"
        self.assertEqual((self.work / "metadata.log").read_text(), expected)
        self.assertTrue((self.work / "installed/include/paimon_rust/paimon.h").exists())
        self.assertTrue((self.work / "installed/lib64/libpaimon_c.a").exists())

    def test_header_uses_selected_cargo(self):
        self.check_header("OFF")

    def test_header_metadata_is_offline(self):
        self.check_header("on", cargo_override=False)

    def test_offline_override_wins(self):
        self.check_header("ON", inherited_offline="false", cargo_override=False)

    def test_inherited_offline_is_preserved(self):
        self.check_header("OFF", inherited_offline="true", cargo_override=False)


if __name__ == "__main__":
    unittest.main(verbosity=2)
