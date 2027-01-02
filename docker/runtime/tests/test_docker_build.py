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

"""Exercise release verification and build handoff without network or Docker."""

import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest
import zipfile

RUNTIME = Path(__file__).resolve().parents[1]
ROOT = RUNTIME.parents[1]

FAKE_DOCKER = """#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

args = sys.argv[1:]
entry = {"args": args}
if args[0] == "build" and "DORIS_VERSION=" in " ".join(args):
    context = Path(args[-1])
    entry["files"] = sorted(str(p.relative_to(context)) for p in context.rglob("*") if p.is_file())
with open(os.environ["DOCKER_CALLS"], "a") as log:
    log.write(json.dumps(entry) + "\\n")
if args[:2] == ["image", "inspect"]:
    print('[{"Id": "sha256:fixture"}]')
"""

FAKE_CURL = """#!/usr/bin/env python3
import os
from pathlib import Path
import sys

args = sys.argv[1:]
Path(os.environ["CHECKSUM_URL"]).write_text(args[args.index("-o") - 1])
Path(args[args.index("-o") + 1]).write_text(os.environ["CHECKSUM_DOCUMENT"])
"""


class BuildFixture:
    def setUp(self):
        (ROOT / "output").mkdir(exist_ok=True)
        self.tmp = tempfile.TemporaryDirectory(dir=ROOT / "output", prefix="runtime-build-test-")
        self.work = Path(self.tmp.name)
        self.bin = self.work / "bin"
        self.bin.mkdir()
        for name, content in [
            ("docker", FAKE_DOCKER),
            ("curl", FAKE_CURL),
            ("wget", "#!/usr/bin/env python3\nraise SystemExit('Unexpected unverified downloader')\n"),
        ]:
            path = self.bin / name
            path.write_text(content)
            path.chmod(0o755)
        self.calls = self.work / "docker-calls.jsonl"

    def tearDown(self):
        self.tmp.cleanup()

    def read_calls(self):
        return [json.loads(line) for line in self.calls.read_text().splitlines()]


class RuntimeBuildTest(BuildFixture, unittest.TestCase):
    def archive(self, version="4.1.5", arch="arm64", include_ms=True, java_major=17):
        path = self.work / "release.tar.gz"
        with tarfile.open(path, "w:gz") as archive:
            for role in (["fe", "be", "ms"] if include_ms else ["fe", "be"]):
                data = role.encode()
                info = tarfile.TarInfo(f"apache-doris-{version}-bin-{arch}/{role}/payload")
                info.size = len(data)
                archive.addfile(info, io.BytesIO(data))
            java_class = bytes.fromhex("cafebabe0000") + (java_major + 44).to_bytes(2, "big")
            jar = io.BytesIO()
            with zipfile.ZipFile(jar, "w") as output:
                output.writestr("org/apache/doris/DorisFE.class", java_class)
            info = tarfile.TarInfo(f"apache-doris-{version}-bin-{arch}/fe/lib/doris-fe.jar")
            info.size = jar.tell()
            jar.seek(0)
            archive.addfile(info, jar)
        return path, hashlib.sha512(path.read_bytes()).hexdigest()

    def build(self, archive, digest, version="4.1.5", script="docker-build.sh", **overrides):
        env = dict(os.environ)
        env.pop("DORIS_IMAGE_TAG_SUFFIX", None)
        env.pop("DORIS_DOWNLOAD_BASE_URL", None)
        env.update(
            PATH=f"{self.bin}:{env['PATH']}",
            DOCKER_CALLS=str(self.calls),
            CHECKSUM_URL=str(self.work / "checksum-url"),
            DORIS_ARCHIVE=str(archive),
            DORIS_ARCHIVE_SHA512=digest,
            DORIS_ARCH="arm64",
            DORIS_BASE_IMAGE="runtime-test:base",
            DORIS_IMAGE_PREFIX="runtime-test",
            DORIS_IMAGE_WORK_DIR=str(self.work / "build"),
        )
        env.update(overrides)
        return subprocess.run(
            ["bash", str(RUNTIME / script), "-v", version],
            cwd=self.work, env=env, text=True, capture_output=True, check=False, timeout=30,
        )

    def test_verified_archive_builds_every_role_from_the_new_base(self):
        archive, digest = self.archive()
        result = self.build(archive, digest.upper())
        self.assertEqual(result.returncode, 0, result.stderr)
        builds = [call for call in self.read_calls() if call["args"][0] == "build"]
        self.assertEqual(len(builds), 4)
        self.assertIn("--pull", builds[0]["args"])
        self.assertIn("JAVA_VERSION=17", builds[0]["args"])
        for role, call in zip(["fe", "be", "ms"], builds[1:]):
            self.assertIn("BASE_IMAGE=runtime-test:base", call["args"])
            self.assertNotIn("--pull", call["args"])
            self.assertIn("--no-cache", call["args"])
            self.assertIn(f"resource/arm64/apache-doris-4.1.5-bin-arm64/{role}/payload", call["files"])
            record = self.work / "build" / f"runtime-test.{role}-4.1.5-arm64.image.json"
            self.assertEqual(json.loads(record.read_text())[0]["Id"], "sha256:fixture")
        self.assertFalse(list((self.work / "build").glob("staging.*")))

    def test_ubi9_build_selects_its_base_and_keeps_tags_and_metadata_separate(self):
        archive, digest = self.archive()
        checkout = self.work / "checkout"
        runtime = checkout / "docker/runtime"
        runtime.mkdir(parents=True)
        (checkout / "build-support").mkdir()
        (checkout / "build-support/jdk-utils.sh").write_text((ROOT / "build-support/jdk-utils.sh").read_text())
        for script in ["docker-build.sh", "docker-build-ubi9.sh", "build-runtime.sh"]:
            (runtime / script).write_text((RUNTIME / script).read_text())
        for role in ["fe", "be", "ms"]:
            (runtime / role / "resource").mkdir(parents=True)
            (runtime / role / "Dockerfile").write_text((RUNTIME / role / "Dockerfile").read_text())
            for script in (RUNTIME / role / "resource").glob("*.sh"):
                (runtime / role / "resource" / script.name).write_text(script.read_text())
        for script, variant, suffix, distro in [
            ("docker-build.sh", "ubuntu26.04", "", "ubuntu"),
            ("docker-build-ubi9.sh", "ubi9", "-ubi9", "ubi9"),
        ]:
            with self.subTest(script=script):
                self.calls.unlink(missing_ok=True)
                result = self.build(archive, digest, script=str(runtime / script),
                                    DORIS_BASE_IMAGE="", DORIS_IMAGE_WORK_DIR="",
                                    DORIS_UID="20001", DORIS_GID="20002")
                self.assertEqual(result.returncode, 0, result.stderr)
                builds = [call["args"] for call in self.read_calls() if call["args"][0] == "build"]
                base = f"apache/doris:base-8.0-{variant}-jdk17"
                self.assertIn(base, builds[0])
                self.assertIn(f"RUNTIME_DISTRO={distro}", builds[0])
                for role, args in zip(["fe", "be", "ms"], builds[1:]):
                    self.assertIn("DORIS_UID=20001", args)
                    self.assertIn("DORIS_GID=20002", args)
                    self.assertIn(f"BASE_IMAGE={base}", args)
                    self.assertIn(f"runtime-test.{role}:4.1.5{suffix}", args)
                    record = checkout / "output/runtime-images" / variant / f"runtime-test.{role}-4.1.5{suffix}-arm64.image.json"
                    self.assertEqual(json.loads(record.read_text())[0]["Id"], "sha256:fixture")
                    record.unlink()

    def test_java21_release_selects_java21_for_every_image(self):
        archive, digest = self.archive(java_major=21)
        result = self.build(archive, digest, DORIS_BASE_IMAGE="")
        self.assertEqual(result.returncode, 0, result.stderr)
        builds = [call["args"] for call in self.read_calls() if call["args"][0] == "build"]
        self.assertEqual(len(builds), 4)
        for args in builds:
            self.assertIn("JAVA_VERSION=21", args)
        self.assertIn("apache/doris:base-8.0-ubuntu26.04-jdk21", builds[0])

    def test_manual_image_builds_default_to_java21(self):
        for relative in ["fe/Dockerfile", "be/Dockerfile", "ms/Dockerfile",
                         "base-image/Dockerfile_base", "base-image/Dockerfile_base_slim"]:
            with self.subTest(dockerfile=relative):
                text = (RUNTIME / relative).read_text()
                self.assertIn("ARG JAVA_VERSION=21", text)
                if relative.endswith("Dockerfile_base"):
                    self.assertIn("FROM jdk-${RUNTIME_DISTRO}-${JAVA_VERSION}", text)
                else:
                    self.assertIn("apache/doris:base-8.0-ubuntu26.04-jdk${JAVA_VERSION}", text)

    def test_ubi9_keeps_java8_and_custom_tags_and_forwards_pinned_inputs(self):
        archive, digest = self.archive("2.1.9", "x64-noavx2", include_ms=False)
        inputs = {key: f"registry.example/{key.lower()}@sha256:" + "a" * 64
                  for key in ["UBI9_IMAGE", "JDK17_UBI9_IMAGE", "JDK8_UBI9_IMAGE", "GO_IMAGE"]}
        result = self.build(archive, digest, version="2.1.9", script="docker-build-ubi9.sh",
                            DORIS_ARCH="amd64", DORIS_NO_AVX2="1", DORIS_IMAGE_TAG_SUFFIX="-custom",
                            **inputs)
        self.assertEqual(result.returncode, 0, result.stderr)
        builds = [call["args"] for call in self.read_calls() if call["args"][0] == "build"]
        self.assertEqual(len(builds), 3)
        self.assertIn("JAVA_VERSION=8", builds[0])
        for key, value in inputs.items():
            self.assertIn(f"{key}={value}", builds[0])
        self.assertIn("runtime-test.be:2.1.9-custom", builds[2])

    def test_tag_suffixes_keep_separate_metadata(self):
        archive, digest = self.archive()
        for suffix in ["", "-uid20001"]:
            result = self.build(archive, digest, DORIS_IMAGE_TAG_SUFFIX=suffix)
            self.assertEqual(result.returncode, 0, result.stderr)
        for suffix in ["", "-uid20001"]:
            for role in ["fe", "be", "ms"]:
                record = self.work / "build" / f"runtime-test.{role}-4.1.5{suffix}-arm64.image.json"
                self.assertTrue(record.is_file(), record)

    def test_stalled_download_resumes_and_is_verified(self):
        archive, digest = self.archive()
        resuming_curl = self.bin / "curl"
        resuming_curl.write_text(
            "#!/usr/bin/env python3\n"
            "import json, os, sys\n"
            "from pathlib import Path\n"
            "args = sys.argv[1:]\n"
            "with open(os.environ['CURL_CALLS'], 'a') as log:\n"
            "    log.write(json.dumps(args) + '\\n')\n"
            "data = Path(os.environ['ARCHIVE_SOURCE']).read_bytes()\n"
            "out = Path(args[args.index('-o') + 1])\n"
            "if not out.exists():\n"
            "    out.write_bytes(data[:len(data) // 2])\n"
            "    raise SystemExit(28)\n"
            "assert args[args.index('--continue-at') + 1] == '-'\n"
            "out.write_bytes(out.read_bytes() + data[out.stat().st_size:])\n")
        resuming_curl.chmod(0o755)
        calls = self.work / "curl-calls.jsonl"
        result = self.build(archive, digest, DORIS_ARCHIVE="", ARCHIVE_SOURCE=str(archive), CURL_CALLS=str(calls),
                            DORIS_DOWNLOAD_BASE_URL="https://downloads.example")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("continuing (attempt 2 of 5)", result.stderr)
        downloads = [json.loads(line) for line in calls.read_text().splitlines()]
        self.assertEqual(len(downloads), 2)
        for args in downloads:
            self.assertEqual(args[args.index("--speed-limit") + 1], "1024")
            self.assertEqual(args[args.index("--speed-time") + 1], "60")
            self.assertEqual(args[args.index("--continue-at") + 1], "-")
        self.assertTrue((self.work / "build" / "apache-doris-4.1.5-bin-arm64.tar.gz").is_file())

    def test_checksum_mismatch_stops_before_extracting_or_building(self):
        archive, _ = self.archive()
        for script in ["docker-build.sh", "docker-build-ubi9.sh"]:
            with self.subTest(script=script):
                result = self.build(archive, "0" * 128, script=script)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("SHA512 verification failed", result.stderr)
                self.assertFalse(self.calls.exists())
                self.assertFalse(list((self.work / "build").glob("staging.*")))

    def test_legacy_release_uses_java8_and_does_not_require_ms(self):
        archive, digest = self.archive("2.1.9", "x64-noavx2", include_ms=False)
        result = self.build(archive, digest, version="2.1.9", DORIS_ARCH="amd64", DORIS_NO_AVX2="1")
        self.assertEqual(result.returncode, 0, result.stderr)
        builds = [call for call in self.read_calls() if call["args"][0] == "build"]
        self.assertEqual(len(builds), 3)
        self.assertIn("JAVA_VERSION=8", builds[0]["args"])
        self.assertIn("linux/amd64", builds[0]["args"])
        self.assertIn("resource/amd64/apache-doris-2.1.9-bin-x64-noavx2/be/payload", builds[2]["files"])

    def test_checksum_documents_accept_gnu_and_bsd_formats(self):
        archive, digest = self.archive()
        for document in [f"{digest}  archive.tar.gz\n", f"SHA512 (archive.tar.gz) = {digest}\n"]:
            with self.subTest(document=document[:20]):
                result = self.build(archive, "", CHECKSUM_DOCUMENT=document)
                self.assertEqual(result.returncode, 0, result.stderr)

    def test_default_checksum_uses_the_apache_download_mirror(self):
        archive, digest = self.archive()
        result = self.build(archive, "", CHECKSUM_DOCUMENT=f"{digest}  archive.tar.gz\n")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            (self.work / "checksum-url").read_text(),
            "https://apache-doris-downloads.oss-accelerate.aliyuncs.com/"
            "apache-doris-4.1.5-bin-arm64.tar.gz.sha512",
        )

    def test_ambiguous_or_malformed_checksum_document_is_rejected(self):
        archive, digest = self.archive()
        for document in ["not a checksum", f"{digest}\n{digest}\n"]:
            with self.subTest(document=document[:20]):
                result = self.build(archive, "", CHECKSUM_DOCUMENT=document)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(self.calls.exists())

    def test_invalid_runtime_identity_is_rejected_before_artifact_work(self):
        archive, digest = self.archive()
        for key in ("DORIS_UID", "DORIS_GID"):
            for value in ("0", "-1", "1x", "010001", "4294967295", ""):
                with self.subTest(key=key, value=value):
                    self.calls.unlink(missing_ok=True)
                    result = self.build(archive, digest, **{key: value})
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(f"Invalid {key}", result.stderr)
                    self.assertFalse(self.calls.exists())

    def test_invalid_version_is_rejected_before_building(self):
        archive, digest = self.archive()
        result = self.build(archive, digest, version="../4.1.5")
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.calls.exists())


class AllInOneBuildTest(BuildFixture, unittest.TestCase):
    def build(self, source, **overrides):
        env = dict(os.environ)
        env.update(PATH=f"{self.bin}:{env['PATH']}", DOCKER_CALLS=str(self.calls))
        env.update(overrides)
        command = ["bash", str(RUNTIME / "all-in-one/4.1/build.sh"),
                   "-v", "4.1.5", "--platform", "linux/arm64", "--source", source]
        if source != "image":
            payload = self.work / "payload"
            for role in ["fe", "be", "ms"]:
                (payload / role).mkdir(parents=True, exist_ok=True)
            if source == "local":
                command += ["--local-output", str(payload.relative_to(ROOT))]
            else:
                command += ["--tarball-dir", str(payload)]
        return subprocess.run(command, cwd=self.work, env=env, text=True,
                              capture_output=True, check=False, timeout=30)

    def test_image_mode_forwards_pinned_inputs_for_both_flavors(self):
        inputs = {key: f"registry.example/{key.lower()}@sha256:" + "a" * 64
                  for key in ["BASE_IMAGE", "FE_IMAGE", "BE_IMAGE", "MS_IMAGE"]}
        result = self.build("image", **inputs)
        self.assertEqual(result.returncode, 0, result.stderr)
        builds = [call["args"] for call in self.read_calls()
                  if call["args"][:2] == ["buildx", "build"]]
        self.assertEqual(len(builds), 2)
        for args in builds:
            self.assertIn("--pull", args)
            self.assertIn("ARTIFACT_SOURCE=image", args)
            for key, value in inputs.items():
                self.assertIn(f"{key}={value}", args)
        self.assertIn("FLAVOR=base", builds[0])
        self.assertIn("FLAVOR=full", builds[1])

    def test_directory_modes_keep_named_contexts(self):
        for source in ["local", "tarball"]:
            with self.subTest(source=source):
                self.calls.unlink(missing_ok=True)
                result = self.build(source)
                self.assertEqual(result.returncode, 0, result.stderr)
                builds = [call["args"] for call in self.read_calls()
                          if call["args"][:2] == ["buildx", "build"]]
                self.assertEqual(len(builds), 2)
                for args in builds:
                    self.assertIn("ARTIFACT_SOURCE=dir", args)
                    for role in ["fe", "be", "ms"]:
                        self.assertIn(f"doris-{role}={self.work}/payload/{role}", args)


if __name__ == "__main__":
    unittest.main()
