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
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[2]
NM = shutil.which("llvm-nm") or shutil.which("nm")
OBJCOPY = shutil.which("llvm-objcopy") or shutil.which("objcopy")
CC = os.environ.get("CC", "cc")
AR = os.environ.get("AR", "ar")


def run(*args, **kwargs):
    try:
        return subprocess.check_output(list(args), stderr=subprocess.STDOUT,
                                       universal_newlines=True, **kwargs)
    except subprocess.CalledProcessError as error:
        raise AssertionError(error.output) from error


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class IsolateZstdTest(unittest.TestCase):
    def test_link_versions_and_incremental_publication(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            # CMake must track the helper and launcher as well as SDK archives.
            for name in ("build-support/isolate-zstd.py", "build-support/python3.sh"):
                destination = source / name
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(str(ROOT / name), str(destination))
            (source / "be").mkdir()
            codec = source / "codec.c"
            codec.write_text("""
static unsigned context = VERSION;
unsigned ZSTD_versionNumber(void) { return VERSION; }
unsigned HUF_probe(void) { return VERSION; }
unsigned ZSTDMT_probe(void) { return VERSION; }
const char *ERR_getErrorString(void) { return "codec"; }
unsigned *ZSTD_createCCtx(void) { return &context; }
unsigned ZSTD_freeCCtx(unsigned *p) { return *p; }
#ifndef MAIN_CODEC
unsigned ZSTD_copyCCtx(unsigned *p) { return *p; }
#endif
""")
            (source / "openssl.c").write_text("int ERR_get_error_line_data(void) { return 77; }\n")
            run(CC, "-c", str(source / "openssl.c"), "-o", str(source / "openssl.o"))
            for name, version in (("main", 10600), ("lance_c", 10507), ("paimon_c", 10506)):
                obj = source / (name + ".o")
                extra = ["-DMAIN_CODEC"] if name == "main" else []
                run(CC, "-DVERSION=" + str(version), *extra, "-c", str(codec), "-o", str(obj))
                objects = [str(obj)]
                if name != "main":
                    caller = source / (name + ".c")
                    caller.write_text("""
extern unsigned ZSTD_versionNumber(void), HUF_probe(void), ZSTDMT_probe(void);
extern unsigned *ZSTD_createCCtx(void);
extern unsigned ZSTD_copyCCtx(unsigned *), ZSTD_freeCCtx(unsigned *);
extern const char *ERR_getErrorString(void);
extern int ERR_get_error_line_data(void);
int API(void) {
    unsigned *ctx = ZSTD_createCCtx();
    return ZSTD_versionNumber() == VERSION && HUF_probe() == VERSION
        && ZSTDMT_probe() == VERSION && ZSTD_copyCCtx(ctx) == VERSION && ZSTD_freeCCtx(ctx) == VERSION
        && ERR_getErrorString()[0] == 'c' && ERR_get_error_line_data() == 77;
}
""")
                    caller_obj = source / (name + "-caller.o")
                    run(CC, "-DVERSION=" + str(version), "-DAPI=" + name, "-c", str(caller),
                        "-o", str(caller_obj))
                    objects += [str(caller_obj), str(source / "openssl.o")]
                run(AR, "rcs", str(source / ("lib" + name + ".a")), *objects)
            main = source / "main.c"
            main.write_text("""
extern unsigned ZSTD_versionNumber(void);
extern int lance_c(void), paimon_c(void);
int main(void) { return !(ZSTD_versionNumber() == 10600 && lance_c() && paimon_c()); }
""")
            archives = [source / ("lib" + name + ".a") for name in ("main", "lance_c", "paimon_c")]
            before = [digest(path) for path in archives]
            baseline = subprocess.run([CC, str(main)] + [str(path) for path in archives]
                                      + ["-o", str(source / "baseline")],
                                      stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                      universal_newlines=True)
            self.assertNotEqual(0, baseline.returncode)
            self.assertRegex(baseline.stdout, "multiple definition|duplicate symbol")
            (source / "CMakeLists.txt").write_text("""
cmake_minimum_required(VERSION 3.19)
project(private_zstd C CXX)
set(BASE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/be")
set(CMAKE_NM "@NM@")
set(CMAKE_OBJCOPY "@OBJCOPY@")
include("@ROOT@/be/cmake/isolate_rust_zstd.cmake")
foreach(lib main lance_c paimon_c)
    add_library(${lib} STATIC IMPORTED)
    set_target_properties(${lib} PROPERTIES IMPORTED_LOCATION "${CMAKE_CURRENT_SOURCE_DIR}/lib${lib}.a")
endforeach()
isolate_rust_zstd(lance_c)
isolate_rust_zstd(paimon_c)
add_executable(probe main.c)
target_link_libraries(probe PRIVATE main lance_c paimon_c)
""".replace("@ROOT@", str(ROOT)).replace("@NM@", NM).replace("@OBJCOPY@", OBJCOPY))
            build = source / "build"
            run("cmake", "-S", str(source), "-B", str(build))
            run("cmake", "--build", str(build), "--parallel", "2")
            run(str(build / "probe"))
            self.assertEqual(before, [digest(path) for path in archives])
            private = build / "private-zstd/libpaimon_c.a"
            symbols = run(NM, "-g", "-P", str(private))
            self.assertIn("doris_paimon_c_ERR_getErrorString T", symbols)
            self.assertIn("ERR_get_error_line_data T", symbols)
            self.assertNotIn("doris_paimon_c_ERR_get_error_line_data", symbols)
            stamp = private.stat().st_mtime_ns
            run("cmake", "--build", str(build))
            self.assertEqual(stamp, private.stat().st_mtime_ns)
            for dependency in (archives[2], source / "build-support/isolate-zstd.py"):
                time.sleep(1.1)
                dependency.touch()
                run("cmake", "--build", str(build))
                self.assertGreater(private.stat().st_mtime_ns, stamp)
                stamp = private.stat().st_mtime_ns
                run(str(build / "probe"))
            # A failed conversion must preserve the last complete archive.
            saved = digest(private)
            failed = subprocess.run(["bash", str(ROOT / "build-support/python3.sh"),
                                     str(ROOT / "build-support/isolate-zstd.py"), "--nm", NM,
                                     "--objcopy", "false", "--prefix", "bad_", "--input", str(archives[2]),
                                     "--output", str(private)], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            self.assertNotEqual(0, failed.returncode)
            self.assertEqual(saved, digest(private))

    @unittest.skipUnless(shutil.which("clang") and shutil.which("llvm-objcopy")
                         and shutil.which("llvm-nm"), "Mach-O object probe needs LLVM tools")
    def test_macho_symbols(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            (source / "codec.c").write_text("int ZSTD_versionNumber(void) { return 10507; }\n")
            run("clang", "--target=x86_64-apple-darwin", "-c", str(source / "codec.c"),
                "-o", str(source / "codec.o"))
            run(AR, "rcs", str(source / "input.a"), str(source / "codec.o"))
            run("bash", str(ROOT / "build-support/python3.sh"), str(ROOT / "build-support/isolate-zstd.py"),
                "--nm", shutil.which("llvm-nm"), "--objcopy", shutil.which("llvm-objcopy"),
                "--prefix", "private_", "--input", str(source / "input.a"),
                "--output", str(source / "output.a"))
            self.assertIn("_private_ZSTD_versionNumber T", run("llvm-nm", "-g", "-P", str(source / "output.a")))


if __name__ == "__main__":
    unittest.main()
