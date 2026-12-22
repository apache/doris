// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.connector.adbc;

import org.junit.jupiter.api.Assumptions;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Locates the ADBC native libraries thirdparty builds, so the connector can be exercised against a real
 * driver instead of a stand-in.
 *
 * <p>The SQLite driver is not the source this connector targets, but it travels the identical path:
 * Java -> JNI bridge -> C driver manager -> a driver {@code .so}. That path is the whole reason FE uses the
 * JNI driver at all, so a test that stubs it out would leave the one risky part unexercised. What SQLite
 * cannot cover (it answers {@code NOT_IMPLEMENTED} to {@code executePartitioned} and {@code executeSchema})
 * is exactly the set of driver capability gaps the connector must degrade around, so it doubles as the
 * negative sample for those.
 *
 * <p>When the libraries are absent the tests SKIP, and say so loudly: a skipped run has verified nothing
 * about the native path and must not be read as a pass.
 *
 * <p><b>These libraries are not the whole native surface.</b> A test that reads a driver's result into
 * Arrow also loads arrow-c-data's own JNI shim, and that one is not built here: it travels inside the
 * arrow-c-data jar as an upstream build that needs CXXABI_1.3.9, which hosts Doris still supports do not
 * have (CentOS 7's libstdc++ stops at CXXABI_1.3.7). Nothing in this repository redirects it, so a test
 * that materializes Arrow data does not exercise the connector on such a host -- it fails FE UT, which is
 * how this rule was learned. Tests that iterate an {@code ArrowReader}, or touch {@code org.apache.arrow.c},
 * therefore belong in the regression suites under {@code regression-test/suites/external_table_p0/adbc},
 * not in this module's test sources.
 */
final class AdbcNativeTestSupport {

    static final String JNI_LIBRARY_PATH_PROPERTY = "arrow.adbc.driver.jni.library.path";

    private static final String JNI_LIBRARY = System.mapLibraryName("adbc_driver_jni");
    private static final String SQLITE_DRIVER = System.mapLibraryName("adbc_driver_sqlite");

    private AdbcNativeTestSupport() {
    }

    /**
     * Returns the directory holding the native libraries, or skips the calling test.
     *
     * <p>Note the JNI property names a DIRECTORY, not a file: the resolver inside adbc-driver-jni appends
     * {@code System.mapLibraryName("adbc_driver_jni")} to it. Pointing it at the {@code .so} itself yields a
     * path like {@code .../libadbc_driver_jni.so/libadbc_driver_jni.so} and a load failure.
     */
    static Path requireNativeLibraryDir() {
        Path dir = findNativeLibraryDir();
        Assumptions.assumeTrue(dir != null,
                "SKIPPED: " + JNI_LIBRARY + " / " + SQLITE_DRIVER + " were not found. Build them with"
                        + " 'cd thirdparty && ./build-thirdparty.sh arrow_adbc', or set DORIS_THIRDPARTY."
                        + " THE ADBC NATIVE PATH IS NOT BEING EXERCISED BY THIS RUN.");
        System.setProperty(JNI_LIBRARY_PATH_PROPERTY, dir.toString());
        return dir;
    }

    static Path sqliteDriver() {
        return requireNativeLibraryDir().resolve(SQLITE_DRIVER);
    }

    private static Path findNativeLibraryDir() {
        String fromEnv = System.getenv("DORIS_THIRDPARTY");
        if (fromEnv != null && !fromEnv.isEmpty()) {
            Path candidate = Paths.get(fromEnv, "installed", "lib64");
            if (hasBothLibraries(candidate)) {
                return candidate;
            }
        }
        // Walk up from the module directory to the repository root, checking in-graph
        // unified/UT build trees as well as legacy thirdparty/installed.
        Path here = Paths.get("").toAbsolutePath();
        String[] relCandidates = {
                "build_Release/thirdparty/installed/lib64",
                "build_ASAN/thirdparty/installed/lib64",
                "be/ut_build_ASAN/thirdparty/installed/lib64",
                "thirdparty/installed/lib64"
        };
        while (here != null) {
            for (String rel : relCandidates) {
                Path candidate = here.resolve(rel);
                if (hasBothLibraries(candidate)) {
                    return candidate;
                }
            }
            here = here.getParent();
        }
        return null;
    }

    private static boolean hasBothLibraries(Path dir) {
        return Files.isReadable(dir.resolve(JNI_LIBRARY)) && Files.isReadable(dir.resolve(SQLITE_DRIVER));
    }
}
