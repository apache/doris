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

package org.apache.doris.filesystem.spi;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Hadoop URI handling shared by filesystem plugins and the FE writer. */
public final class HadoopUri {
    private static final Pattern SCHEME = Pattern.compile("^([a-zA-Z][a-zA-Z0-9+.-]*):/");

    private HadoopUri() {
    }

    /**
     * Extract the root without parsing the filename. A writer prefix can contain literal spaces,
     * percent signs and fragments. A missing authority selects the default ViewFS mount table.
     */
    public static String fileSystemRoot(String path) {
        Matcher scheme = SCHEME.matcher(path);
        if (!scheme.find()) {
            return null;
        }
        int delimiter = scheme.end(1);
        int authorityStart = delimiter + 3;
        if (!path.startsWith("://", delimiter) || path.length() == authorityStart
                || path.charAt(authorityStart) == '/') {
            return path.substring(0, delimiter) + ":///";
        }
        int slash = path.indexOf('/', authorityStart);
        return slash < 0 ? path : path.substring(0, slash);
    }
}
