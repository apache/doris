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


import java.io.File;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Map;
import java.util.regex.Pattern;

/** Embed the server's private classpath in the regression artifact. */
class PackageFlussFixture {
    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            throw new IllegalArgumentException("Expected the framework JAR, Maven classpath and fixture classes");
        }
        String classpath = Files.readString(Path.of(args[1])).strip();
        // ZipFS copies existing compressed entries verbatim. Updating the shaded JAR with
        // the jar tool would decompress and recompress the entire regression framework.
        try (var jar = FileSystems.newFileSystem(Path.of(args[0]), Map.of("noCompression", "true"))) {
            Path dir = Files.createDirectory(jar.getPath("/fluss-fixture"));
            var files = new ArrayList<String>();
            // Fluss shades classes also supplied by its dependencies. Preserve Maven's order.
            for (String entry : classpath.split(Pattern.quote(File.pathSeparator))) {
                Path source = Path.of(entry);
                String name = source.getFileName().toString();
                Files.copy(source, dir.resolve(name));
                // The server embeds an older SLF4J API. Use the API matching the Log4j binding.
                if (name.startsWith("slf4j-api-")) {
                    files.add(0, name);
                } else {
                    files.add(name);
                }
            }
            Files.copy(Path.of("FlussWriter.groovy"), dir.resolve("FlussWriter.groovy"));
            try (var classes = Files.newDirectoryStream(Path.of(args[2]), "*.class")) {
                for (Path source : classes) {
                    String name = source.getFileName().toString();
                    Files.copy(source, dir.resolve(name));
                    files.add(name);
                }
            }
            Files.write(dir.resolve("files.txt"), files);
        }
    }
}
