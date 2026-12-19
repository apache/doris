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

package org.apache.doris.common;

import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Runs in the JVM that {@link DNSCacheJvmLookupTest} starts with FE's launch flags and
 * -Djdk.net.hosts.file, so that rewriting the hosts file changes what the JVM resolves.
 * Prints one "PROBE ..." line per step: what DNSCache returns, then, for the BE's host name, what a connection
 * that dials it by name (an agent Thrift client) gets from the JVM.
 */
public class DNSCacheJvmLookupProbe {
    static final String HOST = "be-0.jvm-lookup.test";

    public static void main(String[] args) throws Exception {
        Path hosts = Paths.get(args[0]);
        writeHosts(hosts, "10.0.0.1 " + HOST + "\n");
        DNSCache dnsCache = new DNSCache();
        System.out.println("PROBE first " + dnsCache.get(HOST) + " " + resolveByName());

        // BEs added by IP. The hosts file maps names only: no line lists these as a name.
        System.out.println("PROBE literals " + dnsCache.get("10.0.0.1") + " " + dnsCache.get("::1"));

        // The Pod is recreated with a new IP. The JVM's cached answer stays valid for 30 seconds.
        writeHosts(hosts, "10.0.0.2 " + HOST + "\n");
        System.out.println("PROBE moved " + resolveByName());
        System.out.println("PROBE refreshed " + dnsCache.refreshNow(HOST) + " " + resolveByName());

        // DNS fails for a moment while the BE stays reachable. Wait out the on-demand rate limit first.
        writeHosts(hosts, "");
        Thread.sleep(DNSCache.MIN_ON_DEMAND_REFRESH_INTERVAL_MS + 100);
        System.out.println("PROBE failed " + dnsCache.refreshNow(HOST) + " " + resolveByName());
        System.exit(0);
    }

    private static void writeHosts(Path hosts, String content) throws IOException {
        Files.write(hosts, content.getBytes(StandardCharsets.UTF_8));
    }

    private static String resolveByName() {
        try {
            return InetAddress.getByName(HOST).getHostAddress();
        } catch (UnknownHostException e) {
            return "UnknownHost";
        }
    }
}
