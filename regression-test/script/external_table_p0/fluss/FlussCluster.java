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


import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.fs.FsPath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.server.testutils.FlussClusterExtension;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

import static org.awaitility.Awaitility.await;

/** Run in a child JVM. Closing the parent's input pipe also shuts down the cluster. */
class FlussCluster {
    public static void main(String[] args) throws Exception {
        String host = args[0];
        int port;
        // Keep the bootstrap endpoint stable across coordinator restarts.
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName(host))) {
            port = socket.getLocalPort();
        }
        Configuration config = new Configuration();
        // P0 workers may run in separate containers. Keep their reads on RPC, off local snapshot files.
        config.set(ConfigOptions.KV_SNAPSHOT_INTERVAL, Duration.ofHours(1));
        config.set(ConfigOptions.REMOTE_LOG_TASK_INTERVAL_DURATION, Duration.ZERO);
        FlussClusterExtension cluster = FlussClusterExtension.builder()
                .setClusterConf(config).setNumOfTabletServers(2)
                .setCoordinatorServerListeners("FLUSS://" + host + ":" + port)
                .setTabletServerListeners("FLUSS://" + host + ":0").build();
        cluster.start();
        try (BufferedReader in = new BufferedReader(new InputStreamReader(System.in))) {
            Files.writeString(Path.of("bootstrap"), cluster.getBootstrapServers());
            Files.createFile(Path.of("ready"));
            String id = in.readLine();
            if (id != null) {
                TableBucket bucket = new TableBucket(Long.parseLong(id), 0);
                await().atMost(Duration.ofSeconds(60)).until(
                        () -> cluster.waitLeaderAndIsrReady(bucket).isr().size() == 2);
                int leader = cluster.waitAndGetLeader(bucket);
                cluster.stopTabletServer(leader);
                try {
                    await().atMost(Duration.ofSeconds(60)).until(() -> {
                        int current = cluster.waitAndGetLeader(bucket);
                        return current >= 0 && current != leader;
                    });
                    Files.createFile(Path.of("elected"));
                    if (in.readLine() == null) {
                        return;
                    }
                } finally {
                    cluster.startTabletServer(leader);
                }
                cluster.waitUntilReplicaExpandToIsr(bucket, leader);
                cluster.stopCoordinatorServer();
                cluster.startCoordinatorServer();
                cluster.waitUntilAllGatewayHasSameMetadata();
                Files.createFile(Path.of("restarted"));
                String keyTable = in.readLine();
                if (keyTable != null) {
                    // Damage only the disposable cluster's own snapshot, never an external fixture.
                    var snapshot = cluster.triggerAndWaitSnapshot(new TableBucket(Long.parseLong(keyTable), 0));
                    String file = snapshot.getKvSnapshotHandle().getPrivateFileHandles().get(0)
                            .getKvFileHandle().getFilePath();
                    Path data = Path.of(new FsPath(file).toUri());
                    Path hidden = data.resolveSibling(data.getFileName() + ".hidden");
                    Files.move(data, hidden);
                    try {
                        Files.createFile(Path.of("missing"));
                        in.readLine();
                    } finally {
                        Files.move(hidden, data);
                    }
                    Files.createFile(Path.of("restored"));
                    // The parent still needs the cluster for its last query and table cleanup.
                    // EOF follows the last DROP, including on an assertion failure.
                    in.readLine();
                }
            }
        } finally {
            cluster.close();
        }
    }
}
