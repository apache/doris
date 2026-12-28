<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# A Doris cluster on docker compose, addressed by host name

`docker-compose/3fe_3be/docker-compose.yaml` runs three FEs and three BEs, one
container per node, and `rum-command/3fe_3be.sh` runs the same cluster with
`docker run`. Every node is addressed by its service name (its container name
with `docker run`). No IP is pinned. When a container is recreated with another
IP, the node keeps its identity, and its metadata and data stay in its named
volume.

## Images

The entry scripts of the FE and BE images must accept host names. Images built
from a source tree that contains this file have such scripts:

```shell
bash docker/runtime/docker-build.sh -v 4.1.5   # builds doris.fe:4.1.5 and doris.be:4.1.5
```

The compose file uses these tags by default. Set `DORIS_FE_IMAGE` and
`DORIS_BE_IMAGE` to use other images.

## Start, check, stop

```shell
cd docker/runtime/docker-compose-demo/build-cluster/docker-compose/3fe_3be
docker compose up -d --wait
docker compose exec fe-1 mysql -uroot -h127.0.0.1 -P9030 -e 'SHOW FRONTENDS; SHOW BACKENDS'
docker compose up -d --force-recreate be-1   # the node comes back by name
docker compose down                          # add -v to delete the data as well
```

`smoke-test.sh` runs this cycle under its own project name, subnet and host
ports, and removes the cluster and its volumes at the end. It does the
following:

1. Starts the cluster.
2. Runs a stream load from the host.
3. Recreates a BE, a follower FE and the master FE, each on a new IP.
4. Restarts the whole cluster with every node on a new IP.

## How the nodes find each other

The entry scripts read the node addresses from the environment:

- `FE_SERVERS=fe1:fe-1:9010,fe2:fe-2:9010,fe3:fe-3:9010` lists every FE as
  `name:host:edit_log_port`.
- `FE_ID=N` says that this FE is the entry named `feN`. FE 1 starts the
  cluster. The others register as followers through any FE that answers.
- `BE_ADDR=be-1:9050` is the host and heartbeat port of this BE. The BE
  registers through any FE that answers.

When the hosts are host names, the cluster runs in FQDN mode: the FE entry
script writes `enable_fqdn_mode = true`, and nodes are registered and contacted
by name. FQDN mode has three requirements:

- The host name of each container is its address. In compose, set `hostname`
  to the service name; with `docker run`, set `--hostname` to the container
  name. An FE takes its host name as its identity, so the FE entry script stops
  with a message when the host name and the address differ. The BE entry script
  stops when the name of the BE does not resolve to the container.
- Every address is a host name. IP addresses keep the cluster in IP mode, as
  before, and each IP must then stay the same, for example with `ipv4_address`.
  The scripts reject a mix of the two.
- A cluster created with IP addresses stays in IP mode. Moving it to FQDN mode
  is a manual procedure, described in the FQDN page of the Doris documentation.

When a node gets a new IP, the other nodes have to look its name up again.

- **Versions with the DNS cache refresh of
  [#71804](https://github.com/apache/doris/pull/71804)** look the name up again
  at once. A load that starts right after the change can still fail once on a
  connection to the old address, so clients should retry.
- **Versions without it:** an FE keeps a failed lookup until its periodic
  refresh, up to about two minutes, and until then rejects loads to that BE. A
  failed lookup happens, for example, when the whole cluster restarts and the
  FEs start before the BEs.
  In 4.1.6 and 4.2.0, the FE also needs this refresh to find a BE at its new
  address. A BE container waits for that for about three minutes, then it stops.

## Settings from the environment

| Variable | Effect |
| --- | --- |
| `FE_CONFIG_EXTRA` | Lines for `fe.conf`, for example `qe_max_connection = 2048` |
| `BE_CONFIG_EXTRA` | Lines for `be.conf`, for example `mem_limit = 20%` |
| `FE_HEAP` | The FE JVM heap (`-Xmx` and `-Xms`), for example `1g`; `fe.conf` in the image sets 8 GB |

The scripts write these lines into a marked block at the end of the conf file
on every start, in place of the block from the previous start. Doris uses the
last assignment of a key, so the block overrides the lines above it, including
those of a mounted conf file. In FQDN mode, `enable_fqdn_mode = true` is the
last line of the block.

## Clients outside docker

Some clients, such as Stream Load and the Flink connector, ask an FE for BE
addresses and then connect to the BEs directly. In FQDN mode those addresses
are the host names of the BEs.

- **A client in another container** resolves the host names when it joins the
  same network. For example, add a Flink service to this compose file, or use
  this network as an `external` network in another project.
- **A client on the host or on another machine** cannot resolve them. Also, all
  the BEs listen on 8040 inside their containers. Give each BE a public
  endpoint, an address the client can reach, and ask the FE to redirect the
  client there.

The compose file publishes the HTTP port of each BE on the host: 8041, 8042 and
8043. To set the public endpoints and load from the host:

```sql
ALTER SYSTEM MODIFY BACKEND "be-1:9050" SET ("tag.location" = "default", "tag.public_endpoint" = "127.0.0.1:8041");
ALTER SYSTEM MODIFY BACKEND "be-2:9050" SET ("tag.location" = "default", "tag.public_endpoint" = "127.0.0.1:8042");
ALTER SYSTEM MODIFY BACKEND "be-3:9050" SET ("tag.location" = "default", "tag.public_endpoint" = "127.0.0.1:8043");
```

```shell
curl --location-trusted -u root: -H "Expect:100-continue" -H "redirect-policy: public" \
    -H "column_separator:," -T data.csv http://127.0.0.1:8030/api/<db>/<table>/_stream_load
```

Without public endpoints, the FE redirects such a client to `be-1:8040`, which
the host cannot resolve. For a client on another machine, use the address of
the host instead of `127.0.0.1`.

Reads through Arrow Flight SQL use the BE settings `public_host` and
`arrow_flight_sql_proxy_port` in the same way. Set them for each BE through
`BE_CONFIG_EXTRA`, and publish that port. The Flink connector reads through
Arrow Flight SQL by default from version 26.0.
