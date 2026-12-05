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

"""Own enforcing local/remote workers and a restartable FE for RPC authentication tests."""

import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

from private_rpc_tls_fixture import Fixture, engine_environment


class RequestAuthFixture(Fixture):
    def configure_node(self, name, role, node, config):
        config["enable_tls"] = "false"
        if role == "fe":
            config["heartbeat_interval_second"] = 1
            config["enable_debug_points"] = "true"
            # The two test replicas share loopback, so placement must allow this topology.
            config["allow_replica_on_same_host"] = "true"
        else:
            config["enable_java_support"] = "true"
            config["enable_internal_rpc_request_auth"] = "true"

    def prepare(self):
        super().prepare()
        # Reuse the spare local worker so legacy remote queries exercise multiple receiving BEs.
        self.clusters["remote"]["backends"].append(self.clusters["local"]["backends"].pop())
        self.nodes = [("remote" if name == "local" and role == "be" and node.name == "be2" else name,
                       role, node) for name, role, node in self.nodes]

    def before_start(self, name, role, node):
        if name != "remote" or role != "be":
            return
        public = self.root / "local/fe/doris-meta/internal-rpc-signing-key.pub"
        deadline = time.monotonic() + 120
        while not public.is_file():
            if time.monotonic() >= deadline:
                raise RuntimeError("Local FE did not publish its signing public key")
            time.sleep(0.1)
        keys = [public.read_text().strip()]
        observer = self.root / "local/observer/doris-meta/internal-rpc-signing-key.pub"
        if observer.is_file():
            keys.append(observer.read_text().strip())
        config = node / "conf/be.conf"
        lines = [line for line in config.read_text().splitlines()
                 if not line.startswith("trusted_remote_frontend_public_keys")]
        config.write_text("\n".join(lines) + "\ntrusted_remote_frontend_public_keys = "
                          + ",".join(keys) + "\n")

    def verify_tls(self):
        # This fixture tests application signatures independently of the private TLS fixture.
        pass

    def sql(self, endpoint, statement, timeout=120):
        command = ["mysql", "--no-defaults", "--protocol=TCP", "--host=127.0.0.1",
                   "--port=" + str(endpoint["query_port"]), "--user=root", "--connect-timeout=2",
                   "--batch", "--execute=" + statement]
        deadline = time.monotonic() + timeout
        with (self.logs / "registration.log").open("a") as output:
            while True:
                result = subprocess.run(command, env=engine_environment(), timeout=10,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
                output.write(result.stdout)
                if result.returncode == 0:
                    return result.stdout
                if time.monotonic() >= deadline:
                    raise RuntimeError("RPC authentication fixture SQL did not become ready")
                time.sleep(0.2)

    def start(self):
        super().start()
        public = self.root / "local/fe/doris-meta/internal-rpc-signing-key.pub"
        self.clusters["local"]["public_key"] = public.read_text().strip()
        return self.clusters

    def stop(self, name, component):
        target = next(((role, node) for cluster, role, node in self.nodes
                       if cluster == name and node.name == component), None)
        if target is None:
            raise RuntimeError("Unknown owned fixture node")
        role, node = target
        pid = self.owned_pid(role, node)
        if pid is None:
            raise RuntimeError("Refusing to restart a node without an owned PID")
        os.kill(pid, signal.SIGTERM)
        deadline = time.monotonic() + 30
        while self.owned_pid(role, node) == pid and time.monotonic() < deadline:
            time.sleep(0.1)
        if self.owned_pid(role, node) == pid:
            os.kill(pid, signal.SIGKILL)
            deadline = time.monotonic() + 5
            while self.owned_pid(role, node) == pid and time.monotonic() < deadline:
                time.sleep(0.1)
        if self.owned_pid(role, node) is not None:
            raise RuntimeError("Fixture node did not stop")
        return role, node

    def restart(self, name, component):
        role, node = self.stop(name, component)
        self.start_node(name, role, node)
        if role == "fe":
            self.sql(self.clusters[name]["ports"]["fe"], "SELECT 1")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package-home", required=True)
    parser.add_argument("--log-dir", required=True)
    args = parser.parse_args()
    def interrupt(*_):
        raise KeyboardInterrupt()

    signal.signal(signal.SIGTERM, interrupt)
    fixture = RequestAuthFixture(args.package_home, args.log_dir)
    try:
        print(json.dumps(fixture.start()), flush=True)
        for command in sys.stdin:
            command = command.strip()
            if command == "restart-local":
                fixture.restart("local", "fe")
            elif command == "stop-remote-backend":
                fixture.stop("remote", "be")
            else:
                break
            print(json.dumps({"ok": True}), flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        fixture.close()


if __name__ == "__main__":
    main()
