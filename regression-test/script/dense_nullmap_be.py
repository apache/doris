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

"""Own a BE, SQL client or regression process group until shutdown or command completion."""

import ctypes
import os
import select
import signal
import subprocess
import sys
import time
from pathlib import Path


def reap_children(pidfile):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            child = os.waitid(os.P_ALL, 0, os.WEXITED | os.WNOHANG | os.WNOWAIT)
        except ChildProcessError:
            return
        if child is None:
            time.sleep(0.05)
            continue
        # Config initialization can fail after writing be.pid. Check the file
        # while the exited child's PID still belongs to us, before reaping it.
        if pidfile is not None and pidfile.exists() and pidfile.read_text().strip() == str(child.si_pid):
            pidfile.unlink()
        os.waitpid(child.si_pid, 0)
    raise TimeoutError("Children did not exit after SIGKILL")


def main():
    # The shell handles interruption by closing the pipe. Keep the supervisor
    # alive to finish shutdown even if the whole terminal receives the signal.
    for sig in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: None)
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    # Adopt the daemon when start_be.sh exits instead of relying on PID 1.
    pr_set_child_subreaper = 36
    if ctypes.CDLL(None, use_errno=True).prctl(pr_set_child_subreaper, 1, 0, 0, 0):
        raise OSError(ctypes.get_errno(), "PR_SET_CHILD_SUBREAPER failed")

    sql = sys.argv[1:2] == ["--sql"]
    run_to_exit = sql or sys.argv[1:2] == ["--suite"]
    command = sys.argv[2:] if run_to_exit else ["output/be/bin/start_be.sh", "--daemon"]
    launcher = subprocess.Popen(command, stdin=subprocess.DEVNULL, start_new_session=True)
    try:
        if run_to_exit:
            # A connected SQL client can stall waiting for the FE to read BE config.
            deadline = time.monotonic() + 30 if sql else None
            # Leave the leader waitable until the process group is cleaned up.
            while not select.select([sys.stdin], [], [], 0.1)[0]:
                if os.waitid(os.P_PID, launcher.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT):
                    break
                if deadline is not None and time.monotonic() >= deadline:
                    sys.exit("Startup SQL timed out")
        else:
            sys.stdin.buffer.read()
    finally:
        # Do not poll/wait the session leader until AFTER the last signal.
        # Its unreaped PID pins the group even if the daemon already exited.
        os.killpg(launcher.pid, signal.SIGKILL)
        launcher.wait(timeout=30)
        reap_children(None if run_to_exit else Path("output/be/bin/be.pid"))
    sys.exit(launcher.returncode)


if __name__ == "__main__":
    main()
