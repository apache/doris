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

#include <spawn.h>
#include <sys/select.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <csignal>
#include <cstring>

namespace {

volatile sig_atomic_t term_received = 0;

int run_signal_child() {
    // SIGTERM has been blocked since spawn. Report our PID only after installing the handler.
    struct sigaction action {};
    sigemptyset(&action.sa_mask);
    action.sa_handler = [](int) { term_received = 1; };
    const pid_t pid = getpid();
    char phase = 0;
    sigset_t pending;
    if (sigaction(SIGTERM, &action, nullptr) != 0 ||
        write(STDOUT_FILENO, &pid, sizeof(pid)) != sizeof(pid) ||
        read(STDIN_FILENO, &phase, 1) != 1 || sigpending(&pending) != 0) {
        return 1;
    }

    // An early TERM would mean stop() targeted a non-child or a stale generation.
    const bool early = sigismember(&pending, SIGTERM) == 1;
    if (write(STDOUT_FILENO, early ? "S" : "A", 1) != 1 || early) {
        return 1;
    }

    // The non-child is released by EOF. Unblock TERM atomically for the direct child so a
    // signal sent between the acknowledgement and pselect() cannot be lost.
    fd_set readers;
    FD_ZERO(&readers);
    FD_SET(STDIN_FILENO, &readers);
    sigset_t mask;
    sigfillset(&mask);
    sigdelset(&mask, SIGTERM);
    const int result = pselect(STDIN_FILENO + 1, &readers, nullptr, nullptr, nullptr, &mask);
    if (result == 1) {
        return read(STDIN_FILENO, &phase, 1) == 0 ? 0 : 1;
    }
    // Only the TERM handler can acknowledge stop(), even if another signal interrupted us.
    if (result != -1 || errno != EINTR || !term_received) {
        return 1;
    }
    return write(STDOUT_FILENO, "T", 1) == 1 ? 0 : 1;
}

int run_launcher(char* path, char* envp[]) {
    // Retain ownership even before the worker knows the helper PID. Both processes stay in
    // the worker's process group so the parallel runner can always cancel the entire batch.
    char* const argv[] = {path, nullptr};
    pid_t child = 0;
    if (posix_spawnp(&child, path, nullptr, nullptr, argv, envp) != 0) {
        return 1;
    }
    close(STDIN_FILENO);
    close(STDOUT_FILENO);

    int status = 0;
    pid_t reaped;
    do {
        reaped = waitpid(child, &status, WUNTRACED);
    } while (reaped == -1 && errno == EINTR);
    if (reaped != child) {
        return 1;
    }
    // A stopped child cannot read EOF. Its parent can still safely kill and collect it.
    if (WIFSTOPPED(status)) {
        if (kill(child, SIGKILL) != 0 && errno != ESRCH) {
            return 1;
        }
        while (waitpid(child, nullptr, 0) == -1 && errno == EINTR) {
        }
        return 1;
    }
    return WIFEXITED(status) && WEXITSTATUS(status) == 0 ? 0 : 1;
}

} // namespace

int main(int argc, char* argv[], char* envp[]) {
    if (argc == 2 && std::strcmp(argv[1], "launcher") == 0) {
        return run_launcher(argv[0], envp);
    }
    return run_signal_child();
}
