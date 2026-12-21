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

#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/block/block.h"
#include "exec/operator/operator.h"
#include "exec/operator/spill_utils.h"
#include "exec/pipeline/dependency.h"
#include "exec/pipeline/pipeline.h"
#include "runtime/runtime_profile.h"
#include "util/stopwatch.hpp"

namespace doris {
class QueryContext;
class RuntimeState;
class PipelineFragmentContext;
} // namespace doris

namespace doris {

class MultiCoreTaskQueue;
class PriorityTaskQueue;
class Dependency;

class PipelineTask : public std::enable_shared_from_this<PipelineTask> {
public:
    PipelineTask(PipelinePtr& pipeline, uint32_t task_id, RuntimeState* state,
                 std::shared_ptr<PipelineFragmentContext> fragment_context,
                 RuntimeProfile* parent_profile,
                 std::map<int, std::pair<std::shared_ptr<BasicSharedState>,
                                         std::vector<std::shared_ptr<Dependency>>>>
                         shared_state_map,
                 int task_idx);

    virtual ~PipelineTask();

    Status prepare(const std::vector<TScanRangeParams>& scan_range, const int sender_id,
                   const TDataSink& tsink);

    virtual Status execute(bool* done);

    // if the pipeline create a bunch of pipeline task
    // must be call after all pipeline task is finish to release resource
    virtual Status close(Status exec_status, bool close_sink = true);

    virtual std::weak_ptr<PipelineFragmentContext>& fragment_context() { return _fragment_context; }

    int get_thread_id(int num_threads) const {
        const int thread_id = _thread_id.load(std::memory_order_relaxed);
        return thread_id == -1 ? thread_id : thread_id % num_threads;
    }

    virtual PipelineTask& set_thread_id(int thread_id) {
        if (thread_id != _thread_id.load(std::memory_order_relaxed)) {
            COUNTER_UPDATE(_core_change_times, 1);
            _thread_id.store(thread_id, std::memory_order_relaxed);
        }
        return *this;
    }

    virtual Status finalize();

    std::string debug_string();

    std::shared_ptr<BasicSharedState> get_source_shared_state() {
        return _op_shared_states.contains(_source->operator_id())
                       ? _op_shared_states[_source->operator_id()]
                       : nullptr;
    }

    /**
     * Pipeline task is blockable means it will be blocked in the next run. So we should put it into
     * the blocking task scheduler.
     */
    virtual bool is_blockable() const;

    /**
     * `shared_state` is shared by different pipeline tasks. This function aims to establish
     * connections across related tasks.
     *
     * There are 2 kinds of relationships to share state by tasks.
     * 1. For regular operators, for example, Aggregation, we use the AggSinkOperator to create a
     *    shared state and then inject it into downstream task which contains the corresponding
     *    AggSourceOperator.
     * 2. For multiple-sink-single-source operator, for example, Set operations, the shared state is
     *    created once and shared by multiple sink operators and single source operator. For this
     *    case, we use the first sink operator create shared state and then inject into all of other
     *    tasks.
     */
    bool inject_shared_state(std::shared_ptr<BasicSharedState> shared_state);

    std::shared_ptr<BasicSharedState> get_sink_shared_state() { return _sink_shared_state; }

    BasicSharedState* get_op_shared_state(int id) {
        if (!_op_shared_states.contains(id)) {
            return nullptr;
        }
        return _op_shared_states[id].get();
    }

    void wake_up(Dependency* dep, std::unique_lock<std::mutex>& /* dep_lock */);

    DataSinkOperatorPtr sink() const { return _sink; }

    int task_id() const { return _index; };
    virtual bool is_finalized() const { return _exec_state == State::FINALIZED; }

    void set_wake_up_early(PipelineId wake_by = -1) {
        _wake_up_early = true;
        _wake_by = wake_by;
    }

    // Unblock all dependencies for early completion or cancellation. A downstream close may
    // leave the task running if it has finish work that is needed by another pipeline.
    //
    // NOTE: This does NOT call operator-level terminate() — operator terminate must run
    // inside execute() on the worker thread because operator state is not thread-safe.
    void unblock_all_dependencies(std::optional<PipelineId> downstream_pipeline = std::nullopt);

    void inc_runtime_ns(uint64_t delta_time) {
        _runtime.fetch_add(delta_time, std::memory_order_relaxed);
    }
    uint64_t get_runtime_ns() const { return _runtime.load(std::memory_order_relaxed); }

    void update_queue_level(int level) { _queue_level.store(level, std::memory_order_relaxed); }
    int get_queue_level() const { return _queue_level.load(std::memory_order_relaxed); }

    struct Dispatch {
        int worker_id;
        int queue_level;
    };

    // Only the worker holding the running flag records and charges a dispatch.
    // RevokableTask forwards set_thread_id() to its owner but has its own runtime.
    void begin_dispatch(int worker_id) {
        _dispatch = {worker_id, get_queue_level()};
        set_thread_id(worker_id);
    }
    Dispatch current_dispatch() const { return _dispatch; }

    bool is_penalized() const { return _penalized.load(std::memory_order_acquire); }
    void set_penalized(bool penalized) { _penalized.store(penalized, std::memory_order_release); }

    void put_in_runnable_queue() {
        _schedule_time++;
        _wait_worker_watcher.start();
    }

    void pop_out_runnable_queue() { _wait_worker_watcher.stop(); }

    bool is_running() { return _running.load(); }
    virtual bool set_running(bool running) {
        // This is a mutual-exclusion gate: TaskScheduler::_do_work skips a task when
        // set_running(true) returns true, and RevokableTask delegates here so an
        // in-flight revocation excludes its underlying task. It must be an
        // unconditional exchange: compare_exchange_weak may fail spuriously on LL/SC
        // architectures (aarch64), and a spurious failure with _running == false
        // returns "was not running" WITHOUT setting the flag — two workers then
        // execute the same task concurrently and race on its local state
        // (shared hash table / _places).
        return _running.exchange(running);
    }

    virtual RuntimeState* runtime_state() const { return _state; }

    virtual std::string task_name() const {
        return fmt::format("task{}({})", _index, _pipeline->_name);
    }

    [[nodiscard]] Status do_revoke_memory(const std::shared_ptr<SpillContext>& spill_context);

    // TODO: Maybe we do not need this safe code anymore
    void stop_if_finished();

    virtual PipelineId pipeline_id() const { return _pipeline->id(); }
    [[nodiscard]] size_t get_revocable_size() const;
    [[nodiscard]] Status revoke_memory(const std::shared_ptr<SpillContext>& spill_context);

    Status blocked(Dependency* dependency, std::unique_lock<std::mutex>& /* dep_lock */) {
        DCHECK_EQ(_blocked_dep, nullptr) << "task: " << debug_string();
        _blocked_dep = dependency;
        return _state_transition(PipelineTask::State::BLOCKED);
    }

protected:
    // Only used for RevokableTask
    PipelineTask() : _index(0) {}

private:
    friend class HybridTaskScheduler;

    void _stop_accepting_submit();

    // Whether this task is blocked before execution (FE 2-phase commit trigger, runtime filters)
    bool _wait_to_start();
    // Whether this task is blocked during execution (read dependency, write dependency)
    bool _is_blocked();
    // Whether this task is blocked after execution (pending finish dependency)
    bool _is_pending_finish();

    Status _extract_dependencies();
    void _init_profile();
    void _fresh_profile_counter();
    Status _open();
    Status _prepare();

    // Operator `op` try to reserve memory before executing. Return false if reserve failed
    // otherwise return true.
    bool _try_to_reserve_memory(const size_t reserve_size, OperatorBase* op);
    bool _should_trigger_revoking(const size_t reserve_size) const;
    size_t _get_revocable_size() const;

    const TUniqueId _query_id;
    const uint32_t _index;
    PipelinePtr _pipeline;
    bool _opened;
    RuntimeState* _state = nullptr;
    // A wake-up can read the worker affinity while the task is still running.
    std::atomic<int> _thread_id {-1};
    uint32_t _schedule_time = 0;
    std::unique_ptr<Block> _block;

    std::weak_ptr<PipelineFragmentContext> _fragment_context;

    // An early enqueue may use the runtime from the previous slice to choose a level.
    std::atomic<uint64_t> _runtime {0};
    // A thief can dequeue the next slice at level 1 while level 0 is still executing.
    std::atomic<int> _queue_level {0};
    Dispatch _dispatch {-1, 0};
    // The next push consumes this flag. A revocation has its own flag even though
    // it shares the running state with the underlying task.
    std::atomic<bool> _penalized {false};

    RuntimeProfile* _parent_profile = nullptr;
    std::unique_ptr<RuntimeProfile> _task_profile;
    RuntimeProfile::Counter* _task_cpu_timer = nullptr;
    RuntimeProfile::Counter* _prepare_timer = nullptr;
    RuntimeProfile::Counter* _open_timer = nullptr;
    RuntimeProfile::Counter* _exec_timer = nullptr;
    RuntimeProfile::Counter* _get_block_timer = nullptr;
    RuntimeProfile::Counter* _get_block_counter = nullptr;
    RuntimeProfile::Counter* _sink_timer = nullptr;
    RuntimeProfile::Counter* _close_timer = nullptr;
    RuntimeProfile::Counter* _schedule_counts = nullptr;
    MonotonicStopWatch _wait_worker_watcher;
    RuntimeProfile::Counter* _wait_worker_timer = nullptr;
    // TODO we should calculate the time between when really runnable and runnable
    RuntimeProfile::Counter* _yield_counts = nullptr;
    RuntimeProfile::Counter* _core_change_times = nullptr;
    RuntimeProfile::Counter* _memory_reserve_times = nullptr;
    RuntimeProfile::Counter* _memory_reserve_failed_times = nullptr;

    Operators _operators; // left is _source, right is _root
    OperatorXBase* _source;
    OperatorXBase* _root;
    DataSinkOperatorPtr _sink;

    // `_read_dependencies` is stored as same order as `_operators`
    std::vector<std::vector<Dependency*>> _read_dependencies;
    std::vector<Dependency*> _write_dependencies;
    std::vector<Dependency*> _finish_dependencies;
    std::vector<Dependency*> _execution_dependencies;

    // All shared states of this pipeline task.
    std::map<int, std::shared_ptr<BasicSharedState>> _op_shared_states;
    std::shared_ptr<BasicSharedState> _sink_shared_state;
    std::vector<TScanRangeParams> _scan_ranges;
    std::map<int,
             std::pair<std::shared_ptr<BasicSharedState>, std::vector<std::shared_ptr<Dependency>>>>
            _shared_state_map;
    int _task_idx;
    bool _dry_run = false;
    MOCK_REMOVE(const)
    unsigned long long _exec_time_slice = config::pipeline_task_exec_time_slice * NANOS_PER_MILLIS;
    Dependency* _blocked_dep = nullptr;

    Dependency* _memory_sufficient_dependency;
    // Protects dependency containers and the raw Dependency pointers they contain. It also
    // serializes forced dependency unblocking with close()/finalize(): set_ready() may synchronously
    // call wake_up() and submit this task, so close()/finalize() must not clear operator/shared
    // state until forced unblocking finishes. wake_up() must not take this lock.
    std::mutex _dependency_lifecycle_lock;
    // Guards _accept_submit and keeps HybridTaskScheduler::submit() from reading _sink/_operators
    // in is_blockable() while terminal close/finalize is closing the submit gate.
    std::mutex _blockable_check_lock;
    bool _accept_submit = true;

    std::atomic<bool> _running {false};
    std::atomic<bool> _eos {false};
    std::atomic<bool> _wake_up_early {false};
    // PipelineTask maybe hold by TaskQueue
    std::shared_ptr<MemTrackerLimiter> _query_mem_tracker;

    /**
         * Normal state machine:
         *
         * INITED -----> RUNNABLE -------------------------+----> FINISHED ---+---> FINALIZED
         *                   ^                             |                  |
         *                   |                             |                  |
         *                   +----------- BLOCKED <--------+------------------+
         *
         * When _wake_up_early is set by make_all_runnable(), additional transitions are allowed:
         *   BLOCKED    → FINISHED : task skips RUNNABLE, terminates directly
         *   FINISHED   → RUNNABLE : delayed wake_up() arrives after task already finished,
         *                           legal but no-op (state stays FINISHED)
         *   FINALIZED  → RUNNABLE : same as above but task already finalized,
         *                           legal but no-op (state stays FINALIZED)
         */
    enum class State : int {
        INITED,
        RUNNABLE,
        BLOCKED,
        FINISHED,
        FINALIZED,
    };
    const std::vector<std::set<State>> LEGAL_STATE_TRANSITION = {
            {},                                               // Target state is INITED
            {State::INITED, State::RUNNABLE, State::BLOCKED}, // Target state is RUNNABLE
            {State::RUNNABLE, State::FINISHED},               // Target state is BLOCKED
            {State::RUNNABLE},                                // Target state is FINISHED
            {State::INITED, State::FINISHED}};                // Target state is FINALIZED

    // Extended table used when _wake_up_early is true.
    const std::vector<std::set<State>> WAKE_UP_EARLY_LEGAL_STATE_TRANSITION = {
            {}, // INITED
            {State::INITED, State::RUNNABLE, State::BLOCKED, State::FINISHED,
             State::FINALIZED},                 // RUNNABLE (+ FINISHED, FINALIZED)
            {State::RUNNABLE, State::FINISHED}, // BLOCKED
            {State::RUNNABLE, State::BLOCKED},  // FINISHED (+ BLOCKED)
            {State::INITED, State::FINISHED}};  // FINALIZED

    std::string _to_string(State state) const {
        switch (state) {
        case State::INITED:
            return "INITED";
        case State::RUNNABLE:
            return "RUNNABLE";
        case State::BLOCKED:
            return "BLOCKED";
        case State::FINISHED:
            return "FINISHED";
        case State::FINALIZED:
            return "FINALIZED";
        default:
            __builtin_unreachable();
        }
    }

    Status _state_transition(State new_state);
    std::atomic<State> _exec_state = State::INITED;
    MonotonicStopWatch _state_change_watcher;
    std::atomic<bool> _spilling = false;
    const std::string _pipeline_name;
    std::atomic<int> _wake_by = -1;
};

using PipelineTaskSPtr = std::shared_ptr<PipelineTask>;

} // namespace doris
