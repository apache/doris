# 01 - 自适应线程池框架设计

## 一、概要设计

### 背景与现状

Cloud Recycler 回收 Rowset 时，扫描线程将部分删除作业交给局部线程池。`recycle_rowsets()`、`recycle_versioned_rowsets()` 和 `recycle_tmp_rowsets()` 各自创建 `SimpleThreadPool`，线程数来自 `config::instance_recycler_worker_pool_size`。以 `recycle_rowsets()` 为例，按前缀删除时会尝试立即入队（超时参数为 0），提交失败则在扫描线程执行删除。扫描结束后，先等待 Worker 完成，再处理剩余的异步删除结果。[现行回收流程](cloud/src/recycler/recycler.cpp)

```cpp
// recycle_rowsets() 现行路径节选，省略扫描和删除作业的具体实现。
auto worker_pool = std::make_unique<SimpleThreadPool>(
        config::instance_recycler_worker_pool_size, "recycle_rowsets");
worker_pool->start();
// 扫描回调中调用 worker_pool->submit_with_timeout(..., 0)。
int ret = scan_and_recycle(recyc_rs_key0, recyc_rs_key1, std::move(handle_rowset_kv),
                           std::move(loop_done));
worker_pool->stop();
// 汇总剩余的异步删除结果，然后返回 ret。
```

### 线程池分工与生命周期

接入后，回收任务在创建线程池时读取配置。关闭自适应时使用固定大小的 `SimpleThreadPool`。开启时使用 `AdaptiveThreadPool`，允许运行期间调整删除并发。一次任务执行期间使用同一个池，两种模式共用任务提交和停池流程。线程池工厂已经支持这两条路径，Recycler 读取配置并调用工厂的部分仍待接入。[线程池工厂](cloud/src/common/adaptive_thread_pool.h) · [现有 Recycler 配置](cloud/src/common/config.h)

| 组件 | 职责 | 当前状态 |
| --- | --- | --- |
| `ThreadPool` | 为调用方提供统一的提交、启停、线程与队列状态查询接口 | 已实现 |
| `SimpleThreadPool` | 启动固定数量的 Worker，队列容量为初始线程数的 2 倍 | 已实现，以上三个回收函数正在使用 |
| `AdaptiveThreadPool` | 在调用方给定的上下限内增减 Worker，所有 Worker 共用容量为 `2 * max_size` 的队列 | 已实现，扩缩容保持队列容量固定 |
| `InstanceRecycler` | 两种模式都记录任务开始时间。仅在自适应模式下按任务名登记线程池弱引用，供调节方使用 | 耗时登记已实现，配置选型与线程池登记待接入 |

接入后，回收任务持有 `ThreadPool` 的强引用并负责 `start()` 和 `stop()`。使用自适应池时，调节方可以按任务名临时取得强引用并调整并发。任务退出时清除登记，登记表本身不延长线程池的生命周期。[公共接口](cloud/src/common/thread_pool.h) · [固定线程池](cloud/src/common/simple_thread_pool.h) · [自适应线程池](cloud/src/common/adaptive_thread_pool.h)

## 二、详细设计

### 1. 线程池接口与创建（已实现）

`ThreadPool` 定义业务调用所需的公共接口。`submit()` 在队列满时等待，`submit_with_timeout()` 最多等待指定的毫秒数。提交成功返回 0，提交时池未运行返回 -1，等待队列空位超时返回 -2。[接口定义](cloud/src/common/thread_pool.h)

```cpp
class ThreadPool {
public:
    using JobType = std::function<void()>;

    virtual ~ThreadPool() = default;

    virtual int submit(JobType f) = 0;
    virtual int submit_with_timeout(JobType f, int timeout) = 0;
    virtual int start() = 0;
    virtual int stop() = 0;
    virtual int terminate() = 0;
    virtual size_t size() const = 0;
    virtual size_t active_threads() const = 0;
    virtual size_t queue_size() const = 0;
    virtual const std::string& name() const = 0;
};
```

`create_shared_thread_pool()` 和 `create_unique_thread_pool()` 分别返回 `std::shared_ptr<ThreadPool>` 和 `std::unique_ptr<ThreadPool>`。两者都用 `use_adaptive` 选择实现，由调用方显式启动。自适应池构造时将初始线程数限制在 `[min_size, max_size]` 内，并按最大线程数设置队列容量。`resize()` 等调整接口仅由 `AdaptiveThreadPool` 提供。[创建与初始化](cloud/src/common/adaptive_thread_pool.h)

### 2. 登记表数据结构与注册接口（Recycler 接入方案）

现有 `InstanceRecycler` 使用 `recycle_tasks_mutex` 保护 `running_recycle_tasks`，值为单调时钟的开始时间，单位为秒。`check_recycle_tasks()` 用同一时钟计算耗时。原方案在同一把锁下增加 `registered_pools_`，保存 `AdaptiveThreadPool` 的弱引用，供调节方调用其专有接口。下列代码展示拟议的改动。[现有成员](cloud/src/recycler/recycler.h) · [现有登记与注销实现](cloud/src/recycler/recycler.cpp)

```cpp
// InstanceRecycler 成员
std::mutex recycle_tasks_mutex;
std::map<std::string, int64_t> running_recycle_tasks;
std::unordered_map<std::string, std::weak_ptr<AdaptiveThreadPool>> registered_pools_;

// 未传入池或传入固定池的任务只登记开始时间。
void register_recycle_task(const std::string& task_name, int64_t start_time,
                          const std::shared_ptr<ThreadPool>& pool = {});
void unregister_recycle_task(const std::string& task_name);
```

```cpp
void InstanceRecycler::register_recycle_task(const std::string& task_name, int64_t start_time,
                                            const std::shared_ptr<ThreadPool>& pool) {
    std::lock_guard lock(recycle_tasks_mutex);
    running_recycle_tasks[task_name] = start_time;
    if (auto adaptive_pool = std::dynamic_pointer_cast<AdaptiveThreadPool>(pool)) {
        registered_pools_[task_name] = adaptive_pool;
    }
}

void InstanceRecycler::unregister_recycle_task(const std::string& task_name) {
    std::lock_guard lock(recycle_tasks_mutex);
    DCHECK(running_recycle_tasks[task_name] > 0);
    running_recycle_tasks.erase(task_name);
    registered_pools_.erase(task_name);
}
```

调节方在 `recycle_tasks_mutex` 保护下查表并调用 `weak_ptr::lock()`。取得强引用后释放登记表锁，再调用 `resize()`，避免创建线程或回收线程时占用任务登记锁。若任务已经注销或弱引用已过期，本次查找结束。若取得引用后 `stop()` 先将运行标志置为假，随后的 `resize()` 返回 -1。

### 3. Task 端改造示例（Recycler 接入方案）

以 `recycle_rowsets()` 的非版本化路径为例。接入方案拟用布尔配置 `enable_recycler_adaptive_thread_pool` 作为工厂的 `use_adaptive` 参数。这个开关尚未在当前 Cloud 配置中声明。两种模式的初始线程数都取自已有的 `instance_recycler_worker_pool_size`。自适应模式沿用原稿建议的边界策略，对正的初始线程数，下限取初始值的 1/4（至少 1），上限取初始值的 1.5 倍，均向下取整。固定模式下工厂只使用初始线程数和池名。[现有配置](cloud/src/common/config.h) · [工厂实现](cloud/src/common/adaptive_thread_pool.h)

```cpp
int InstanceRecycler::recycle_rowsets() {
    if (should_recycle_versioned_keys()) {
        return recycle_versioned_rowsets();
    }
    const std::string task_name = "recycle_rowsets";
    int64_t start_time = duration_cast<seconds>(steady_clock::now().time_since_epoch()).count();
    // 此处保留原有的扫描状态，以及删除作业引用的结果容器和互斥锁。

    const size_t initial_size = config::instance_recycler_worker_pool_size;
    const size_t min_size = std::max<size_t>(1, initial_size / 4);
    const size_t max_size = initial_size + initial_size / 2;
    auto worker_pool = create_shared_thread_pool(config::enable_recycler_adaptive_thread_pool,
                                                 initial_size, task_name, min_size, max_size);
    worker_pool->start();
    register_recycle_task(task_name, start_time, worker_pool);
    DORIS_CLOUD_DEFER {
        unregister_recycle_task(task_name);
        // 保留原有的回收耗时和指标上报。
    };

    int ret;
    {
        DORIS_CLOUD_DEFER { worker_pool->stop(); };
        // 保留扫描回调，以及提交失败后在当前线程执行删除的路径。
        ret = scan_and_recycle(recyc_rs_key0, recyc_rs_key1, std::move(handle_rowset_kv),
                               std::move(loop_done));
    }
    // Worker 已结束。保留原有的剩余 Key 清理、错误处理和指标汇总。
    return ret;
}
```

这里把 `stop()` 放在扫描作用域的退出守卫中。即使调节方还短暂持有强引用，当前任务也会在读取异步结果之前等到 Worker 结束。外层守卫在整个回收任务退出时注销登记，耗时统计仍覆盖扫描后的收尾工作。

### 4. 自适应模式下的扩容与缩容（已实现）

| 调整方式 | 接口 | 目标线程数 |
| --- | --- | --- |
| 按目标值 | `resize(target_size)` | 直接取目标值 |
| 按数量 | `expand_by_count(n)`、`shrink_by_count(n)`、`adjust_by_count(delta)` | 增加或减少指定数量，带符号的 `delta` 以正负表示方向 |
| 按倍率 | `expand_by_ratio(ratio)`、`shrink_by_ratio(ratio)`、`adjust_by_ratio(ratio)` | 对当前目标值乘以倍率，用 `std::llround` 取整，再按差额调整 |

原稿的 `increase_thread(n)` 对应 `expand_by_count(n)`。原稿的 `shrink(rate)` 表示“减少的比例”，当前 `shrink_by_ratio(ratio)` 表示“保留的比例”。例如要减少 25%，传入 `0.75`。最终目标统一受 `[min_size, max_size]` 约束。[调整接口与实现](cloud/src/common/adaptive_thread_pool.h)

**扩容。** 增加数量和设置目标值的入口都在持有池锁时调用 `_resize_locked()`。它先回收已退出的 Worker，再按差额调用 `_spawn_worker_locked()`。每个新线程加入 `_workers`，可直接从原队列领取积压作业。

**缩容。** 同一个函数从 `_workers` 尾部选出待退出的 Worker，逐个设置 `should_stop` 并移入 `_retired_workers`，最后更新 `_pool_size`。这一步保留已经入队的作业，返回时被选中的 Worker 可能仍在执行。下面是两个分支共用的实现。[扩缩容代码](cloud/src/common/adaptive_thread_pool.h)

```cpp
int _resize_locked(size_t target_size) {
    _reap_retired_workers_locked();
    target_size = std::clamp(target_size, _min_size, _max_size);
    size_t cur_size = _workers.size();
    if (target_size > cur_size) {
        size_t to_add = target_size - cur_size;
        for (size_t i = 0; i < to_add; ++i) {
            _spawn_worker_locked();
        }
    } else if (target_size < cur_size) {
        size_t to_remove = cur_size - target_size;
        for (size_t i = 0; i < to_remove; ++i) {
            auto worker = std::move(_workers.back());
            _workers.pop_back();
            worker->should_stop.store(true, std::memory_order_release);
            _retired_workers.push_back(std::move(worker));
        }
    }
    _pool_size.store(target_size, std::memory_order_release);
    return 0;
}
```

#### 缩容后的 Worker 退出与回收

每个 Worker 有两个标志。缩容方写入 `should_stop` 来指定哪个 Worker 退出，Worker 自己在循环结束时写入 `exited`，表示其线程可以回收。

```cpp
struct Worker {
    std::thread thread;
    std::atomic<bool> should_stop {false};
    std::atomic<bool> exited {false};
};
```

`work()` 在每轮开头读取自己的退出标志。有积压作业时，被选中的 Worker 也能退出，无需比较全池线程数。若标记在 Worker 等待任务时到达，它仍可能取到并完成这一轮作业，再于下一轮开头退出。空队列上每次取任务的超时参数为 10 毫秒。[Worker 实现](cloud/src/common/adaptive_thread_pool.h)

```cpp
void work(const std::shared_ptr<Worker>& self,
          const std::shared_ptr<AdaptiveSyncQueue<JobType>>& job_queue) {
    while (!self->should_stop.load(std::memory_order_acquire) &&
           (_is_running.load(std::memory_order_acquire) || !job_queue->empty())) {
        JobType job;
        if (!job_queue->get_with_timeout(&job, 10)) {
            continue;
        }
        _active_threads.fetch_add(1, std::memory_order_relaxed);
        try {
            job();
        } catch (const std::exception& e) {
            std::cerr << "exception happened when execute job. err: " << e.what() << std::endl;
        } catch (...) {
            std::cerr << "exception happened when execute job." << std::endl;
        }
        _active_threads.fetch_sub(1, std::memory_order_relaxed);
    }
    self->exited.store(true, std::memory_order_release);
}
```

退出时写入的 `exited` 供后续 `_reap_retired_workers_locked()` 检查。该函数在下一次进入 `_resize_locked()` 时 `join` 已退出的线程并移除其记录。整个池调用 `stop()` 时，会把普通 Worker 和已标记退出的 Worker 一起移出，在池锁外 `join`。其余 Worker 会继续消耗已入队作业。`terminate()` 则清空等待队列并分离线程，已经开始的作业仍可继续执行。

`ScaleDownKeepsQueueCapacityAndPendingJobs` 给出了这几个状态的区别。两个 Worker 都在执行作业、另有五个作业排队时，将线程数从 2 调为 1，`size()` 立即返回 1，`active_threads()` 仍为 2，`queue_size()` 仍为 5。该例中 `max_size = 3`，队列容量始终为 6，还可再提交一个作业。释放执行中的 Worker 后，`stop()` 等到这六个排队作业全部完成。[对应单测](cloud/test/recycler_test.cpp)
