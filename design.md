# 01 - 自适应线程池框架设计

## Recycler 当前如何使用线程池

`InstanceRecycler` 的 `recycle_rowsets()`、`recycle_versioned_rowsets()` 和 `recycle_tmp_rowsets()` 都在函数内创建固定大小的 `SimpleThreadPool`，线程数取自 `config::instance_recycler_worker_pool_size`。以 `recycle_rowsets()` 为例，任务独占线程池，调用 `start()` 后通过 `submit_with_timeout()` 提交删除作业。扫描结束后先调用 `stop()` 等待作业完成，再处理异步删除成功的 Rowset Key。[回收任务实现](cloud/src/recycler/recycler.cpp)

任务登记用于检查回收耗时。`register_recycle_task(task_name, start_time)` 在 `recycle_tasks_mutex` 保护下，将任务名和单调时钟的开始时间（秒）写入 `running_recycle_tasks`。函数退出时通过 `DORIS_CLOUD_DEFER` 调用 `unregister_recycle_task()`。当前登记表只保存时间。原方案若要让外部按任务调节并发，需要由任务持有自适应池的强引用，登记表保存弱引用，并在任务注销时移除该条目。[InstanceRecycler 定义](cloud/src/recycler/recycler.h) · [登记与超时检查](cloud/src/recycler/recycler.cpp)

## 公共接口与两种实现

[`ThreadPool`](cloud/src/common/thread_pool.h) 定义了任务提交、启停和状态查询接口。两种实现的 `submit()` 都在队列满时等待。`submit_with_timeout()` 将等待限制在指定的毫秒数内。提交成功返回 `0`，提交时发现线程池未运行返回 `-1`，等待队列空位超时返回 `-2`。

| 行为 | [`SimpleThreadPool`](cloud/src/common/simple_thread_pool.h) | [`AdaptiveThreadPool`](cloud/src/common/adaptive_thread_pool.h) |
| --- | --- | --- |
| 启动线程数 | 构造时传入的 `size` | 将初始值限制在 `[min_size, max_size]`，首次启动时按该值创建 Worker |
| 运行时调整 | 线程数固定 | 支持按目标值、线程数增减或倍率调整 |
| 队列容量 | 构造时设为 `2 * size` | 构造时设为 `2 * max_size`，扩缩容时保持固定 |
| `size()` | 构造时指定的线程数 | 当前目标线程数，缩容返回时被选中的 Worker 可能仍在执行作业 |

两种实现都通过 `active_threads()` 返回正在执行作业的线程数，通过 `queue_size()` 返回等待执行的作业数。`stop()` 将运行标志置为假，保留的 Worker 继续处理已入队作业，调用方等待线程结束。`terminate()` 清空等待队列并分离线程，已经开始的作业可以继续执行。

`create_shared_thread_pool()` 和 `create_unique_thread_pool()` 根据 `use_adaptive` 选择实现，返回相应所有权的 `ThreadPool` 基类指针。调用方负责启动线程池。提交和观测可以使用基类接口，调整线程数需要访问具体的 `AdaptiveThreadPool` 实例。[工厂函数](cloud/src/common/adaptive_thread_pool.h)

## AdaptiveThreadPool 如何扩缩容

运行中的线程池可调用 `resize(target_size)` 设置目标值，也可使用 `expand_by_count()`、`shrink_by_count()` 或带符号的 `adjust_by_count(delta)` 指定增减数量。对应的 `expand_by_ratio()`、`shrink_by_ratio()` 和 `adjust_by_ratio(ratio)` 将倍率乘以当前目标线程数，再用 `std::llround` 取整。例如，5 个线程调用 `shrink_by_ratio(0.5)` 后目标为 3 个（假设上下限允许）。最终目标都受构造时指定的上下限约束。[调整接口与实现](cloud/src/common/adaptive_thread_pool.h)

- **扩容**时，`_resize_locked()` 在锁内按差额创建 Worker，加入 `_workers`。新 Worker 从同一队列取作业，可以立即分担已有积压。
- **缩容**时，`_resize_locked()` 从 `_workers` 尾部选出多余的 Worker，逐个设置 `should_stop`，移入 `_retired_workers` 并更新目标线程数。缩容调用无需等待这些线程结束，也不要求队列先清空。
- **退出与回收**发生在不同时间。被选中的 Worker 在 `work()` 的下一轮循环开头看到标记后退出，并设置 `exited`。正在执行的作业会完成。如果标记到达时 Worker 已进入本轮取任务操作，它仍可能取到并执行一个作业。空队列上的单次等待最多为 10 毫秒。后续调整会回收已退出的线程，`stop()` 也会 `join` 尚未回收的线程。[Worker 生命周期](cloud/src/common/adaptive_thread_pool.h)

例如，2 个 Worker 都在执行作业、`max_size = 3` 时，调用 `resize(1)` 后 `size()` 立即变为 1，`active_threads()` 仍可为 2，队列容量仍为 6。已入队的作业保留，缩容过程中无需迁移队列。[对应单测 `ScaleDownKeepsQueueCapacityAndPendingJobs`](cloud/test/recycler_test.cpp)
