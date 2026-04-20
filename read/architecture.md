# Ray 架构与设计分析

本文基于当前仓库的实际目录、核心源码入口和仓内已有架构说明整理，目标是从工程视角说明这个 repo 的分层、组件职责、关键关系、设计思路，以及面试中常被追问的问题。

## 1. 项目本质

这个仓库不是单一语言项目，也不是单一功能库，而是一个典型的多语言单仓平台。

- 底层是 C++ 实现的分布式运行时。
- 中间通过 `_raylet` 把 Python API 和 C++ runtime 连接起来。
- 上层在同一仓库内构建了 `Data`、`Train`、`Tune`、`Serve`、`RLlib`、`Dashboard`、`Autoscaler` 等能力。
- 构建采用 Bazel 为主，同时通过 `python/setup.py` 打包 Python wheel 和核心二进制。

一句话总结就是：**Ray 是一个统一的分布式运行时平台，既提供底层执行内核，也提供上层 AI 与数据应用框架。**

## 2. 仓库结构总览

顶层目录能直接反映出这个项目的系统分层。

| 目录 | 角色 | 说明 |
| --- | --- | --- |
| `src/ray` | C++ 核心运行时 | GCS、Raylet、Core Worker、Object Manager、调度、RPC、公共结构 |
| `python/ray` | Python API 与平台能力 | Core API、dashboard、runtime env、data、train、tune、serve |
| `rllib` | 强化学习框架 | 算法、策略、执行和模型体系 |
| `java` | Java 支持 | Java API 和构建逻辑 |
| `cpp` | C++ API/示例 | C++ 使用入口和示例 |
| `ci` | CI/CD 工程体系 | 构建、测试、发布、lint、镜像自动化 |
| `docker` | 镜像定义 | Ray、Ray-ML、基础镜像 |
| `doc` | 文档与教程 | 用户文档、示例、教程 |
| `bazel` / `BUILD.bazel` / `WORKSPACE` | 构建系统 | 单仓依赖和构建规则 |
| `python/setup.py` | Python 发包入口 | 将 Python 包、Dashboard 资源和 C++ 二进制纳入 wheel |

## 3. 分层架构图

```mermaid
%%{init: {
  "theme": "base",
  "themeVariables": {
    "background": "#fdfcf7",
    "primaryColor": "#e8f1ff",
    "primaryTextColor": "#24384a",
    "primaryBorderColor": "#7aa2d8",
    "lineColor": "#6888aa",
    "secondaryColor": "#eef8ef",
    "tertiaryColor": "#fff4dd",
    "clusterBkg": "#fbfbf5",
    "clusterBorder": "#bcc9d5",
    "fontFamily": "Segoe UI"
  }
}}%%
flowchart TB
    user[开发者 / Driver]

    subgraph app[API 与高层库]
        pyapi[python/ray\nCore API]
        data[ray.data]
        train[ray.train]
        tune[ray.tune]
        serve[ray.serve]
        rllib[RLlib]
        client[Ray Client / Jobs]
        dashboard[Dashboard]
        autoscaler[Autoscaler]
    end

    subgraph bridge[语言桥接层]
        privatepy[ray._private / ray._common]
        rayletpy[_raylet Cython 扩展]
    end

    subgraph control[控制面]
        gcs[GCS\n全局元数据中心]
        raylet[Raylet\n节点调度器]
        sched[Scheduling Policies]
        runtimeenv[RuntimeEnvAgent]
        dashagent[Dashboard Agent]
    end

    subgraph dataplane[数据面]
        coreworker[CoreWorker\n进程内执行内核]
        objmgr[Object Manager]
        plasma[Plasma Object Store]
        pubsub[PubSub / Metrics / Events]
    end

    subgraph node[执行层]
        workers[Python / Java / C++ Workers]
        spill[Spill / Restore / External Storage]
    end

    user --> pyapi
    user --> data
    user --> train
    user --> tune
    user --> serve
    user --> rllib
    user --> client

    data --> pyapi
    train --> pyapi
    tune --> pyapi
    serve --> pyapi
    rllib --> pyapi
    rllib --> train
    client --> pyapi
    pyapi --> privatepy
    privatepy --> rayletpy
    rayletpy --> coreworker

    dashboard --> gcs
    autoscaler --> gcs

    coreworker --> gcs
    coreworker --> raylet
    raylet --> sched
    raylet --> runtimeenv
    raylet --> dashagent
    raylet --> objmgr

    coreworker --> plasma
    objmgr --> plasma
    objmgr --> spill
    gcs --> pubsub
    coreworker --> pubsub

    raylet --> workers
    runtimeenv --> workers
    coreworker --> workers

    classDef blue fill:#e8f1ff,stroke:#7aa2d8,color:#24384a;
    classDef green fill:#eef8ef,stroke:#78ab86,color:#24384a;
    classDef gold fill:#fff4dd,stroke:#d3a54a,color:#24384a;
    classDef pink fill:#fdecef,stroke:#cc8f99,color:#24384a;

    class pyapi,data,train,tune,serve,rllib,client,dashboard,autoscaler blue;
    class privatepy,rayletpy gold;
    class gcs,raylet,sched,runtimeenv,dashagent green;
    class coreworker,objmgr,plasma,pubsub,workers,spill pink;
```

这张图的重点不是画全所有模块，而是说明仓库的主结构：**用户 API -> Python 内部封装 -> C++ runtime -> 节点执行与对象系统 -> 上层平台能力复用底座。**

## 4. 各组件职责与关系

### 4.1 `python/ray`: 对用户暴露统一编程模型

`python/ray/__init__.py` 暴露了最核心的公共 API, 包括：

- `ray.init()`
- `ray.remote()`
- `ray.get()`
- `ray.put()`
- `ray.wait()`
- Actor/ObjectRef/Runtime Context 等抽象

这层的价值不是做真正调度，而是把底层分布式系统包装成 Python 友好的编程接口。用户看到的是任务、Actor、对象这三个一等抽象，而不是 RPC、进程和共享内存细节。

### 4.2 `ray._private` 与 `ray._common`: Python 内部运行时支撑层

这一层是 Python 世界的内部实现区。

- `ray._private.worker.py` 负责 Driver/Worker 生命周期与很多运行时入口逻辑。
- `ray._private.services.py` 负责系统进程和 worker 启动相关逻辑。
- `ray._private.runtime_env` 负责运行时环境的上传、安装和上下文传递。
- `ray._common` 存放多库共享但不属于公开 API 的开发者级接口，避免高层库直接依赖更私有的实现细节。

这说明项目在 Python 层是做过分层治理的：公开 API、内部支撑、共享开发者接口并没有混在一起。

### 4.3 `_raylet`: Python 与 C++ 的关键桥梁

`_raylet` 是整个项目最关键的桥接点之一。它把 Python 中的对象和调用下沉到 C++ 核心运行时。

它负责连接两套世界：

- Python 侧的 `ObjectRef`、`ActorID`、`TaskID`、`ray.get/put/wait/remote`
- C++ 侧的 `CoreWorker`、`Raylet`、`GCS`、对象存储与 RPC

这个设计的好处很明确：

- Python 保持良好用户体验。
- 性能敏感路径放到 C++。
- 为 Java/C++ 等其他语言扩展保留统一运行时基座。

### 4.4 `src/ray/core_worker`: 进程内执行内核

`CoreWorker` 是每个 Driver/Worker 进程内部真正承载分布式语义的核心。

从目录和头文件依赖看，它负责的事情非常多：

- 任务提交
- 任务执行接收
- Actor 创建与管理
- 依赖解析
- 对象引用计数
- 本地内存对象与 Plasma 对象访问
- 与 GCS、Raylet 的客户端通信
- 对象恢复、future 解析、事件上报

它的定位可以概括为：**语言无关的进程内 runtime kernel**。

也就是说，Python 用户虽然以为自己在“调用一个 Python API”, 但真正的分布式执行语义是由 CoreWorker 完成的。

### 4.5 `src/ray/gcs`: 全局控制面中心

GCS 负责维护整个集群的重要全局状态。不是所有数据都在这里，但重要元数据和协调逻辑都要经过它。

从 `BUILD.bazel` 可以看到其内部按职责进一步拆分为多个 manager/handler:

- `gcs_node_manager`: 节点注册与节点状态
- `gcs_resource_manager`: 全局资源视图
- `gcs_job_manager`: Job 元数据
- `gcs_worker_manager`: Worker 相关状态
- `gcs_task_manager`: 任务事件与状态
- `gcs_kv_manager`: 内部 KV
- `gcs_runtime_env_handler`: runtime env 相关状态
- `gcs_pubsub_handler`: 发布订阅

因此 GCS 的角色更适合定义为：**全局元数据协调中心**，而不是执行器。

### 4.6 `src/ray/raylet`: 节点级调度与 Worker 生命周期中心

Raylet 是每个节点上的核心守护进程。它不是简单的 task runner, 而是节点级控制核心。

主要职责包括：

- 维护本节点资源状态
- 接收任务租约/调度请求
- 结合调度策略决定本地执行还是跨节点分发
- 管理 Worker Pool
- 跟踪本地对象可用性和对象管理联动
- 与 RuntimeEnvAgent、Dashboard Agent 等节点配套组件协同

从目录结构看，其内部主要分成：

- `node_manager.*`: 节点主控逻辑
- `worker_pool.*`: Worker 启动、复用、回收
- `local_object_manager.*`: 本地对象管理
- `scheduling/*`: 调度相关核心逻辑
- `runtime_env_agent_client.*`: 与 runtime env agent 通信
- `placement_group_resource_manager.*`: Placement Group 资源管理

所以 Raylet 在架构中的角色是：**节点控制面 + 节点调度器 + worker 生命周期管理器。**

### 4.7 `src/ray/raylet/scheduling`: 可扩展调度层

调度模块没有被写死在一个类里，而是按资源与策略分层设计。

能看到的核心模块包括：

- `cluster_resource_scheduler`
- `cluster_resource_manager`
- `local_resource_manager`
- `cluster_lease_manager`
- `local_lease_manager`
- `policy/*`: `hybrid`、`spread`、`random`、`node_affinity`、`bundle` 等策略

这说明 Ray 的调度目标不是“能分发任务就行”，而是要兼顾：

- 资源感知
- 数据本地性
- Actor/Task 差异化
- Placement Group
- 节点标签、亲和性、扩展策略

这也是它能支撑多类 AI 工作负载的关键原因。

### 4.8 `src/ray/object_manager` 与 `plasma`: 数据面核心

对象系统是 Ray 区别于很多普通任务框架的核心优势之一。

#### Object Manager

负责跨节点对象发现和传输，包含：

- `pull_manager`: 何时从哪里拉对象
- `push_manager`: 何时向哪里推对象
- `object_directory`: 对象位置信息查询
- `ownership_object_directory`: 结合 owner 语义做对象定位
- `object_buffer_pool`: 传输缓存管理

#### Plasma Object Store

这是共享内存对象存储，负责在节点本地高效保存不可变对象，支持：

- 多 worker 共享访问
- 大对象高效读取
- 节点级缓存
- 与 spill/restore 联动

这里体现的是典型的数据面设计：**对象元数据与对象数据分离，控制面与数据面解耦。**

### 4.9 Runtime Environment: 运行时依赖交付系统

仓内已有 `python/ray/runtime_env/ARCHITECTURE.md` 给出很清楚的设计：

- 每个节点有 `RuntimeEnvAgent`
- 它与 Raylet fate-share
- Runtime env 通过插件体系实现，如 `working_dir`、`pip` 等
- Raylet 的 `worker_pool` 会按 runtime env hash 复用或新建 worker

这部分非常重要，因为 Ray 不是只负责“把代码调度出去”，而是负责“把带依赖的执行环境正确交付到目标节点”。

### 4.10 Dashboard: 观测与控制的统一入口

`python/ray/dashboard/modules` 可以看到它不是单纯前端，而是模块化状态与控制系统。

主要模块有：

- `job`
- `state`
- `node`
- `metrics`
- `log`
- `serve`
- `data`
- `train`

因此 Dashboard 在项目中的角色有两层：

- 对用户提供状态、日志、指标、作业和服务可视化入口
- 对内部模块提供统一的状态聚合层

### 4.11 上层库如何建立在 Core 之上

这些高层库并不是独立调度系统，而是复用 Core 抽象的领域框架。

#### `ray.data`

面向分布式数据处理，核心抽象包括 Dataset、Block、Datasource、Iterator 等，本质上是把数据处理编排成可在 Ray 上执行的分布式算子图。

#### `ray.train`

面向分布式训练编排，抽象出 Trainer、Checkpoint、Session、Backend 等能力，用统一接口适配不同训练框架。

#### `ray.tune`

面向实验管理和超参搜索，把多个 trial 映射为可调度的 Ray 工作负载，再叠加搜索算法、调度器和结果管理。

#### `ray.serve`

面向在线推理和服务编排，底层依赖 Actor/Task, 上层抽象为 Deployment、Handle、Router、Autoscaling Policy。

#### `rllib`

面向强化学习训练系统，从目录上就能看到它包含 `algorithms`、`policy`、`env`、`evaluation`、`execution`、`models` 等完整体系，不是单纯算法集合。

这些库共享的底层前提非常一致：**上层做领域编排，底层统一复用 Task/Actor/Object、调度、对象系统和资源模型。**

## 5. 关键链路分析

### 5.1 普通任务执行链路

当用户定义 `@ray.remote` 并执行 `.remote()` 时，主链路大致是：

1. Python API 将函数、参数、资源需求、runtime env 等封装成任务语义。
2. `_raylet` 把调用下沉到 C++ `CoreWorker`。
3. `CoreWorker` 做依赖解析，必要时把参数放进对象系统。
4. `CoreWorker` 向本地 `Raylet` 提交任务或申请租约。
5. `Raylet` 根据资源状态和调度策略决定本地执行还是分发到其他节点。
6. 目标节点 `Raylet` 通过 `WorkerPool` 选择可复用 worker 或启动新 worker。
7. 若指定了特殊 `runtime_env`, 先由 `RuntimeEnvAgent` 准备环境。
8. Worker 内部 `CoreWorker` 接收任务并执行。
9. 返回值进入对象系统，返回 `ObjectRef` 给调用端。
10. 调用端 `ray.get()` 时通过 owner、对象目录和对象传输链路获取数据。

### 5.2 Actor 链路

Actor 相比普通 Task 的核心差异是：**有状态、长生命周期、需要句柄与方法调用语义。**

相关逻辑主要落在：

- `core_worker/actor_management`
- `core_worker/task_submission`
- `core_worker/task_execution`

可以看到它有专门的 actor 提交器、执行队列、并发组管理和句柄管理。这说明 Ray 把 Actor 当成一等公民，而不是用普通任务加状态模拟。

### 5.3 对象生命周期链路

对象系统贯穿整个架构：

- 对象由任务返回值或 `ray.put()` 产生。
- 对象本体存在本地内存或 Plasma Store。
- `ReferenceCounter` 跟踪对象引用和生命周期。
- owner 语义决定对象丢失、恢复和清理的一部分行为。
- 远端节点需要对象时，通过 `ObjectManager` 拉取和传输。

仓内的 ID 设计文档也说明了 `ObjectID` 与 `TaskID` 的绑定关系，这是一种很典型的“对象由任务生产并继承生产者语义”的设计。

### 5.4 Runtime Environment 链路

当任务或 Actor 指定 `working_dir`、`pip`、`py_modules` 等 runtime env 时：

1. Python 侧上传工件或引用描述。
2. 工件信息进入 GCS/Internal KV。
3. 目标节点的 Raylet 请求本机 `RuntimeEnvAgent` 创建环境。
4. Agent 通过插件安装依赖、下载文件、生成 `RuntimeEnvContext`。
5. Worker 启动时读取该上下文，设置环境变量和启动命令。
6. `WorkerPool` 按 runtime env hash 复用环境一致的 worker。

这条链路说明 Ray 把“依赖环境交付”也作为核心 runtime 问题来解决，而不是交给用户手工维护。

## 6. 整个项目的设计思路

### 6.1 统一抽象优先

整个仓库都围绕三种底层原语设计：

- Task
- Actor
- Object

上层所有库都尽量映射回这三种语义。这样带来的最大好处是复用统一调度、资源模型、容错机制和对象系统。

### 6.2 控制面与数据面分离

这是 Ray 的关键设计点之一。

- 控制面：GCS、Raylet、调度、状态同步、runtime env 管理
- 数据面：Worker 执行、Object Store、Object Manager、对象传输

这样元数据协调不会和真实数据传输混在一起，有利于扩展性和性能。

### 6.3 节点级自治 + 全局协调

Ray 并没有把一切都堆到单一全局 master 上。

- GCS 维护全局状态
- Raylet 管理节点本地资源与 worker
- CoreWorker 在进程内承担大量语义和对象管理逻辑

这种架构比强中心化调度更容易扩展，也更适合高并发细粒度任务。

### 6.4 多语言 runtime 在 C++, 生态和产品能力在 Python

这是一个很现实的工程权衡：

- C++ 负责性能敏感、跨语言、稳定边界的 runtime 层
- Python 负责用户体验、AI 生态适配和高层框架快速迭代

所以这个仓库会同时存在非常厚的 C++ runtime 和大量 Python 产品代码。

### 6.5 单仓协同演进

Ray 选择单仓而不是把 Core、Serve、Tune、Train、Dashboard、Docs、CI 完全拆散，原因很明显：

- 协议变化可同步演进
- 跨层重构更容易
- 版本一致性更强
- 上层库能紧贴底层新能力

代价是仓库很大、构建很重、理解门槛高，但对于强耦合平台型系统，这通常是合理取舍。

### 6.6 面向平台而不是单点功能

这个仓库的目标不是只做任务调度，也不是只做在线推理，而是提供完整分布式应用平台能力：

- 计算执行
- 数据处理
- 训练编排
- 超参搜索
- 推理服务化
- 可观测性
- 运行时环境交付
- 集群扩缩容

因此它的代码组织天然会比单一框架更宽、更深。

## 7. 这个架构的优点与代价

### 7.1 优点

- 统一编程模型，用户心智比较一致。
- 上层库共享同一底座，复用率高。
- C++ Core + Python API 同时兼顾性能与开发效率。
- Runtime Env、Dashboard、Autoscaler 让它更像生产平台而不是实验框架。
- 单仓让协议、测试、文档和发布保持一致。

### 7.2 代价

- 新人理解成本高。
- Python 到 C++ 的跨层调试难度大。
- 问题定位往往需要同时理解 GCS、Raylet、CoreWorker、Object Store 和高层库。
- 构建与 CI 复杂度很高。
- 抽象偏通用，局部实现不如垂直专用系统简单。

## 8. 面试官可能关心的问题与参考回答

### 问题 1: Ray 的核心抽象是什么，为什么这样设计？

**参考回答：**

Ray 的核心抽象是 `Task`、`Actor`、`Object`。Task 负责无状态计算，Actor 负责有状态长生命周期执行单元，Object 负责不可变分布式数据。这样设计可以让 Data、Train、Tune、Serve、RLlib 等高层库都复用同一套运行时原语，而不是为每个领域单独设计调度器和对象语义。

### 问题 2: `GCS`、`Raylet`、`CoreWorker` 三者分别负责什么？

**参考回答：**

- `GCS` 是全局元数据和协调中心。
- `Raylet` 是节点级调度器和 worker 生命周期管理器。
- `CoreWorker` 是进程内执行内核，处理任务提交、依赖解析、对象引用管理和任务执行。

可以把它们理解成全局控制面、节点控制面、进程内执行层三个层次。

### 问题 3: 为什么底层运行时要用 C++, 但上层库大多在 Python？

**参考回答：**

底层 runtime 需要高性能、跨语言和稳定边界，适合用 C++；上层 AI/数据生态主要在 Python, 而且需要快速迭代和适配第三方框架，所以高层库放在 Python 更合理。这是性能与生态的工程平衡。

### 问题 4: Ray 的控制面和数据面是怎么划分的？

**参考回答：**

控制面主要是 GCS、Raylet、调度策略、状态同步和 runtime env 管理；数据面主要是 Worker 执行、Object Store、Object Manager 和对象传输。对象的元数据和位置由控制面或 owner 管理，而对象本体由对象存储和传输层负责。

### 问题 5: Task 和 Actor 在底层实现上的关键差别是什么？

**参考回答：**

Task 是无状态、一次性、可重试的工作单元；Actor 是有状态、长生命周期的实例，需要句柄管理、方法调用路由、顺序或并发控制。Ray 在 `core_worker` 中专门为 Actor 设计了 actor management、提交队列和执行队列，而不是把它当普通任务的语法糖。

### 问题 6: 为什么对象引用计数和 owner 语义在 Ray 中很重要？

**参考回答：**

因为这是分布式对象系统，不是单机内存。系统必须知道对象是否仍被远端任务、Actor 或 Driver 引用，什么时候可以释放，丢失时该如何恢复或报错。引用计数和 owner 语义把对象生命周期从进程内 GC 扩展成了分布式生命周期管理。

### 问题 7: Runtime Environment 解决了什么平台问题？

**参考回答：**

它解决的是“任务被调度到目标节点后，依赖是否真的可运行”的问题。没有 runtime env, 调度成功不代表执行成功。Ray 通过 RuntimeEnvAgent、插件安装、缓存和环境哈希复用机制，把依赖交付纳入 runtime 的核心能力。

### 问题 8: 为什么说 Ray 是平台型架构，而不只是一个计算框架？

**参考回答：**

因为它不仅提供分布式执行，还覆盖数据处理、训练、调参、服务化、状态可视化、作业提交、环境管理和集群扩缩容。它试图提供完整的分布式 AI 应用底座，而不是单点功能工具。

### 问题 9: 单仓架构对 Ray 这样的项目有什么好处和问题？

**参考回答：**

好处是接口和协议可以同步演进，跨层改动容易做，版本一致性强。问题是仓库规模大、CI 复杂、理解门槛高。对这种平台型强耦合系统来说，单仓通常比多仓更容易保证演进一致性。

### 问题 10: 如果只让你讲三点 Ray 的架构亮点，你会讲什么？

**参考回答：**

第一，Task/Actor/Object 三个核心抽象统一了全栈语义。第二，控制面与数据面清晰分离，兼顾扩展性和性能。第三，底层 runtime、环境管理、可观测性与上层 AI 框架放在同一平台语义下，形成了真正的平台能力而不是多个散系统拼接。

## 9. 用 1 分钟讲清这个项目

可以这样概括：

> Ray 这个仓库本质上是一个统一的分布式 AI 计算平台。底层用 C++ 实现高性能 runtime, 包括 GCS、Raylet、CoreWorker、对象存储和调度系统；Python 层暴露 Task、Actor、Object 三个核心抽象；再在统一基座上扩展出 Data、Train、Tune、Serve、RLlib 等上层能力。它的关键设计点是统一编程模型、控制面和数据面分离、节点级自治加全局协调，以及把运行环境、可观测性和扩缩容都纳入同一个平台语义。

## 10. 建议继续深入阅读的源码入口

如果后续还要继续深挖实现，建议按下面顺序读：

1. `python/ray/__init__.py`
2. `python/ray/_private/worker.py`
3. `python/ray/_raylet.pyx`
4. `src/ray/core_worker/core_worker.h`
5. `src/ray/core_worker/task_submission/*`
6. `src/ray/core_worker/task_execution/*`
7. `src/ray/raylet/node_manager.cc`
8. `src/ray/raylet/worker_pool.cc`
9. `src/ray/raylet/scheduling/*`
10. `src/ray/gcs/*`
11. `src/ray/object_manager/*`
12. `python/ray/runtime_env/ARCHITECTURE.md`
13. `python/ray/dashboard/modules/*`

这样更容易从全局建立心智模型，而不是陷入某个局部模块。
