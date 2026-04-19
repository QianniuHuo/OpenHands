# OpenHands 架构深度解析

> **版本说明**: 本文档同时分析 **V0 Legacy**（当前仓库代码，已标记为废弃，将于 2026 年 4 月移除）和 **V1 SDK**（新一代架构）

**目标读者**: 希望深入理解 OpenHands 核心设计思路的开发者

**研究范围**:
1. EventStream 与消息系统
2. Agent Main Loop 实现
3. Agent 基类与具体实现

---

# 第一部分：V0 Legacy 架构分析

## ⚠️ 重要提示

V0 Legacy 代码（当前仓库中的 `openhands/` 目录）已被标记为废弃：

> *"LEGACY V0 CODE - Deprecated since version 1.0.0, scheduled for removal April 1, 2026"*

**V1 替换方案**:
- V1 agentic core (SDK): https://github.com/OpenHands/software-agent-sdk
- V1 application server: `openhands/app_server/`

---

## 1. EventStream 与消息系统

### 1.1 核心文件位置

```
openhands/
├── core/
│   ├── message.py          # Message 类定义
│   └── schema/             # 枚举和类型定义
│       ├── __init__.py
│       ├── action.py      # ActionType 枚举
│       ├── agent.py       # AgentState 枚举
│       ├── observation.py # ObservationType 枚举
│       └── exit_reason.py
└── events/
    ├── stream.py          # EventStream 实现
    ├── event.py           # Event 基类
    ├── event_store.py     # 事件持久化
    └── ...
```

### 1.2 EventStream 架构

**文件**: `openhands/events/stream.py`

EventStream 是整个事件驱动系统的核心，采用 **发布-订阅模式**：

```python
class EventStream(EventStore):
    # 订阅者字典: subscriber_id -> {callback_id -> callback}
    _subscribers: dict[str, dict[str, Callable]]
    
    # 事件队列
    _queue: queue.Queue[Event]
    _queue_thread: threading.Thread  # 后台处理线程
```

**核心机制**:

| 方法 | 功能 |
|------|------|
| `subscribe(subscriber_id, callback, callback_id)` | 注册订阅者 |
| `unsubscribe(subscriber_id, callback_id)` | 取消订阅 |
| `add_event(event, source)` | 添加事件到流中 |
| `_process_queue()` | 异步处理队列中的事件 |

**订阅者类型** (`EventStreamSubscriber`):
```python
class EventStreamSubscriber(str, Enum):
    AGENT_CONTROLLER = 'agent_controller'
    RESOLVER = 'openhands_resolver'
    SERVER = 'server'
    RUNTIME = 'runtime'
    MEMORY = 'memory'
    MAIN = 'main'
    TEST = 'test'
```

**关键设计 - 线程安全**:
- 使用 `threading.Lock` 保护共享状态
- 每个订阅者有独立的 `ThreadPoolExecutor` 和 `asyncio.AbstractEventLoop`
- 事件通过队列异步分发给所有订阅者

### 1.3 EventStore 持久化

**文件**: `openhands/events/event_store.py`

EventStore 负责事件的持久化存储：

```python
@dataclass
class EventStore(EventStoreABC):
    sid: str
    file_store: FileStore
    user_id: str | None
    cache_size: int = 25  # 每页 25 个事件
```

**存储结构**:
- 单事件文件: `{conversation_dir}/{event_id}.json`
- 缓存页: `{conversation_dir}/event_cache/{start}-{end}.json`

**事件查询**:
```python
def search_events(
    self,
    start_id: int = 0,
    end_id: int | None = None,
    reverse: bool = False,
    filter: EventFilter | None = None,
    limit: int | None = None,
) -> Iterable[Event]
```

### 1.4 Event 基类

**文件**: `openhands/events/event.py`

```python
@dataclass
class Event:
    INVALID_ID = -1
    
    # 属性通过 @property 访问私有字段
    id: int              # 事件唯一标识
    timestamp: str       # ISO 格式时间戳
    source: EventSource  # 来源 (agent/user/environment)
    cause: int | None    # 关联的父事件 ID
    
    # 可选元数据
    llm_metrics: Metrics | None           # LLM 调用成本
    tool_call_metadata: ToolCallMetadata | None  # 工具调用信息
    response_id: str | None               # LLM 响应 ID
```

**EventSource 枚举**:
```python
class EventSource(str, Enum):
    AGENT = 'agent'
    USER = 'user'
    ENVIRONMENT = 'environment'
```

### 1.5 Message 类 (LLM 消息)

**文件**: `openhands/core/message.py`

Message 类处理 LLM API 的消息格式化和序列化：

```python
class Message(BaseModel):
    role: Literal['user', 'system', 'assistant', 'tool']
    content: list[TextContent | ImageContent]
    cache_enabled: bool = False
    vision_enabled: bool = False
    function_calling_enabled: bool = False
    
    # 工具调用
    tool_calls: list[ChatCompletionMessageToolCall] | None = None
    tool_call_id: str | None = None
    name: str | None = None
```

**序列化策略**:
- `_string_serializer()`: 用于不支持列表内容的提供商
- `_list_serializer()`: 用于支持 vision/prompt caching/tool calls 的新 API

### 1.6 Schema 枚举

**文件**: `openhands/core/schema/`

| 文件 | 枚举 | 用途 |
|------|------|------|
| `action.py` | `ActionType` | 定义所有 action 类型 (MESSAGE, READ, WRITE, EDIT, RUN, DELEGATE 等) |
| `observation.py` | `ObservationType` | 定义所有 observation 类型 |
| `agent.py` | `AgentState` | agent 状态机 (LOADING, RUNNING, PAUSED, STOPPED, FINISHED, ERROR 等) |
| `exit_reason.py` | (未读取) | 退出原因定义 |

---

## 2. Agent Main Loop 实现

### 2.1 核心文件位置

```
openhands/controller/
├── agent_controller.py   # AgentController 主控制器
└── state/
    ├── state.py          # State 类
    └── state_tracker.py  # StateTracker
```

### 2.2 AgentController 架构

**文件**: `openhands/controller/agent_controller.py`

AgentController 是 V0 的核心调度器：

```python
class AgentController:
    id: str
    agent: Agent
    max_iterations: int
    event_stream: EventStream
    state: State
    
    # 委托机制 (子代理)
    parent: 'AgentController | None' = None
    delegate: 'AgentController | None' = None
    
    # 待处理 action
    _pending_action_info: tuple[Action, float] | None = None
```

**初始化流程** (`__init__`):
```python
def __init__(self, agent, event_stream, ...):
    # 1. 设置基本属性
    self.id = sid or event_stream.sid
    self.event_stream = event_stream
    
    # 2. 订阅事件流
    if not self.is_delegate:
        self.event_stream.subscribe(
            EventStreamSubscriber.AGENT_CONTROLLER, 
            self.on_event, 
            self.id
        )
    
    # 3. 初始化状态跟踪器
    self.state_tracker = StateTracker(sid, file_store, user_id)
    
    # 4. 设置初始状态
    self.set_initial_state(...)
    
    # 5. 添加系统消息
    self._add_system_message()
```

### 2.3 Main Loop - step() 方法

**核心方法** (`_step`):

```python
async def _step(self) -> None:
    """执行单个 step"""
    
    # 1. 状态检查
    if self.get_agent_state() != AgentState.RUNNING:
        return
    
    if self._pending_action:
        return  # 等待上一个 action 完成
    
    # 2. 预算和迭代检查
    self.state_tracker.sync_budget_flag_with_metrics()
    if self._is_stuck():
        await self._react_to_exception(
            AgentStuckInLoopError('Agent got stuck in a loop')
        )
        return
    
    # 3. 执行控制限制
    self.state_tracker.run_control_flags()
    
    # 4. 调用 agent.step() 获取 action
    action: Action = self.agent.step(self.state)
    
    # 5. 处理 action
    if action.runnable:
        if self.state.confirmation_mode:
            # 安全风险分析
            await self._handle_security_analyzer(action)
            # 等待用户确认
            if security_risk == ActionSecurityRisk.HIGH:
                self._pending_action = action
                await self.set_agent_state_to(
                    AgentState.AWAITING_USER_CONFIRMATION
                )
                return
    
    # 6. 发布 action 到事件流
    self.event_stream.add_event(action, action._source)
```

### 2.4 事件处理 - on_event()

```python
def on_event(self, event: Event) -> None:
    """事件流回调"""
    
    # 1. 委托处理
    if self.delegate is not None:
        delegate_state = self.delegate.get_agent_state()
        if delegate_state not in (FINISHED, ERROR, REJECTED):
            # 转发事件给 delegate
            self.delegate._on_event(event)
            return
        else:
            self.end_delegate()
    
    # 2. 处理当前事件
    asyncio.get_event_loop().run_until_complete(self._on_event(event))
    
    # 3. 决定是否需要 step
    should_step = self.should_step(event)
    if should_step:
        await self._step_with_exception_handling()
```

### 2.5 should_step() 决策逻辑

```python
def should_step(self, event: Event) -> bool:
    """判断是否需要触发 agent step"""
    
    # MessageAction from user -> 需要 step
    if isinstance(event, MessageAction) and event.source == EventSource.USER:
        return True
    
    # AgentDelegateAction -> 需要 step
    if isinstance(event, AgentDelegateAction):
        return True
    
    # CondensationAction -> 需要 step
    if isinstance(event, CondensationAction):
        return True
    
    # Observation (except NullObservation with cause=0) -> 需要 step
    if isinstance(event, Observation):
        if isinstance(event, NullObservation) and event.cause is not None:
            return True
        if isinstance(event, (AgentStateChangedObservation, NullObservation)):
            return False
        return True
    
    return False
```

### 2.6 状态机 - AgentState

```python
class AgentState(str, Enum):
    LOADING = 'loading'                    # 加载中
    RUNNING = 'running'                    # 运行中
    AWAITING_USER_INPUT = 'awaiting_user_input'  # 等待用户输入
    PAUSED = 'paused'                      # 暂停
    STOPPED = 'stopped'                    # 停止
    FINISHED = 'finished'                  # 完成
    REJECTED = 'rejected'                  # 拒绝
    ERROR = 'error'                        # 错误
    AWAITING_USER_CONFIRMATION = 'awaiting_user_confirmation'  # 等待确认
    USER_CONFIRMED = 'user_confirmed'       # 用户已确认
    USER_REJECTED = 'user_rejected'        # 用户已拒绝
    RATE_LIMITED = 'rate_limited'          # 速率限制
```

### 2.7 委托机制 (Delegate)

```python
async def start_delegate(self, action: AgentDelegateAction) -> None:
    """启动子代理"""
    agent_cls: type[Agent] = Agent.get_cls(action.agent)
    delegate_agent = agent_cls(config=agent_config, llm_registry=...)
    
    # 创建子代理状态
    state = State(
        session_id=self.id.removesuffix('-delegate'),
        delegate_level=self.state.delegate_level + 1,
        start_id=self.event_stream.get_latest_event_id() + 1,
        ...
    )
    
    # 创建子代理控制器
    self.delegate = AgentController(
        sid=self.id + '-delegate',
        agent=delegate_agent,
        event_stream=self.event_stream,
        is_delegate=True,
        ...
    )

def end_delegate(self) -> None:
    """结束子代理"""
    # 1. 关闭 delegate
    asyncio.get_event_loop().run_until_complete(self.delegate.close())
    
    # 2. 发布 delegate 结果 observation
    obs = AgentDelegateObservation(outputs=delegate_outputs, content=...)
    self.event_stream.add_event(obs, EventSource.AGENT)
    
    # 3. 清除 delegate 引用
    self.delegate = None
```

---

## 3. Agent 基类与实现

### 3.1 核心文件位置

```
openhands/
├── controller/
│   └── agent.py          # Agent 抽象基类
└── agenthub/
    ├── __init__.py
    ├── codeact_agent/     # CodeActAgent 实现
    ├── browsing_agent/
    ├── dummy_agent/
    ├── loc_agent/
    ├── readonly_agent/
    └── visualbrowsing_agent/
```

### 3.2 Agent 抽象基类

**文件**: `openhands/controller/agent.py`

```python
class Agent(ABC):
    _registry: dict[str, type['Agent']] = {}  # 类注册表
    sandbox_plugins: list[PluginRequirement] = []
    config_model: type[AgentConfig] = AgentConfig
    
    def __init__(self, config: AgentConfig, llm_registry: LLMRegistry):
        self.llm = llm_registry.get_llm_from_agent_config('agent', config)
        self.llm_registry = llm_registry
        self.config = config
        self._complete = False
        self._prompt_manager: 'PromptManager' | None = None
        self.mcp_tools: dict[str, ChatCompletionToolParam] = {}
        self.tools: list = []
    
    @abstractmethod
    def step(self, state: 'State') -> 'Action':
        """执行单个 step，必须由子类实现"""
        pass
    
    @classmethod
    def register(cls, name: str, agent_cls: type['Agent']) -> None:
        """注册 agent 类"""
        cls._registry[name] = agent_cls
    
    @classmethod
    def get_cls(cls, name: str) -> type['Agent']:
        """获取注册的 agent 类"""
        return cls._registry[name]
```

**注册表模式**:
```python
# 在 agenthub/xxx_agent/__init__.py 中
Agent.register('CodeActAgent', CodeActAgent)
```

### 3.3 CodeActAgent 实现

**文件**: `openhands/agenthub/codeact_agent/codeact_agent.py`

CodeActAgent 实现了 **CodeAct 理念**（[paper](https://arxiv.org/abs/2402.01030)）：

> *Consolidates LLM agents' **act**ions into a unified **code** action space*

**核心特性**:
1. **统一代码动作空间**: 所有 action 都通过执行代码完成
2. **对话与执行混合**: 可以对话，也可以执行代码
3. **支持 bash 和 Python**: 通过 bash 命令和 IPython 执行

**工具列表**:
```python
def _get_tools(self) -> list['ChatCompletionToolParam']:
    tools = []
    if self.config.enable_cmd:
        tools.append(create_cmd_run_tool(...))       # Bash 命令
    if self.config.enable_think:
        tools.append(ThinkTool)                      # 思考工具
    if self.config.enable_finish:
        tools.append(FinishTool)                     # 完成工具
    if self.config.enable_condensation_request:
        tools.append(CondensationRequestTool)        # 压缩请求
    if self.config.enable_browsing:
        tools.append(BrowserTool)                    # 浏览器
    if self.config.enable_jupyter:
        tools.append(IPythonTool)                    # IPython
    if self.config.enable_llm_editor:
        tools.append(LLMBasedFileEditTool)          # LLM 编辑
    elif self.config.enable_editor:
        tools.append(create_str_replace_editor_tool(...))  # 字符串替换编辑
    return tools
```

**step() 实现**:
```python
def step(self, state: State) -> 'Action':
    # 1. 处理待处理 action
    if self.pending_actions:
        return self.pending_actions.popleft()
    
    # 2. 退出检查
    if latest_user_message.content.strip() == '/exit':
        return AgentFinishAction()
    
    # 3. 压缩历史
    condensed_history, forgotten_event_ids = self._condense_history(state)
    
    # 4. 构建消息
    messages = self._get_messages(
        condensed_history, initial_user_message, forgotten_event_ids
    )
    
    # 5. 调用 LLM
    response = self.llm.completion(
        messages=messages,
        tools=self.tools,
        extra_body={...}
    )
    
    # 6. 转换响应为 actions
    actions = self.response_to_actions(response)
    for action in actions:
        self.pending_actions.append(action)
    
    return self.pending_actions.popleft()
```

**历史压缩 (Condenser)**:
```python
self.condenser = Condenser.from_config(self.config.condenser, llm_registry)

match self.condenser.condensed_history(state):
    case View(events=events, forgotten_event_ids=forgotten_ids):
        condensed_history = events
    case Condensation(action=condensation_action):
        return condensation_action  # 返回压缩 action
```

### 3.4 其他 Agent 类型

| Agent | 用途 |
|-------|------|
| `CodeActAgent` | 主要实现，代码动作为主 |
| `BrowsingAgent` | 专注于网页浏览 |
| `DummyAgent` | 测试用虚拟 agent |
| `LocAgent` | 可能是本地化相关 |
| `ReadonlyAgent` | 只读操作 agent |
| `VisualBrowsingAgent` | 可视化浏览 agent |

---

# 第二部分：V1 SDK 架构

## 概述

V1 SDK 采用全新的模块化架构，分为四个包：

| 包 | 用途 |
|---|---|
| `openhands.sdk` | 核心框架（始终需要） |
| `openhands.tools` | 预建工具（可选） |
| `openhands.workspace` | 工作空间实现（可选） |
| `openhands.agent_server` | API 服务器（可选） |

**文档**: https://docs.openhands.dev/sdk/arch/overview

## V1 核心组件

### 导出结构 (`openhands/sdk/__init__.py`)

```python
from openhands.sdk.agent import Agent, AgentBase
from openhands.sdk.conversation import (
    BaseConversation,
    Conversation,
    LocalConversation,
    RemoteConversation,
)
from openhands.sdk.llm import LLM, LLMRegistry, Message
from openhands.sdk.tool import Tool, Action, Observation
from openhands.sdk.event import Event
from openhands.sdk.workspace import Workspace, LocalWorkspace, RemoteWorkspace
```

### V1 Agent vs V0 Agent

| 特性 | V0 Legacy | V1 SDK |
|------|-----------|--------|
| 基类 | `Agent` (ABC) | `AgentBase` + `Agent` |
| 状态管理 | `State` + `StateTracker` | `Conversation` |
| 事件流 | `EventStream` | `Event` 系统 |
| 工具调用 | Action/Observation | Action/Observation (统一) |
| 部署模式 | 仅本地 | 本地/Docker/远程 |

### V1 对比 V0 的改进

1. **无状态设计**: V1 组件是无状态的，通过 Conversation 管理状态
2. **类型安全**: 更多使用 Pydantic 模型
3. **部署灵活**: 支持 LocalWorkspace、DockerWorkspace、RemoteAPIWorkspace
4. **模块化**: 清晰的包分离

---

# 第三部分：快速参考

## 代码位置速查

### V0 Legacy

| 功能 | 文件 |
|------|------|
| EventStream | `openhands/events/stream.py` |
| EventStore | `openhands/events/event_store.py` |
| Event 基类 | `openhands/events/event.py` |
| Message 类 | `openhands/core/message.py` |
| ActionType | `openhands/core/schema/action.py` |
| AgentState | `openhands/core/schema/agent.py` |
| AgentController | `openhands/controller/agent_controller.py` |
| Agent 基类 | `openhands/controller/agent.py` |
| CodeActAgent | `openhands/agenthub/codeact_agent/codeact_agent.py` |

### V1 SDK

| 功能 | 位置 |
|------|------|
| 架构文档 | https://docs.openhands.dev/sdk/arch/overview |
| 核心包 | `openhands-sdk/openhands/sdk/` |
| 工具包 | `openhands-tools/openhands/tools/` |
| 工作空间 | `openhands-workspace/openhands/workspace/` |
| Agent Server | `openhands-agent-server/openhands/agent_server/` |

---

# 附录：关键设计模式

## 1. 发布-订阅模式

EventStream 使用发布-订阅实现组件解耦：

```python
# 订阅
event_stream.subscribe(
    EventStreamSubscriber.AGENT_CONTROLLER,
    self.on_event,
    self.id
)

# 发布
event_stream.add_event(action, EventSource.AGENT)
```

## 2. 注册表模式

Agent 类使用注册表存储不同实现：

```python
# 注册
Agent.register('CodeActAgent', CodeActAgent)

# 获取
agent_cls = Agent.get_cls('CodeActAgent')
```

## 3. 状态机模式

AgentState 定义了完整的状态转换：

```
LOADING → RUNNING ↔ AWAITING_USER_INPUT
                ↔ PAUSED → RUNNING
                ↔ AWAITING_USER_CONFIRMATION
                → FINISHED / REJECTED / ERROR
                → STOPPED
```

## 4. 委托模式

主代理可以委托子代理处理子任务：

```
User → Main Agent → Delegate Agent
                 ↘ (结果通过 EventStream 返回)
```

---

*文档生成时间: 2026-04-18*
*参考版本: V0 Legacy (Legacy-V0 tag) vs V1 SDK (v1.17.0)*
