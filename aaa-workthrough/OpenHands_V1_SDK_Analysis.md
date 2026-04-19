# OpenHands V1 SDK 架构深度解析

> **补充文档**：本文档对 V0 Legacy 和 V1 SDK 进行深入对比分析

**研究目标**:
1. EventStream / Event 系统
2. Agent Main Loop 实现
3. Agent 基类与具体实现

---

# 第一部分：V1 SDK 架构概览

## 1.1 V1 vs V0 核心差异

| 维度 | V0 Legacy | V1 SDK |
|------|-----------|--------|
| **状态管理** | `State` + `StateTracker` | `ConversationState` + `LocalConversation` |
| **事件系统** | `EventStream` (发布-订阅) | `Event` 基类 + `EventLog` |
| **Agent 基类** | `Agent` (ABC) | `AgentBase` + `Agent` |
| **执行模型** | Controller 驱动 | Conversation 驱动 |
| **工具系统** | Action/Observation 分离 | `ToolDefinition` + `Action`/`Observation` |
| **部署模式** | 仅本地 | 本地 / Docker / 远程 |

## 1.2 V1 SDK 包结构

```
openhands-sdk/
└── openhands/sdk/
    ├── agent/           # Agent 基类与实现
    │   ├── base.py      # AgentBase 抽象基类
    │   ├── agent.py     # Agent 主实现
    │   └── acp_agent.py # ACP 代理
    ├── conversation/     # 会话管理
    │   ├── base.py      # BaseConversation 抽象
    │   ├── impl/
    │   │   ├── local_conversation.py   # 本地会话
    │   │   └── remote_conversation.py  # 远程会话
    │   └── state.py    # ConversationState
    ├── event/           # 事件系统
    │   ├── base.py      # Event, LLMConvertibleEvent
    │   └── llm_convertible/  # 可转换为 LLM 消息的事件
    ├── tool/            # 工具系统
    │   ├── schema.py    # Action, Observation
    │   └── tool.py      # ToolDefinition, ExecutableTool
    └── ...
```

---

# 第二部分：V1 Event 系统详解

## 2.1 V0 EventStream vs V1 Event

### V0 Legacy - EventStream

**文件**: `openhands/events/stream.py`

```python
class EventStream(EventStore):
    _subscribers: dict[str, dict[str, Callable]]  # 发布-订阅
    _queue: queue.Queue[Event]
    
    def subscribe(self, subscriber_id, callback, callback_id):
        """注册订阅者"""
        
    def add_event(self, event, source):
        """发布事件"""
```

**特点**:
- 中心化的事件分发器
- 线程安全的队列处理
- 支持多个订阅者
- 事件持久化到 EventStore

### V1 SDK - Event 基类

**文件**: `openhands-sdk/openhands/sdk/event/base.py`

```python
class Event(DiscriminatedUnionMixin, ABC):
    """所有事件的基类"""
    model_config = ConfigDict(extra="forbid", frozen=True)
    id: EventID = Field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: str = Field(default_factory=lambda: datetime.now().isoformat())
    source: SourceType = Field(..., description="事件来源")
    
class LLMConvertibleEvent(Event, ABC):
    """可转换为 LLM 消息的事件"""
    
    @abstractmethod
    def to_llm_message(self) -> Message:
        raise NotImplementedError()
```

**V1 事件类型**:
```python
__all__ = [
    "Event",                    # 基类
    "LLMConvertibleEvent",       # 可转 LLM 消息
    "ActionEvent",              # 工具调用事件
    "ObservationEvent",          # 观察结果事件
    "MessageEvent",             # 消息事件
    "SystemPromptEvent",        # 系统提示事件
    "Condensation",             # 压缩事件
    "CondensationRequest",       # 压缩请求
    "UserRejectObservation",     # 用户拒绝
    "PauseEvent",              # 暂停事件
    "TokenEvent",              # Token 事件
    # ...
]
```

## 2.2 V0 vs V1 事件模型对比

| V0 Legacy | V1 SDK | 说明 |
|-----------|--------|------|
| `Event` | `Event` | 基类 |
| `Action` | `ActionEvent` + `Action` | V1 将工具调用拆分为事件和实际动作 |
| `Observation` | `ObservationEvent` + `Observation` | 类似拆分 |
| `MessageAction` | `MessageEvent` | 用户/代理消息 |
| `SystemMessageAction` | `SystemPromptEvent` | 系统提示 |
| `AgentStateChangedObservation` | `ConversationStateUpdateEvent` | 状态更新 |
| 无 | `CondensationRequest` | 压缩请求 |
| 无 | `HookExecutionEvent` | Hook 执行 |

## 2.3 V1 事件序列化与转换

```python
class LLMConvertibleEvent(Event, ABC):
    """能够转换为 LLM 消息的事件"""
    
    @staticmethod
    def events_to_messages(events: list["LLMConvertibleEvent"]) -> list[Message]:
        """将事件流转换为 LLM 消息流"""
        messages = []
        for event in events:
            if isinstance(event, ActionEvent):
                # 批量处理同一 LLM 响应的多个 ActionEvent
                messages.append(_combine_action_events(batch))
            else:
                messages.append(event.to_llm_message())
        return messages
```

---

# 第三部分：V1 Agent Main Loop 详解

## 3.1 V0 AgentController vs V1 Conversation

### V0 Legacy - AgentController

**文件**: `openhands/controller/agent_controller.py`

```python
class AgentController:
    def __init__(self, agent, event_stream, ...):
        self.event_stream.subscribe(
            EventStreamSubscriber.AGENT_CONTROLLER,
            self.on_event,
            self.id
        )
    
    def on_event(self, event):
        """事件流回调"""
        if should_step(event):
            self._step()
    
    async def _step(self):
        """执行单个 step"""
        action = self.agent.step(self.state)
        if action.runnable:
            self.event_stream.add_event(action, action._source)
```

### V1 SDK - LocalConversation

**文件**: `openhands-sdk/openhands/sdk/conversation/impl/local_conversation.py`

```python
class LocalConversation(BaseConversation):
    def run(self) -> None:
        """运行会话直到代理完成"""
        self._ensure_agent_ready()
        
        while True:
            with self._state:
                if self._state.execution_status in [PAUSED, STUCK]:
                    break
                
                self.agent.step(
                    self,  # 传递 conversation
                    on_event=self._on_event,
                    on_token=self._on_token
                )
                iteration += 1
```

## 3.2 V1 Agent.step() 详解

**文件**: `openhands-sdk/openhands/sdk/agent/agent.py`

```python
class Agent(CriticMixin, AgentBase):
    @observe(name="agent.step")
    def step(
        self,
        conversation: LocalConversation,
        on_event: ConversationCallbackType,
        on_token: ConversationTokenCallbackType | None = None,
    ) -> None:
        state = conversation.state
        
        # 1. 检查待处理操作（隐式确认）
        pending_actions = ConversationState.get_unmatched_actions(state.events)
        if pending_actions:
            self._execute_actions(conversation, pending_actions, on_event)
            return
        
        # 2. 准备 LLM 消息
        _messages_or_condensation = prepare_llm_messages(
            state.events, condenser=self.condenser, llm=self.llm
        )
        
        # 3. 处理压缩事件
        if isinstance(_messages_or_condensation, Condensation):
            on_event(_messages_or_condensation)
            return
        
        # 4. 调用 LLM
        llm_response = make_llm_completion(
            self.llm,
            _messages,
            tools=list(self.tools_map.values()),
            on_token=on_token,
        )
        
        # 5. 处理工具调用
        if message.tool_calls:
            action_events = []
            for tool_call in message.tool_calls:
                action_event = self._get_action_event(tool_call, ...)
                action_events.append(action_event)
            
            # 确认模式检查
            if self._requires_user_confirmation(state, action_events):
                return
            
            self._execute_actions(conversation, action_events, on_event)
        
        # 6. 处理消息响应
        else:
            msg_event = MessageEvent(source="agent", llm_message=message, ...)
            on_event(msg_event)
            
            if has_content:
                state.execution_status = ConversationExecutionStatus.FINISHED
```

## 3.3 V1 Main Loop 流程图

```
用户消息
    ↓
LocalConversation.run()
    ↓
┌─────────────────────────────────────┐
│         while True:                  │
│                                     │
│  检查 execution_status               │
│  ↓                                 │
│  PAUSED/STUCK → break              │
│  FINISHED + hooks → 处理 stop hooks │
│                                     │
│  agent.step()                       │
│  ↓                                 │
│  ┌──────────────────────────────┐   │
│  │  prepare_llm_messages()      │   │
│  │  ↓                           │   │
│  │  LLM completion              │   │
│  │  ↓                           │   │
│  │  tool_calls?                  │   │
│  │    ├─ Yes: _execute_actions()│   │
│  │    └─ No: MessageEvent       │   │
│  └──────────────────────────────┘   │
│                                     │
│  iteration++                        │
│  检查 max_iterations                │
└─────────────────────────────────────┘
    ↓
ConversationExecutionStatus.FINISHED
```

---

# 第四部分：V1 Agent 基类与实现

## 4.1 V0 vs V1 Agent 类结构

### V0 Legacy - Agent

**文件**: `openhands/controller/agent.py`

```python
class Agent(ABC):
    _registry: dict[str, type['Agent']] = {}  # 类注册表
    sandbox_plugins: list[PluginRequirement] = []
    
    def __init__(self, config: AgentConfig, llm_registry: LLMRegistry):
        self.llm = llm_registry.get_llm_from_agent_config('agent', config)
        self._complete = False
        self._prompt_manager: 'PromptManager' | None = None
    
    @abstractmethod
    def step(self, state: 'State') -> 'Action':
        """必须由子类实现"""
        pass
    
    @classmethod
    def register(cls, name: str, agent_cls: type['Agent']):
        cls._registry[name] = agent_cls
```

### V1 SDK - AgentBase

**文件**: `openhands-sdk/openhands/sdk/agent/base.py`

```python
class AgentBase(DiscriminatedUnionMixin, ABC):
    """抽象基类 - Agent 是无状态的"""
    
    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)
    
    llm: LLM = Field(...)
    tools: list[Tool] = Field(default_factory=list)
    mcp_config: dict[str, Any] = Field(default_factory=dict)
    agent_context: AgentContext | None = Field(default=None)
    system_prompt: str | None = Field(default=None)
    condenser: CondenserBase | None = Field(default=None)
    critic: CriticBase | None = Field(default=None)
    tool_concurrency_limit: int = Field(default=1)
    
    @property
    def static_system_message(self) -> str:
        """静态系统消息（可缓存）"""
    
    @property
    def dynamic_context(self) -> str | None:
        """动态上下文（不可缓存）"""
    
    @abstractmethod
    def step(self, conversation: LocalConversation, ...) -> None:
        """执行单个 step"""
    
    def init_state(self, state: ConversationState, on_event) -> None:
        """初始化会话状态"""
```

## 4.2 V1 Agent 初始化流程

```python
class LocalConversation:
    def _ensure_agent_ready(self) -> None:
        """确保 agent 完全初始化"""
        # 1. 加载插件（合并 skills、MCP config、hooks）
        self._ensure_plugins_loaded()
        
        # 2. 注册基于文件的 agent
        self._register_file_based_agents()
        
        # 3. 初始化 agent
        self.agent.init_state(self._state, on_event=self._on_event)
        
        # 4. 注册 LLMs
        self.llm_registry.subscribe(self._state.stats.register_llm)
        
        self._agent_ready = True
```

## 4.3 V1 工具系统

**文件**: `openhands-sdk/openhands/sdk/tool/`

```python
# 工具定义
class Tool(BaseModel):
    name: str
    params: dict = Field(default_factory=dict)

class ToolDefinition(BaseModel):
    """工具定义 - 描述工具的 schema"""
    name: str
    action_type: type[Action]
    annotations: ToolAnnotations | None
    executor: ToolExecutor | None
    
    def action_from_arguments(self, arguments: dict) -> Action:
        """从参数创建 Action"""

# 工具执行
class ExecutableTool(BaseModel):
    """可执行工具"""
    def __call__(self, action: Action, conversation) -> Observation:
        ...
    
    executor: ToolExecutor

# 内置工具
BUILT_IN_TOOLS = [
    FinishTool,    # 结束任务
    ThinkTool,     # 思考
]

# 工具注册
def register_tool(name: str, tool_cls: type):
    """注册工具"""
    
def resolve_tool(tool_spec: Tool, state) -> ToolDefinition:
    """解析工具定义"""
```

## 4.4 V1 Action/Observation 模式

```python
# Action - 代理执行的操作
class Action(BaseModel):
    """代理执行的操作"""
    pass

# Observation - 操作的结果
class Observation(BaseModel):
    """操作的结果"""
    pass

# 具体实现
class FileReadAction(Action):
    path: str

class FileReadObservation(Observation):
    content: str
```

---

# 第五部分：V1 关键改进

## 5.1 无状态设计

V1 的核心设计原则：**Agent 是无状态的**

```python
class AgentBase(ABC):
    """Agent 是无状态的，完全由配置定义"""
    
    # 所有状态都在 ConversationState 中管理
    # Agent 本身不持有任何可变状态
```

## 5.2 压缩系统 (Condenser)

```python
class CondenserBase(ABC):
    @abstractmethod
    def condense(self, events) -> View | Condensation:
        """压缩事件历史"""
        
# 实现
class LLMSummarizingCondenser(CondenserBase):
    """基于 LLM 摘要的压缩"""
    
class NoOpCondenser(CondenserBase):
    """不压缩"""
```

## 5.3 安全分析

```python
class SecurityAnalyzerBase(ABC):
    @abstractmethod
    def analyze(self, action: Action) -> SecurityRisk:
        """分析操作风险"""

class LLMSecurityAnalyzer(SecurityAnalyzerBase):
    """基于 LLM 的安全分析"""
```

## 5.4 确认模式

```python
class ConfirmationPolicyBase(ABC):
    @abstractmethod
    def should_confirm(self, risk: SecurityRisk) -> bool:
        """判断是否需要确认"""

class AlwaysConfirm(ConfirmationPolicyBase):
    def should_confirm(self, risk): return True

class NeverConfirm(ConfirmationPolicyBase):
    def should_confirm(self, risk): return False
```

---

# 第六部分：代码位置速查

## V1 SDK

| 功能 | 文件 |
|------|------|
| Event 基类 | `openhands-sdk/openhands/sdk/event/base.py` |
| AgentBase | `openhands-sdk/openhands/sdk/agent/base.py` |
| Agent 主实现 | `openhands-sdk/openhands/sdk/agent/agent.py` |
| LocalConversation | `openhands-sdk/openhands/sdk/conversation/impl/local_conversation.py` |
| BaseConversation | `openhands-sdk/openhands/sdk/conversation/base.py` |
| ConversationState | `openhands-sdk/openhands/sdk/conversation/state.py` |
| Tool 定义 | `openhands-sdk/openhands/sdk/tool/tool.py` |
| Action/Observation | `openhands-sdk/openhands/sdk/tool/schema.py` |
| Condenser | `openhands-sdk/openhands/sdk/context/condenser/` |
| Security | `openhands-sdk/openhands/sdk/security/` |

---

# 第七部分：V0 vs V1 执行流程对比

## V0 Legacy 执行流程

```
EventStream.add_event()
    ↓
AgentController.on_event()
    ↓
should_step(event)?
    ↓
AgentController._step()
    ↓
agent.step(state) → Action
    ↓
EventStream.add_event(Action)
    ↓
Runtime 执行 Action → Observation
    ↓
EventStream.add_event(Observation)
    ↓
AgentController.on_event(Observation)
    ↓
should_step? → 继续或结束
```

## V1 SDK 执行流程

```
conversation.send_message(message)
    ↓
LocalConversation.run()
    ↓
while True:
    agent.step(conversation, on_event)
    ↓
prepare_llm_messages() → messages
    ↓
LLM.completion() → response
    ↓
response.tool_calls?
    ├─ Yes: _execute_actions()
    │         ↓
    │      tool(action, conversation) → observation
    │         ↓
    │      on_event(ObservationEvent)
    └─ No: on_event(MessageEvent)
              ↓
           execution_status = FINISHED?
```

---

*补充文档完成*
*参考版本: V1 SDK (openhands-sdk-v1/)*
