# event-correlation-engine

一个 Go 1.27 事件处理库：先把 Kubernetes 风格的重复告警事件压缩成记录，
再按配置的因果规则把症状记录挂到根因记录上，输出以根因为单位的事件组。
节点失联时几十条互不相关的警告，会被归并成「n1 NodeNotReady → 若干 Pod
Evicted → Deployment 副本不可用」这样的少量事件组。

库不依赖任何外部服务；对象归属关系（Pod 所在节点、Pod 的上层所有者）
由调用方实现 `Topology` 接口按需提供。

## 快速开始

```go
import (
    "errors"
    "log"

    correlator "event-correlation-engine"
)

// 调用方提供的拓扑，例如查询集群状态。
topo := myTopology{}

e := correlator.New(correlator.Config{
    Topology:   topo,
    MaxRecords: 100,          // 记录上限，0 表示不限
    Logger:     log.Default(), // 可选
})

err := e.LoadRules([]correlator.Rule{
    {   // 节点 NodeNotReady 在 120 秒内导致其上 Pod 被驱逐
        Name: "node-evicts-pods",
        CauseKind: "Node", CauseReason: "NodeNotReady",
        SymptomKind: "Pod", SymptomReason: "Evicted",
        Relation: correlator.RelationPodRunsOnNode,
        WindowSeconds: 120,
    },
    {   // Pod 被驱逐在 300 秒内导致 Node 上层 Deployment 副本不可用
        Name: "evicted-breaks-deployment",
        CauseKind: "Pod", CauseReason: "Evicted",
        SymptomKind: "Deployment", SymptomReason: "MinimumReplicasUnavailable",
        Relation: correlator.RelationPodOwner,
        WindowSeconds: 300,
    },
})
if err != nil {
    var cyc *correlator.CycleError
    if errors.As(err, &cyc) {
        log.Fatalf("rule cycle: %v", cyc.Rules)
    }
    log.Fatal(err)
}

// 事件可任意顺序到达。
err = e.Add(correlator.Event{
    Time: 100, Kind: "Node", Name: "n1",
    Reason: "NodeNotReady", Type: "Warning",
    Message: "node n1 is not ready",
})

records := e.Records()     // 压缩记录
incidents := e.Incidents() // 以根因为单位的事件组
```

## API

| 方法 | 说明 |
| --- | --- |
| `New(Config) *Engine` | 创建引擎。`Config` 包含 `GapSeconds`、`MaxRecords`、`Topology`、`Logger`。 |
| `(*Engine).Add(Event) error` | 接收一条原始事件；可乱序调用。非法事件整条拒绝并返回可用 `errors.Is` 区分的错误。 |
| `(*Engine).Remove(Key, int64) bool` | 按压缩键与时间撤回一条原始事件，计数相应减少。 |
| `(*Engine).Records() []Record` | 当前压缩记录，按（第一次时间，压缩键）排序。 |
| `(*Engine).Incidents() []Incident` | 当前事件组，每次都从当前记录推导。 |
| `(*Engine).LoadRules([]Rule) error` | 整体替换因果规则；规则成环时返回 `*CycleError`，原规则保持不变。 |
| `(*Engine).Rules() []Rule` | 当前规则的副本。 |
| `(*Engine).Metrics() Metrics` | 计数器快照。 |
| `Normalize(string) string` / `KeyOf(...) Key` | 消息规范化与压缩键构造。 |

`Event` 字段：`Time`（秒）、`Kind`、`Name`、`Reason`、`Type`、`Message`、`Count`
（`Count` 为 0 表示缺省值 1；负数被拒绝）。

`Record` 字段：`Key`、`Type`（最早事件的类型）、`FirstTime`、`LastTime`、
`Count`（计数之和）、`FirstMessage`、`LastMessage`。

`Incident` 字段：`Root`、`Symptoms`、`Total`（根因与全部症状的计数之和）。

`Topology` 接口：

```go
type Topology interface {
    NodeOfPod(pod string) (string, error)
    OwnersOfPod(pod string) ([]ObjectRef, error)
}
```

## 关键行为

- **压缩键**：对象种类与名称、原因、规范化后的消息。规范化只把消息里连续
  数字替换为 `#`，对象名称不处理。
- **滑动间隔**：同一键的相邻事件间隔不超过 `GapSeconds`（默认 600 秒）即属于
  同一条记录；恰好 600 秒合并，601 秒分开。迟到的中间事件可能把两条记录桥接
  成一条。
- **顺序无关**：记录与事件组每次从保存的原始事件重新推导，与到达顺序无关
  （唯一例外是记录上限触发淘汰之后的输入，见 `DESIGN.md`）。
- **因果窗口**：用两条记录的 `FirstTime` 比较，原因不晚于症状且差值不超过窗口。
- **单原因归属**：候选原因取 `FirstTime` 最晚者，并列取对象键字典序最小者；
  根因沿原因指针向上直到没有原因。
- **拓扑查询失败**：只让依赖该查询的规则对该记录不满足，计入
  `Metrics.TopologyErrors`，不会让 `Incidents` 失败，下一次调用自动重试。
- **记录上限**：超过 `MaxRecords` 时淘汰 `LastTime` 最早的记录，计入
  `Metrics.EvictedRecords`，被淘汰记录不再参与任何事件组。
- **安全**：日志与指标只含对象键、原因、计数，绝不含事件消息（消息里可能有
  仓库地址或凭据）；事件组返回值可以含消息。

设计取舍（为什么是滑动间隔、单原因归属、乱序与在线合并的顺序相关性）见
[`DESIGN.md`](DESIGN.md)。
