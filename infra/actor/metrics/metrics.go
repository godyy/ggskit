// Package metrics 基于 Prometheus 实现 gactor 层面的服务监控采集.
//
// 该包只负责把 gactor.ServiceMonitor 上报的数据转换为 Prometheus 指标,
// 指标暴露入口由 infra/monitor 侧提供.
package metrics

import (
	"strconv"
	"sync"
	"time"

	"github.com/godyy/gactor"
	pkgerrors "github.com/pkg/errors"
	prom "github.com/prometheus/client_golang/prometheus"
)

// 编译期校验对 gactor 监控接口的实现.
var (
	_ gactor.ServiceMonitor          = (*Metrics)(nil)
	_ gactor.ServiceMigrationMonitor = (*Metrics)(nil)
	_ gactor.ServiceMailboxMonitor   = (*Metrics)(nil)
)

// DefaultNamespace 默认的指标命名空间.
const DefaultNamespace = "ggskit"

// DefaultMaxTrackedActors 按 Actor 实例维度展开信箱指标时, 默认跟踪的 Actor 实例数上限.
const DefaultMaxTrackedActors = 1024

// migrationConvergedBuckets 迁移收敛耗时(秒)的分桶.
var migrationConvergedBuckets = []float64{0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300}

// mailboxLengthBuckets 信箱长度(条)的分桶.
var mailboxLengthBuckets = []float64{1, 8, 32, 128, 512, 2048, 8192}

// Config 指定 Actor 指标采集器的配置.
type Config struct {
	// Registry 指标注册表; 为空时内部创建独立的注册表.
	Registry *prom.Registry

	// Namespace 指标命名空间, 作为所有指标名的前缀; 为空时使用 DefaultNamespace.
	Namespace string

	// CategoryLabeler 将 Actor 分类转换为指标 category 标签值; 为空时使用分类的十进制字符串.
	CategoryLabeler func(gactor.ActorCategory) string

	// EnableActorDimension 是否额外按 Actor 实例(id)维度展开信箱指标; 默认 false.
	// 信箱指标默认只按 category 聚合; 按实例展开会随在线 Actor 数量增长标签基数,
	// 只应在排查具体 Actor 积压时临时开启.
	EnableActorDimension bool

	// MaxTrackedActors 按实例维度展开时跟踪的 Actor 实例数上限; <=0 时使用 DefaultMaxTrackedActors.
	// 达到上限后, 新的 Actor 实例不再展开, 但仍计入 category 聚合指标.
	MaxTrackedActors int
}

// Metrics 实现 gactor.ServiceMonitor 与 gactor.ServiceMigrationMonitor.
type Metrics struct {
	registry *prom.Registry

	// actorAmount 当前存活的 Actor 数量.
	actorAmount *prom.GaugeVec
	// actorAction Actor 启动/停止异常等事件计数.
	actorAction *prom.CounterVec
	// timerAmount 当前存活的定时器数量.
	timerAmount prom.Gauge
	// timerAction 定时器事件计数.
	timerAction *prom.CounterVec
	// commAction RPC/Cast 通信事件计数.
	commAction *prom.CounterVec
	// migrationAction 迁移事件计数.
	migrationAction *prom.CounterVec
	// migrationConverged 迁移收敛耗时.
	migrationConverged prom.Histogram

	// 以下为信箱指标: 默认只按 category 聚合, 按实例维度为可选项.
	// mailboxLength 普通信箱长度分布(触发/复位水位线采样值).
	mailboxLength *prom.HistogramVec
	// mailboxHighWater 普通信箱越过水位线的累计次数.
	mailboxHighWater *prom.CounterVec
	// mailboxFull 普通信箱已满导致消息被拒绝的累计次数.
	mailboxFull *prom.CounterVec
	// priMailboxBlocked 优先信箱阻塞累计次数.
	priMailboxBlocked *prom.CounterVec

	// actorMailboxLength 按实例维度的普通信箱长度.
	actorMailboxLength *prom.GaugeVec
	// actorMailboxHighWater 按实例维度的普通信箱越线次数.
	actorMailboxHighWater *prom.CounterVec
	// actorMailboxFull 按实例维度的普通信箱满拒绝次数.
	actorMailboxFull *prom.CounterVec
	// actorPriMailboxBlocked 按实例维度的优先信箱阻塞次数.
	actorPriMailboxBlocked *prom.CounterVec

	// actorDimension 是否启用按实例维度展开.
	actorDimension bool
	// maxTrackedActors 按实例维度跟踪的 Actor 实例数上限.
	maxTrackedActors int
	// trackedMtx 保护 trackedActors.
	trackedMtx sync.Mutex
	// trackedActors 已展开指标的 Actor 实例集合.
	trackedActors map[actorKey]struct{}

	categoryLabeler func(gactor.ActorCategory) string
}

// actorKey 唯一标识一个 Actor 实例.
type actorKey struct {
	category gactor.ActorCategory
	id       gactor.ActorID
}

// New 创建 Actor 指标采集器.
func New(cfg *Config) (*Metrics, error) {
	if cfg == nil {
		cfg = &Config{}
	}

	registry := cfg.Registry
	if registry == nil {
		registry = prom.NewRegistry()
	}

	namespace := cfg.Namespace
	if namespace == "" {
		namespace = DefaultNamespace
	}

	labeler := cfg.CategoryLabeler
	if labeler == nil {
		labeler = func(category gactor.ActorCategory) string {
			return strconv.FormatUint(uint64(category), 10)
		}
	}

	maxTrackedActors := cfg.MaxTrackedActors
	if maxTrackedActors <= 0 {
		maxTrackedActors = DefaultMaxTrackedActors
	}

	m := &Metrics{
		registry:         registry,
		categoryLabeler:  labeler,
		actorDimension:   cfg.EnableActorDimension,
		maxTrackedActors: maxTrackedActors,
		actorAmount: prom.NewGaugeVec(prom.GaugeOpts{
			Namespace: namespace,
			Name:      "actor_amount",
			Help:      "当前存活的 Actor 数量.",
		}, []string{"category"}),
		actorAction: prom.NewCounterVec(prom.CounterOpts{
			Namespace: namespace,
			Name:      "actor_action_total",
			Help:      "Actor 启动/停止异常等事件累计次数.",
		}, []string{"category", "action"}),
		timerAmount: prom.NewGauge(prom.GaugeOpts{
			Namespace: namespace,
			Name:      "timer_amount",
			Help:      "当前存活的定时器数量.",
		}),
		timerAction: prom.NewCounterVec(prom.CounterOpts{
			Namespace: namespace,
			Name:      "timer_action_total",
			Help:      "定时器事件累计次数.",
		}, []string{"action"}),
		commAction: prom.NewCounterVec(prom.CounterOpts{
			Namespace: namespace,
			Name:      "comm_action_total",
			Help:      "RPC/Cast 通信事件累计次数.",
		}, []string{"type", "action"}),
		migrationAction: prom.NewCounterVec(prom.CounterOpts{
			Namespace: namespace,
			Name:      "migration_action_total",
			Help:      "Actor 迁移事件累计次数.",
		}, []string{"action"}),
		migrationConverged: prom.NewHistogram(prom.HistogramOpts{
			Namespace: namespace,
			Name:      "migration_converged_seconds",
			Help:      "Actor 迁移收敛耗时(秒).",
			Buckets:   migrationConvergedBuckets,
		}),
		// 信箱指标: 聚合维度(仅 category).
		mailboxLength: prom.NewHistogramVec(prom.HistogramOpts{
			Namespace: namespace,
			Name:      "actor_mailbox_length",
			Help:      "Actor 普通信箱长度分布(触发/复位水位线采样值).",
			Buckets:   mailboxLengthBuckets,
		}, []string{"category"}),
		mailboxHighWater: prom.NewCounterVec(prom.CounterOpts{
			Namespace: namespace,
			Name:      "actor_mailbox_high_water_total",
			Help:      "Actor 普通信箱越过水位线的累计次数.",
		}, []string{"category"}),
		mailboxFull: prom.NewCounterVec(prom.CounterOpts{
			Namespace: namespace,
			Name:      "actor_mailbox_full_total",
			Help:      "Actor 普通信箱已满导致消息被拒绝的累计次数.",
		}, []string{"category"}),
		priMailboxBlocked: prom.NewCounterVec(prom.CounterOpts{
			Namespace: namespace,
			Name:      "actor_pri_mailbox_blocked_total",
			Help:      "Actor 优先信箱阻塞的累计次数.",
		}, []string{"category"}),

		// 信箱指标: 实例维度(可选, 带 id).
		actorMailboxLength: prom.NewGaugeVec(prom.GaugeOpts{
			Namespace: namespace,
			Name:      "actor_mailbox_length_by_actor",
			Help:      "Actor 普通信箱长度(按实例维度, 触发/复位水位线采样值).",
		}, []string{"category", "id"}),
		actorMailboxHighWater: prom.NewCounterVec(prom.CounterOpts{
			Namespace: namespace,
			Name:      "actor_mailbox_high_water_by_actor_total",
			Help:      "Actor 普通信箱越过水位线的累计次数(按实例维度).",
		}, []string{"category", "id"}),
		actorMailboxFull: prom.NewCounterVec(prom.CounterOpts{
			Namespace: namespace,
			Name:      "actor_mailbox_full_by_actor_total",
			Help:      "Actor 普通信箱已满导致消息被拒绝的累计次数(按实例维度).",
		}, []string{"category", "id"}),
		actorPriMailboxBlocked: prom.NewCounterVec(prom.CounterOpts{
			Namespace: namespace,
			Name:      "actor_pri_mailbox_blocked_by_actor_total",
			Help:      "Actor 优先信箱阻塞的累计次数(按实例维度).",
		}, []string{"category", "id"}),
	}

	collectors := []prom.Collector{
		m.actorAmount,
		m.actorAction,
		m.timerAmount,
		m.timerAction,
		m.commAction,
		m.migrationAction,
		m.migrationConverged,
		m.mailboxLength,
		m.mailboxHighWater,
		m.mailboxFull,
		m.priMailboxBlocked,
	}
	if m.actorDimension {
		m.trackedActors = make(map[actorKey]struct{})
		collectors = append(collectors,
			m.actorMailboxLength,
			m.actorMailboxHighWater,
			m.actorMailboxFull,
			m.actorPriMailboxBlocked,
		)
	}

	for _, collector := range collectors {
		if err := registry.Register(collector); err != nil {
			return nil, pkgerrors.WithMessage(err, "register actor metrics")
		}
	}

	return m, nil
}

// Registry 返回指标注册表.
func (m *Metrics) Registry() *prom.Registry {
	return m.registry
}

// MonitorActorAmount 上报 Actor 数量变化.
// action 为启动时累加 amount, 为停止时扣减 amount, 其余动作按事件累计.
func (m *Metrics) MonitorActorAmount(action gactor.MonitorActorAction, category gactor.ActorCategory, amount int64) {
	label := m.categoryLabeler(category)
	switch action {
	case gactor.MonitorActorStart:
		m.actorAmount.WithLabelValues(label).Add(float64(amount))
	case gactor.MonitorActorStop:
		m.actorAmount.WithLabelValues(label).Sub(float64(amount))
	default:
		m.actorAction.WithLabelValues(label, action.MonitorKey()).Add(float64(amount))
	}
}

// MonitorTimerAmount 上报定时器数量变化.
// action 为启动时累加 amount, 为停止时扣减 amount, 触发按事件累计.
func (m *Metrics) MonitorTimerAmount(action gactor.MonitorTimerAction, amount int64) {
	switch action {
	case gactor.MonitorTimerStart:
		m.timerAmount.Add(float64(amount))
	case gactor.MonitorTimerStop:
		m.timerAmount.Sub(float64(amount))
	default:
		m.timerAction.WithLabelValues(action.MonitorKey()).Add(float64(amount))
	}
}

// MonitorRPCAction 上报 RPC 通信事件.
func (m *Metrics) MonitorRPCAction(action gactor.MonitorCAAction) {
	m.commAction.WithLabelValues("rpc", action.MonitorKey()).Inc()
}

// MonitorCastAction 上报 Cast 通信事件.
func (m *Metrics) MonitorCastAction(action gactor.MonitorCAAction) {
	m.commAction.WithLabelValues("cast", action.MonitorKey()).Inc()
}

// MonitorMigrationAction 上报 Actor 迁移事件.
func (m *Metrics) MonitorMigrationAction(action gactor.MonitorMigrationAction) {
	m.migrationAction.WithLabelValues(action.MonitorKey()).Inc()
}

// MonitorMigrationConverged 上报 Actor 迁移收敛耗时.
func (m *Metrics) MonitorMigrationConverged(duration time.Duration) {
	m.migrationConverged.Observe(duration.Seconds())
}

// MonitorActorMailboxLength 上报 Actor 普通信箱长度.
func (m *Metrics) MonitorActorMailboxLength(category gactor.ActorCategory, id gactor.ActorID, length int64) {
	label := m.categoryLabeler(category)
	m.mailboxLength.WithLabelValues(label).Observe(float64(length))
	if m.trackActor(category, id) {
		m.actorMailboxLength.WithLabelValues(label, actorIDLabel(id)).Set(float64(length))
	}
}

// MonitorActorMailboxHighWater 上报 Actor 普通信箱越过水位线.
func (m *Metrics) MonitorActorMailboxHighWater(category gactor.ActorCategory, id gactor.ActorID) {
	label := m.categoryLabeler(category)
	m.mailboxHighWater.WithLabelValues(label).Inc()
	if m.trackActor(category, id) {
		m.actorMailboxHighWater.WithLabelValues(label, actorIDLabel(id)).Inc()
	}
}

// MonitorActorMailboxFull 上报 Actor 普通信箱已满导致的拒绝.
func (m *Metrics) MonitorActorMailboxFull(category gactor.ActorCategory, id gactor.ActorID) {
	label := m.categoryLabeler(category)
	m.mailboxFull.WithLabelValues(label).Inc()
	if m.trackActor(category, id) {
		m.actorMailboxFull.WithLabelValues(label, actorIDLabel(id)).Inc()
	}
}

// MonitorActorPriMailboxBlocked 上报 Actor 优先信箱阻塞.
func (m *Metrics) MonitorActorPriMailboxBlocked(category gactor.ActorCategory, id gactor.ActorID, length int) {
	label := m.categoryLabeler(category)
	m.priMailboxBlocked.WithLabelValues(label).Inc()
	if m.trackActor(category, id) {
		m.actorPriMailboxBlocked.WithLabelValues(label, actorIDLabel(id)).Inc()
	}
}

// MonitorActorMailboxReleased 上报 Actor 信箱释放, 清理该实例的按实例维度指标.
func (m *Metrics) MonitorActorMailboxReleased(category gactor.ActorCategory, id gactor.ActorID) {
	if !m.actorDimension {
		return
	}

	key := actorKey{category: category, id: id}
	m.trackedMtx.Lock()
	_, tracked := m.trackedActors[key]
	delete(m.trackedActors, key)
	m.trackedMtx.Unlock()
	if !tracked {
		return
	}

	label := m.categoryLabeler(category)
	idLabel := actorIDLabel(id)
	m.actorMailboxLength.DeleteLabelValues(label, idLabel)
	m.actorMailboxHighWater.DeleteLabelValues(label, idLabel)
	m.actorMailboxFull.DeleteLabelValues(label, idLabel)
	m.actorPriMailboxBlocked.DeleteLabelValues(label, idLabel)
}

// trackActor 判断是否允许对该 Actor 实例展开指标.
// 未启用实例维度时返回 false; 已跟踪的实例直接放行; 达到上限后新实例不再展开(仍计入聚合指标).
func (m *Metrics) trackActor(category gactor.ActorCategory, id gactor.ActorID) bool {
	if !m.actorDimension {
		return false
	}

	key := actorKey{category: category, id: id}
	m.trackedMtx.Lock()
	defer m.trackedMtx.Unlock()
	if _, ok := m.trackedActors[key]; ok {
		return true
	}
	if len(m.trackedActors) >= m.maxTrackedActors {
		return false
	}
	m.trackedActors[key] = struct{}{}
	return true
}

// actorIDLabel 将 Actor 实例ID 转换为指标标签值.
func actorIDLabel(id gactor.ActorID) string {
	return strconv.FormatInt(int64(id), 10)
}
