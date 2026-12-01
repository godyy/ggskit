package metrics

import (
	"testing"
	"time"

	"github.com/godyy/gactor"
	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func newTestMetrics(t *testing.T) *Metrics {
	t.Helper()
	m, err := New(&Config{
		Registry:        prom.NewRegistry(),
		Namespace:       "test",
		CategoryLabeler: func(category gactor.ActorCategory) string { return "c" + string(rune('0'+category)) },
	})
	if err != nil {
		t.Fatalf("new metrics: %v", err)
	}
	return m
}

func TestMonitorActorAmount(t *testing.T) {
	m := newTestMetrics(t)
	category := gactor.ActorCategory(1)

	m.MonitorActorAmount(gactor.MonitorActorStart, category, 1)
	m.MonitorActorAmount(gactor.MonitorActorStart, category, 1)
	if got := testutil.ToFloat64(m.actorAmount.WithLabelValues("c1")); got != 2 {
		t.Fatalf("actor amount want 2, got %v", got)
	}

	m.MonitorActorAmount(gactor.MonitorActorStop, category, 1)
	if got := testutil.ToFloat64(m.actorAmount.WithLabelValues("c1")); got != 1 {
		t.Fatalf("actor amount want 1, got %v", got)
	}

	m.MonitorActorAmount(gactor.MonitorActorPanic, category, 1)
	if got := testutil.ToFloat64(m.actorAction.WithLabelValues("c1", gactor.MonitorActorPanic.MonitorKey())); got != 1 {
		t.Fatalf("actor panic want 1, got %v", got)
	}
}

func TestMonitorTimerAmount(t *testing.T) {
	m := newTestMetrics(t)

	m.MonitorTimerAmount(gactor.MonitorTimerStart, 3)
	if got := testutil.ToFloat64(m.timerAmount); got != 3 {
		t.Fatalf("timer amount want 3, got %v", got)
	}

	m.MonitorTimerAmount(gactor.MonitorTimerStop, 1)
	if got := testutil.ToFloat64(m.timerAmount); got != 2 {
		t.Fatalf("timer amount want 2, got %v", got)
	}

	m.MonitorTimerAmount(gactor.MonitorTimerTrigger, 5)
	if got := testutil.ToFloat64(m.timerAction.WithLabelValues(gactor.MonitorTimerTrigger.MonitorKey())); got != 5 {
		t.Fatalf("timer trigger want 5, got %v", got)
	}
}

func TestMonitorCommAction(t *testing.T) {
	m := newTestMetrics(t)

	m.MonitorRPCAction(gactor.MonitorCARPC)
	m.MonitorRPCAction(gactor.MonitorCARPCTimeout)
	m.MonitorCastAction(gactor.MonitorCACast)

	if got := testutil.ToFloat64(m.commAction.WithLabelValues("rpc", gactor.MonitorCARPC.MonitorKey())); got != 1 {
		t.Fatalf("rpc want 1, got %v", got)
	}
	if got := testutil.ToFloat64(m.commAction.WithLabelValues("rpc", gactor.MonitorCARPCTimeout.MonitorKey())); got != 1 {
		t.Fatalf("rpc timeout want 1, got %v", got)
	}
	if got := testutil.ToFloat64(m.commAction.WithLabelValues("cast", gactor.MonitorCACast.MonitorKey())); got != 1 {
		t.Fatalf("cast want 1, got %v", got)
	}
}

func TestMonitorMigration(t *testing.T) {
	m := newTestMetrics(t)

	m.MonitorMigrationAction(gactor.MonitorMigrationTakeOverSuccess)
	if got := testutil.ToFloat64(m.migrationAction.WithLabelValues(gactor.MonitorMigrationTakeOverSuccess.MonitorKey())); got != 1 {
		t.Fatalf("migration takeover success want 1, got %v", got)
	}

	m.MonitorMigrationConverged(1500 * time.Millisecond)
	if got := testutil.CollectAndCount(m.migrationConverged); got != 1 {
		t.Fatalf("migration converged metric count want 1, got %v", got)
	}
}

func TestMonitorMailboxAggregate(t *testing.T) {
	m := newTestMetrics(t)
	category := gactor.ActorCategory(1)
	id := gactor.ActorID(7)
	other := gactor.ActorID(8)

	// 默认只按 category 聚合, 不同实例合并到同一序列.
	m.MonitorActorMailboxLength(category, id, 5)
	m.MonitorActorMailboxLength(category, other, 9)
	if got := testutil.CollectAndCount(m.mailboxLength); got != 1 {
		t.Fatalf("mailbox length metric count want 1, got %v", got)
	}

	m.MonitorActorMailboxHighWater(category, id)
	m.MonitorActorMailboxHighWater(category, other)
	if got := testutil.ToFloat64(m.mailboxHighWater.WithLabelValues("c1")); got != 2 {
		t.Fatalf("mailbox high water want 2, got %v", got)
	}

	m.MonitorActorMailboxFull(category, id)
	m.MonitorActorMailboxFull(category, id)
	if got := testutil.ToFloat64(m.mailboxFull.WithLabelValues("c1")); got != 2 {
		t.Fatalf("mailbox full want 2, got %v", got)
	}

	m.MonitorActorPriMailboxBlocked(category, id, 100)
	m.MonitorActorPriMailboxBlocked(category, other, 100)
	if got := testutil.ToFloat64(m.priMailboxBlocked.WithLabelValues("c1")); got != 2 {
		t.Fatalf("pri mailbox blocked want 2, got %v", got)
	}

	// 默认不注册按实例维度指标.
	if got := testutil.CollectAndCount(m.registry, "test_actor_mailbox_high_water_by_actor_total"); got != 0 {
		t.Fatalf("actor dimension metric should not be registered, got %v", got)
	}
}

func TestMonitorMailboxActorDimension(t *testing.T) {
	m, err := New(&Config{
		Registry:             prom.NewRegistry(),
		Namespace:            "test",
		CategoryLabeler:      func(category gactor.ActorCategory) string { return "c" + string(rune('0'+category)) },
		EnableActorDimension: true,
		MaxTrackedActors:     1,
	})
	if err != nil {
		t.Fatalf("new metrics: %v", err)
	}

	category := gactor.ActorCategory(1)
	idA := gactor.ActorID(7)
	idB := gactor.ActorID(8)

	m.MonitorActorMailboxLength(category, idA, 5)
	if got := testutil.ToFloat64(m.actorMailboxLength.WithLabelValues("c1", "7")); got != 5 {
		t.Fatalf("actor mailbox length want 5, got %v", got)
	}
	m.MonitorActorMailboxHighWater(category, idA)
	if got := testutil.ToFloat64(m.actorMailboxHighWater.WithLabelValues("c1", "7")); got != 1 {
		t.Fatalf("actor mailbox high water want 1, got %v", got)
	}
	m.MonitorActorMailboxFull(category, idA)
	m.MonitorActorPriMailboxBlocked(category, idA, 100)
	if got := testutil.ToFloat64(m.actorMailboxFull.WithLabelValues("c1", "7")); got != 1 {
		t.Fatalf("actor mailbox full want 1, got %v", got)
	}

	// 达到跟踪上限后, 新实例不再展开, 但仍计入聚合指标.
	m.MonitorActorMailboxHighWater(category, idB)
	if got := testutil.CollectAndCount(m.actorMailboxHighWater); got != 1 {
		t.Fatalf("tracked actor count want 1, got %v", got)
	}
	if got := testutil.ToFloat64(m.mailboxHighWater.WithLabelValues("c1")); got != 2 {
		t.Fatalf("aggregate mailbox high water want 2, got %v", got)
	}

	// 实例释放后清理其序列, 释放出的额度可继续跟踪新实例.
	m.MonitorActorMailboxReleased(category, idA)
	if got := testutil.CollectAndCount(m.actorMailboxHighWater); got != 0 {
		t.Fatalf("after release actor mailbox high water count want 0, got %v", got)
	}
	if got := testutil.CollectAndCount(m.actorMailboxLength); got != 0 {
		t.Fatalf("after release actor mailbox length count want 0, got %v", got)
	}

	m.MonitorActorMailboxHighWater(category, idB)
	if got := testutil.ToFloat64(m.actorMailboxHighWater.WithLabelValues("c1", "8")); got != 1 {
		t.Fatalf("actor mailbox high water want 1, got %v", got)
	}
}

func TestNewDefaultRegistry(t *testing.T) {
	m, err := New(nil)
	if err != nil {
		t.Fatalf("new metrics with nil config: %v", err)
	}
	if m.Registry() == nil {
		t.Fatal("registry should not be nil")
	}
	// 默认分类标签使用十进制字符串.
	m.MonitorActorAmount(gactor.MonitorActorStart, gactor.ActorCategory(2), 1)
	if got := testutil.ToFloat64(m.actorAmount.WithLabelValues("2")); got != 1 {
		t.Fatalf("actor amount want 1, got %v", got)
	}
}
