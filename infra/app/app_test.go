package app

import (
	"errors"
	"strings"
	"testing"

	"github.com/godyy/glog"
)

// testLogger 返回一个仅输出 Fatal 级别的静默 Logger, 供测试使用.
func testLogger() glog.Logger {
	return glog.NewLogger(&glog.Config{
		Level: glog.FatalLevel,
		Cores: []glog.CoreConfig{glog.NewStdCoreConfig()},
	})
}

func newTestApp(t *testing.T, onError ErrorHandler) *App {
	t.Helper()
	a, err := New(Config{Logger: testLogger(), OnError: onError})
	if err != nil {
		t.Fatalf("new app: %v", err)
	}
	return a
}

// TestNewCheckLogger 校验 Logger 必填.
func TestNewCheckLogger(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatalf("expected error when logger is nil")
	}
}

// TestStartSuccess 校验启动流程按序执行并全部成功.
func TestStartSuccess(t *testing.T) {
	a := newTestApp(t, nil)

	var order []string
	err := a.Start(
		Task{Name: "a", Run: func() error { order = append(order, "a"); return nil }},
		Task{Name: "b", Run: func() error { order = append(order, "b"); return nil }},
	)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if strings.Join(order, ",") != "a,b" {
		t.Fatalf("unexpected order: %v", order)
	}
}

// TestStartFailFast 校验启动流程出错立即中断, 返回带步骤名的错误.
func TestStartFailFast(t *testing.T) {
	a := newTestApp(t, nil)

	var order []string
	boom := errors.New("boom")
	err := a.Start(
		Task{Name: "a", Run: func() error { order = append(order, "a"); return nil }},
		Task{Name: "b", Run: func() error { order = append(order, "b"); return boom }},
		Task{Name: "c", Run: func() error { order = append(order, "c"); return nil }},
	)
	if err == nil {
		t.Fatalf("expected error")
	}
	if strings.Join(order, ",") != "a,b" {
		t.Fatalf("expected abort after b, got order: %v", order)
	}
	if !errors.Is(err, boom) {
		t.Fatalf("expected wrapped boom, got: %v", err)
	}
	if !strings.Contains(err.Error(), "start step [b]") {
		t.Fatalf("expected step name in error, got: %v", err)
	}
}

// TestStartPanic 校验启动流程中 panic 被转换为错误并中断.
func TestStartPanic(t *testing.T) {
	a := newTestApp(t, nil)

	var order []string
	err := a.Start(
		Task{Name: "a", Run: func() error { order = append(order, "a"); panic("kaboom") }},
		Task{Name: "b", Run: func() error { order = append(order, "b"); return nil }},
	)
	if err == nil {
		t.Fatalf("expected error from panic")
	}
	if strings.Join(order, ",") != "a" {
		t.Fatalf("expected abort after a, got order: %v", order)
	}
	if !strings.Contains(err.Error(), "start step [a]") || !strings.Contains(err.Error(), "kaboom") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestStopContinueOnError 校验停机流程出错仅通告, 不中断.
func TestStopContinueOnError(t *testing.T) {
	var (
		order   []string
		gotTask Task
		gotErr  error
		callCnt int
	)
	a := newTestApp(t, func(task Task, err error) {
		callCnt++
		gotTask = task
		gotErr = err
	})

	boom := errors.New("boom")
	a.Stop(
		Task{Name: "a", Run: func() error { order = append(order, "a"); return nil }},
		Task{Name: "b", Run: func() error { order = append(order, "b"); return boom }},
		Task{Name: "c", Run: func() error { order = append(order, "c"); return nil }},
	)

	if strings.Join(order, ",") != "a,b,c" {
		t.Fatalf("expected continue through all steps, got order: %v", order)
	}
	if callCnt != 1 {
		t.Fatalf("expected onError called once, got: %d", callCnt)
	}
	if gotTask.Name != "b" {
		t.Fatalf("expected failing task b, got: %s", gotTask.Name)
	}
	if !errors.Is(gotErr, boom) {
		t.Fatalf("expected boom, got: %v", gotErr)
	}
}

// TestStopPanic 校验停机流程中 panic 被通告且不中断.
func TestStopPanic(t *testing.T) {
	var (
		order   []string
		gotTask Task
	)
	a := newTestApp(t, func(task Task, err error) { gotTask = task })

	a.Stop(
		Task{Name: "a", Run: func() error { order = append(order, "a"); panic("kaboom") }},
		Task{Name: "b", Run: func() error { order = append(order, "b"); return nil }},
	)

	if strings.Join(order, ",") != "a,b" {
		t.Fatalf("expected continue through all steps, got order: %v", order)
	}
	if gotTask.Name != "a" {
		t.Fatalf("expected failing task a, got: %s", gotTask.Name)
	}
}

// TestStopDefaultOnError 校验未设置 OnError 时默认走日志且不 panic.
func TestStopDefaultOnError(t *testing.T) {
	a := newTestApp(t, nil)
	a.Stop(Task{Name: "a", Run: func() error { return errors.New("boom") }})
}
