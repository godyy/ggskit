// Package app 提供应用启动与停机流程的编排能力.
//
// 启动流程按传入顺序依次执行, 任一步骤出错立即中断;
// 停机流程按传入顺序依次执行, 单步出错仅通过回调通告, 不中断整体流程.
package app

import (
	"errors"
	"fmt"

	"github.com/godyy/glog"
	pkgerrors "github.com/pkg/errors"
)

// Task 启动/停机流程中的单个步骤.
type Task struct {
	// Name 步骤名称, 用于日志与错误上下文.
	Name string

	// Run 步骤执行函数.
	Run func() error
}

// ErrorHandler 停机流程中步骤出错时的通告回调.
type ErrorHandler func(task Task, err error)

// Config App 配置.
type Config struct {
	// Logger 日志记录器, 必填.
	Logger glog.Logger

	// OnError 停机流程中步骤出错的通知回调, 可选.
	// 未设置时仅通过 Logger 记录错误.
	OnError ErrorHandler
}

func (c *Config) check() error {
	if c.Logger == nil {
		return errors.New("logger is nil")
	}
	return nil
}

// App 应用启动与停机流程编排器.
type App struct {
	logger  glog.Logger  // 日志记录器
	onError ErrorHandler // 停机步骤出错回调
}

// New 构造 App.
func New(cfg Config) (*App, error) {
	if err := cfg.check(); err != nil {
		return nil, err
	}

	a := &App{
		logger:  cfg.Logger,
		onError: cfg.OnError,
	}
	// 未指定错误回调时, 默认通过日志记录.
	if a.onError == nil {
		a.onError = func(task Task, err error) {
			a.logger.Errorf("stop step [%s] failed, %v", task.Name, err)
		}
	}
	return a, nil
}

// Start 按序执行启动流程.
// 任一步骤返回错误或发生 panic 时立即中断, 并返回带步骤名的错误.
func (a *App) Start(tasks ...Task) error {
	for _, task := range tasks {
		if err := runTask(task); err != nil {
			return pkgerrors.WithMessagef(err, "start step [%s]", task.Name)
		}
		a.logger.Infof("start step [%s] ok", task.Name)
	}
	return nil
}

// Stop 按序执行停机流程.
// 任一步骤出错或发生 panic 时不中断, 通过 ErrorHandler 通告后继续执行后续步骤.
func (a *App) Stop(tasks ...Task) {
	for _, task := range tasks {
		if err := runTask(task); err != nil {
			a.onError(task, err)
			continue
		}
		a.logger.Infof("stop step [%s] ok", task.Name)
	}
}

// runTask 执行单个步骤, 将 panic 转换为错误返回, 避免终止整个流程.
func runTask(task Task) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return task.Run()
}
