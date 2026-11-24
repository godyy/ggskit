package actor

import "github.com/godyy/ggskit/base/trace"

// TraceIDCarrier 承载当前 traceId 的 Actor 行为接口.
// 由项目侧 Actor 实现, 用于在无上下文场景(定时器回调/直接调用)
// 读取并设置 ambient traceId.
type TraceIDCarrier interface {
	// CurrentTraceID 返回当前 Actor 正在处理的 traceId.
	CurrentTraceID() trace.TraceID

	// SetCurrentTraceID 设置当前 Actor 正在处理的 traceId.
	SetCurrentTraceID(trace.TraceID)
}

// setActorTraceID 将 traceId 同步到 Actor ambient(行为需实现 TraceIDCarrier).
func setActorTraceID(a Actor, id trace.TraceID) {
	if a == nil {
		return
	}
	if c, ok := a.Behavior().(TraceIDCarrier); ok {
		c.SetCurrentTraceID(id)
	}
}

// actorTraceID 读取 Actor ambient traceId(行为需实现 TraceIDCarrier).
func actorTraceID(a Actor) trace.TraceID {
	if a == nil {
		return trace.TraceID{}
	}
	if c, ok := a.Behavior().(TraceIDCarrier); ok {
		return c.CurrentTraceID()
	}
	return trace.TraceID{}
}

// actorOrNewTraceID 取 Actor ambient traceId; 缺失时新建 root 并写回,
// 保证同一次无上下文处理(定时器回调/直接调用)中出站 traceId 一致.
func actorOrNewTraceID(a Actor) trace.TraceID {
	if id := actorTraceID(a); id.IsValid() {
		return id
	}
	id := trace.New()
	setActorTraceID(a, id)
	return id
}
