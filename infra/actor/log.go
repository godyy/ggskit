package actor

import (
	"github.com/godyy/ggskit/base/trace"
	"github.com/godyy/glog"
	"go.uber.org/zap"
)

// logFieldTraceID 日志中链路追踪ID的字段名.
const logFieldTraceID = "trace_id"

// LogFieldTraceID 将 traceId 转换为日志字段.
func LogFieldTraceID(id trace.TraceID) zap.Field {
	return zap.String(logFieldTraceID, id.String())
}

// LogWithTraceID 基于 traceId 派生带 trace_id 字段的子 logger.
// logger 为空或 traceId 无效时原样返回.
func LogWithTraceID(l glog.Logger, id trace.TraceID) glog.Logger {
	if l == nil || id.IsZero() {
		return l
	}
	return l.WithFields(LogFieldTraceID(id))
}

// ActorLogWithTraceID 基于 Actor ambient traceId 派生带 trace_id 字段的子 logger.
func ActorLogWithTraceID(l glog.Logger, a Actor) glog.Logger {
	return LogWithTraceID(l, actorTraceID(a))
}

// ContextLogWithTraceID 基于 Context 中的 traceId 派生带 trace_id 字段的子 logger.
func ContextLogWithTraceID(l glog.Logger, ctx *Context) glog.Logger {
	return LogWithTraceID(l, CtxTraceID(ctx))
}
