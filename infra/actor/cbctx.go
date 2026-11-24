package actor

import (
	"github.com/godyy/ggskit/base/trace"
	"github.com/godyy/gutils/container/kv"
)

var (
	cbctxKeyCb      = kv.NewK[any]("cb")                 // 回调函数.
	cbctxKeyCbCtx   = kv.NewK[any]("cbctx")              // 回调函数上下文.
	cbctxKeyTraceID = kv.NewK[trace.TraceID]("trace_id") // 回调链路追踪ID.
)
