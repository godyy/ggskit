package actor

import (
	"context"
	"time"

	"github.com/godyy/gactor"
	codecc2s "github.com/godyy/ggskit/base/codec/c2s"
	"github.com/godyy/ggskit/base/protocol"
	"github.com/godyy/ggskit/base/trace"
	"github.com/godyy/gutils/container/kv"
	"google.golang.org/protobuf/proto"
)

// Context
type Context = gactor.Context

// ContextSuspender
type ContextSuspender = gactor.ContextSuspender

// ContextFuncArgs
type ContextFuncArgs = gactor.ContextFuncArgs

// ContextFunc
type ContextFunc = gactor.ContextFunc

// CtxK 上下文kv的key.
type CtxK[V any] = kv.K[V]

// NewCtxK 创建上下文kv的key.
func NewCtxK[V any](s string) CtxK[V] {
	return kv.NewK[V](s)
}

// CtxKSet 通过CtxK设置Value.
func CtxKSet[V any](ctx *Context, k CtxK[V], v V) {
	ctx.Set(k, v)
}

// CtxKGet 通过CtxK获取Value.
func CtxKGet[V any](ctx *Context, k CtxK[V]) (v V, exists bool) {
	var vv any
	vv, exists = ctx.Get(k)
	if exists {
		v = vv.(V)
	}
	return
}

// CtxKMust 通过CtxK获取Value, 若不存在则panic.
func CtxKMust[V any](ctx *Context, k CtxK[V]) V {
	return kv.Must(ctx, k)
}

// CtxActor 获取上下文中的 Actor, 泛型支持.
func CtxActor[Actor ActorBehavior](ctx *Context) Actor {
	return ctx.Actor().Behavior().(Actor)
}

// CtxActorModule 获取上下文中的 Actor 模块, 泛型支持.
func CtxActorModule[M Module](ctx *Context, autoCreate bool) M {
	return GetActorModule[M](ctx.Actor().Behavior().(ActorWithModule), autoCreate)
}

// ctxKSeq	 用于存储请求序号的key.
var ctxKSeq = NewCtxK[uint32]("req_seq")

// ctxKTraceID 用于存储链路追踪ID的key.
var ctxKTraceID = NewCtxK[trace.TraceID]("trace_id")

// CtxTraceID 获取上下文中的链路追踪ID.
func CtxTraceID(ctx *Context) trace.TraceID {
	id, _ := CtxKGet(ctx, ctxKTraceID)
	return id
}

// setCtxTraceID 设置上下文中的链路追踪ID, 并同步到 Actor ambient.
func setCtxTraceID(ctx *Context, id trace.TraceID) {
	CtxKSet(ctx, ctxKTraceID, id)
	setActorTraceID(ctx.Actor(), id)
}

// ctxOrNewTraceID 取上下文 traceId; 缺失时兜底新建并写回, 保证出站始终携带有效 traceId.
func ctxOrNewTraceID(ctx *Context) trace.TraceID {
	if id := CtxTraceID(ctx); id.IsValid() {
		return id
	}
	id := trace.New()
	setCtxTraceID(ctx, id)
	return id
}

// ContextSugarUtil 上下文语法糖工具.
type ContextSugarUtil struct {
	*ProtoRegistry
}

// NewContextSugarUtil 创建上下文语法糖工具.
func NewContextSugarUtil(protoRegistry *ProtoRegistry) *ContextSugarUtil {
	return &ContextSugarUtil{
		ProtoRegistry: protoRegistry,
	}
}

// Decode 解码请求消息.
func (h *ContextSugarUtil) Decode(ctx *Context) (protocol.PID, proto.Message, error) {
	if ctx.RequestType() == gactor.RequestTypeReq {
		var payload C2SPayload
		if err := ctx.Decode(&payload); err != nil {
			return 0, nil, err
		}
		CtxKSet(ctx, ctxKSeq, payload.Seq)
		// C2S 请求是本侧链路的起点, 在此创建 root traceId.
		setCtxTraceID(ctx, trace.New())
		return payload.PID, payload.Msg, nil
	} else {
		var payload S2SPayload
		if err := ctx.Decode(&payload); err != nil {
			return 0, nil, err
		}
		// 继承上游 traceId; 上游未携带时兜底新建 root.
		id := payload.TraceID
		if !id.IsValid() {
			id = trace.New()
		}
		setCtxTraceID(ctx, id)
		return payload.PID, payload.Msg, nil
	}
}

// Reply 回复.
func (h *ContextSugarUtil) Reply(ctx *Context, reply proto.Message) error {
	if ctx.RequestType() == gactor.RequestTypeReq {
		seq := CtxKMust(ctx, ctxKSeq)
		payload, err := NewC2SPayload(codecc2s.PtResp, seq, reply, h.C2S)
		if err != nil {
			return err
		}
		return ctx.Reply(&payload)
	} else {
		payload, err := NewS2SPayload(reply, ctxOrNewTraceID(ctx), h.S2S)
		if err != nil {
			return err
		}
		return ctx.Reply(&payload)
	}
}

// RPCWithDeadline
func (h *ContextSugarUtil) RPCWithDeadline(ctx *Context, to ActorUID, args proto.Message, deadline time.Time) (proto.Message, error) {
	var (
		argsPayload  S2SPayload
		replyPayload S2SPayload
		err          error
	)

	argsPayload, err = NewS2SPayload(args, ctxOrNewTraceID(ctx), h.S2S)
	if err != nil {
		return nil, err
	}

	err = ctx.RPCWithDeadline(to, &argsPayload, &replyPayload, deadline)
	if err != nil {
		return nil, err
	}

	return replyPayload.Msg, nil
}

// RPCWithTimeout
func (h *ContextSugarUtil) RPCWithTimeout(ctx *Context, to ActorUID, args proto.Message, timeout time.Duration) (proto.Message, error) {
	return h.RPCWithDeadline(ctx, to, args, time.Now().Add(timeout))
}

// RPC
func (h *ContextSugarUtil) RPC(ctx *Context, to ActorUID, args proto.Message) (proto.Message, error) {
	var (
		argsPayload  S2SPayload
		replyPayload S2SPayload
		err          error
	)

	argsPayload, err = NewS2SPayload(args, ctxOrNewTraceID(ctx), h.S2S)
	if err != nil {
		return nil, err
	}

	err = ctx.RPC(to, &argsPayload, &replyPayload)
	if err != nil {
		return nil, err
	}

	return replyPayload.Msg, nil
}

// RPCWithContext
func (h *ContextSugarUtil) RPCWithContext(ctx *Context, cctx context.Context, to ActorUID, args proto.Message) (proto.Message, error) {
	var (
		argsPayload  S2SPayload
		replyPayload S2SPayload
		err          error
	)

	argsPayload, err = NewS2SPayload(args, ctxOrNewTraceID(ctx), h.S2S)
	if err != nil {
		return nil, err
	}

	err = ctx.RPCWithContext(cctx, to, &argsPayload, &replyPayload)
	if err != nil {
		return nil, err
	}

	return replyPayload.Msg, nil
}

// ContextRPCResp 上下文 RPC 响应.
type ContextRPCResp struct {
	Ctx   *Context      // 上下文.
	CbCtx any           // 回调上下文.
	Reply proto.Message // 回复消息.
	Err   error         // 错误.
}

// ContextAsyncRPCFunc 上下文异步 RPC 回调.
type ContextAsyncRPCFunc func(resp ContextRPCResp)

// cbctxContextAsyncRPC 上下文异步 RPC 回调上下文.
// traceID 用于在回调恢复时还原链路追踪ID.
func cbctxContextAsyncRPC(cb ContextAsyncRPCFunc, cbctx any, traceID trace.TraceID) *kv.M {
	return gactor.NewCbCtx(cbctxKeyCb, cb, cbctxKeyCbCtx, cbctx, cbctxKeyTraceID, traceID)
}

// contextAsyncRPCCallback 上下文异步 RPC 回调.
func contextAsyncRPCCallback(ctx *Context, resp gactor.RPCResp) {
	cbctx := resp.Ctx().(*kv.M)
	defer gactor.CbCtxRelease(cbctx)
	cb := kv.Must(cbctx, cbctxKeyCb).(ContextAsyncRPCFunc)
	innerCbCtx := kv.Must(cbctx, cbctxKeyCbCtx)
	// 恢复发起异步 RPC 时的链路追踪ID.
	setCtxTraceID(ctx, kv.Must(cbctx, cbctxKeyTraceID))

	if err := resp.Err(); err != nil {
		cb(ContextRPCResp{Ctx: ctx, CbCtx: innerCbCtx, Reply: nil, Err: err})
		return
	}

	var replyPayload S2SPayload
	if err := resp.DecodeReply(&replyPayload); err != nil {
		cb(ContextRPCResp{Ctx: ctx, CbCtx: innerCbCtx, Reply: nil, Err: err})
		return
	}

	cb(ContextRPCResp{Ctx: ctx, CbCtx: innerCbCtx, Reply: replyPayload.Msg, Err: nil})
}

// AsyncRPCWithDeadline
func (h *ContextSugarUtil) AsyncRPCWithDeadline(ctx *Context, to ActorUID, args proto.Message, cb ContextAsyncRPCFunc, cbctx any, deadline time.Time) error {
	traceID := ctxOrNewTraceID(ctx)
	argsPayload, err := NewS2SPayload(args, traceID, h.S2S)
	if err != nil {
		return err
	}

	cbctx = cbctxContextAsyncRPC(cb, cbctx, traceID)
	if err := ctx.AsyncRPCWithDeadline(to, &argsPayload, contextAsyncRPCCallback, cbctx, deadline); err != nil {
		gactor.CbCtxRelease(cbctx.(*kv.M))
		return err
	}
	return nil
}

// AsyncRPCWithTimeout
func (h *ContextSugarUtil) AsyncRPCWithTimeout(ctx *Context, to ActorUID, args proto.Message, cb ContextAsyncRPCFunc, cbctx any, timeout time.Duration) error {
	return h.AsyncRPCWithDeadline(ctx, to, args, cb, cbctx, time.Now().Add(timeout))
}

// AsyncRPC
func (h *ContextSugarUtil) AsyncRPC(ctx *Context, to ActorUID, args proto.Message, cb ContextAsyncRPCFunc, cbctx any) error {
	traceID := ctxOrNewTraceID(ctx)
	argsPayload, err := NewS2SPayload(args, traceID, h.S2S)
	if err != nil {
		return err
	}

	cbctx = cbctxContextAsyncRPC(cb, cbctx, traceID)
	if err := ctx.AsyncRPC(to, &argsPayload, contextAsyncRPCCallback, cbctx); err != nil {
		gactor.CbCtxRelease(cbctx.(*kv.M))
		return err
	}
	return nil
}

// AsyncRPCWithContext
func (h *ContextSugarUtil) AsyncRPCWithContext(ctx *Context, cctx context.Context, to ActorUID, args proto.Message, cb ContextAsyncRPCFunc, cbctx any) error {
	traceID := ctxOrNewTraceID(ctx)
	argsPayload, err := NewS2SPayload(args, traceID, h.S2S)
	if err != nil {
		return err
	}

	cbctx = cbctxContextAsyncRPC(cb, cbctx, traceID)
	if err := ctx.AsyncRPCWithContext(cctx, to, &argsPayload, contextAsyncRPCCallback, cbctx); err != nil {
		gactor.CbCtxRelease(cbctx.(*kv.M))
		return err
	}
	return nil
}

// cbctxContextAsyncCall 创建上下文异步调用回调上下文.
// traceID 用于在回调恢复时还原链路追踪ID.
func cbctxContextAsyncCall(cb ContextFunc, cbctx any, traceID trace.TraceID) *kv.M {
	return gactor.NewCbCtx(cbctxKeyCb, cb, cbctxKeyCbCtx, cbctx, cbctxKeyTraceID, traceID)
}

// contextAsyncCallCallback 上下文异步调用回调.
func contextAsyncCallCallback(args ContextFuncArgs) {
	cbctx := args.CbCtx.(*kv.M)
	defer gactor.CbCtxRelease(cbctx)
	cb := kv.Must(cbctx, cbctxKeyCb).(ContextFunc)
	innerCbCtx := kv.Must(cbctx, cbctxKeyCbCtx)
	// 恢复发起异步调用时的链路追踪ID.
	setCtxTraceID(args.Ctx, kv.Must(cbctx, cbctxKeyTraceID))

	cb(ContextFuncArgs{Ctx: args.Ctx, CbCtx: innerCbCtx, Value: args.Value, Err: args.Err})
}

// AsyncCall 基于 Context 的异步调用.
// cbctx 为回调上下文, 会随回调参数原样返回.
// 回调恢复时还原发起时的链路追踪ID, 保证异步链路上的 traceId 连续.
func (h *ContextSugarUtil) AsyncCall(ctx *Context, f ContextFunc, cbctx any, timeout time.Duration) (gactor.ActorAsyncCaller, error) {
	cbctx = cbctxContextAsyncCall(f, cbctx, ctxOrNewTraceID(ctx))
	caller, err := ctx.AsyncCall(contextAsyncCallCallback, cbctx, timeout)
	if err != nil {
		gactor.CbCtxRelease(cbctx.(*kv.M))
		return nil, err
	}
	return caller, nil
}

// Cast
func (h *ContextSugarUtil) Cast(ctx *Context, to ActorUID, msg proto.Message) error {
	payload, err := NewS2SPayload(msg, ctxOrNewTraceID(ctx), h.S2S)
	if err != nil {
		return err
	}
	return ctx.Cast(to, payload)
}
