package actor

import (
	"context"
	"time"

	"github.com/godyy/gactor"
	codecc2s "github.com/godyy/ggskit/base/codec/c2s"
	"github.com/godyy/ggskit/base/trace"
	"github.com/godyy/gutils/container/kv"
	"google.golang.org/protobuf/proto"
)

// Actor
type Actor = gactor.Actor

// CActor
type CActor = gactor.CActor

// ActorBehavior
type ActorBehavior interface {
	gactor.ActorBehavior

	// GetActor 获取Actor实例.
	GetActor() Actor
}

// CActorBehavior
type CActorBehavior interface {
	ActorBehavior

	// GetCActor 获取CActor实例.
	GetCActor() CActor
}

// ActorID.
type ActorID = gactor.ActorID

// ActorUID
type ActorUID = gactor.ActorUID

// ToActor 将 Actor 转换为指定行为的 Actor.
func ToActor[AB ActorBehavior](actor Actor) AB {
	return actor.Behavior().(AB)
}

// ActorSugarUtil Actor语法糖工具.
type ActorSugarUtil struct {
	*ProtoRegistry
}

// NewActorSugarUtil 创建Actor语法糖工具.
func NewActorSugarUtil(protoReg *ProtoRegistry) *ActorSugarUtil {
	return &ActorSugarUtil{
		ProtoRegistry: protoReg,
	}
}

// PushRawMessage 向客户端推送消息.
func (h *ActorSugarUtil) PushRawMessage(actor CActor, msg proto.Message) error {
	payload, err := NewC2SPayload(codecc2s.PtPush, 0, msg, h.C2S)
	if err != nil {
		return err
	}
	return actor.PushRawMessage(&payload)
}

// RPCWithDeadline 向 to 指向的 Actor 发起 RPC 调用.
// deadline 为超时时间.
func (h *ActorSugarUtil) RPCWithDeadline(actor Actor, to ActorUID, args proto.Message, deadline time.Time) (proto.Message, error) {
	var (
		argsPayload  S2SPayload
		replyPayload S2SPayload
		err          error
	)

	argsPayload, err = NewS2SPayload(args, actorOrNewTraceID(actor), h.S2S)
	if err != nil {
		return nil, err
	}

	if err := actor.RPCWithDeadline(to, &argsPayload, &replyPayload, deadline); err != nil {
		return nil, err
	}

	return replyPayload.Msg, nil
}

// RPCWithTimeout 向 to 指向的 Actor 发起 RPC 调用.
// timeout 为超时间隔.
func (h *ActorSugarUtil) RPCWithTimeout(actor Actor, to ActorUID, args proto.Message, timeout time.Duration) (proto.Message, error) {
	return h.RPCWithDeadline(actor, to, args, time.Now().Add(timeout))
}

// RPC 向 to 指向的 Actor 发起 RPC 调用.
// 使用配置的默认超时间隔.
func (h *ActorSugarUtil) RPC(actor Actor, to ActorUID, args proto.Message) (proto.Message, error) {
	var (
		argsPayload  S2SPayload
		replyPayload S2SPayload
		err          error
	)

	argsPayload, err = NewS2SPayload(args, actorOrNewTraceID(actor), h.S2S)
	if err != nil {
		return nil, err
	}

	if err := actor.RPC(to, &argsPayload, &replyPayload); err != nil {
		return nil, err
	}

	return replyPayload.Msg, nil
}

// RPCWithContext 向 to 指向的 Actor 发起 RPC 调用.
// 超时 deadline 从 ctx 获取，若未设置, 使用默认超时时间.
func (h *ActorSugarUtil) RPCWithContext(ctx context.Context, actor Actor, to ActorUID, args proto.Message) (proto.Message, error) {
	var (
		argsPayload  S2SPayload
		replyPayload S2SPayload
		err          error
	)

	argsPayload, err = NewS2SPayload(args, actorOrNewTraceID(actor), h.S2S)
	if err != nil {
		return nil, err
	}

	if err := actor.RPCWithContext(ctx, to, &argsPayload, &replyPayload); err != nil {
		return nil, err
	}

	return replyPayload.Msg, nil
}

// ActorRPCResp Actor RPC 响应.
type ActorRPCResp struct {
	Actor Actor         // Actor.
	CbCtx any           // 回调上下文.
	Reply proto.Message // 回复消息.
	Err   error         // 错误.
}

// ActorAsyncRPCFunc Actor异步RPC回调.
type ActorAsyncRPCFunc func(resp ActorRPCResp)

// cbctxActorAsyncRPC 创建异步RPC回调上下文.
// traceID 用于在回调恢复时还原链路追踪ID.
func cbctxActorAsyncRPC(cb ActorAsyncRPCFunc, cbctx any, traceID trace.TraceID) *kv.M {
	return gactor.NewCbCtx(cbctxKeyCb, cb, cbctxKeyCbCtx, cbctx, cbctxKeyTraceID, traceID)
}

// actorAsyncRPCCallback Actor异步RPC回调.
func actorAsyncRPCCallback(actor Actor, resp gactor.RPCResp) {
	cbctx := resp.Ctx().(*kv.M)
	defer gactor.CbCtxRelease(cbctx)
	cb := kv.Must(cbctx, cbctxKeyCb).(ActorAsyncRPCFunc)
	innerCbCtx := kv.Must(cbctx, cbctxKeyCbCtx)
	// 恢复发起异步 RPC 时的链路追踪ID到 Actor ambient.
	setActorTraceID(actor, kv.Must(cbctx, cbctxKeyTraceID))

	if err := resp.Err(); err != nil {
		cb(ActorRPCResp{Actor: actor, CbCtx: innerCbCtx, Reply: nil, Err: err})
		return
	}

	var replyPayload S2SPayload
	if err := resp.DecodeReply(&replyPayload); err != nil {
		cb(ActorRPCResp{Actor: actor, CbCtx: innerCbCtx, Reply: nil, Err: err})
		return
	}

	cb(ActorRPCResp{Actor: actor, CbCtx: innerCbCtx, Reply: replyPayload.Msg, Err: nil})
}

// AsyncRPCWithDeadline 向 to 指向的 Actor 发起异步 RPC 调用.
// deadline 为超时时间.
func (h *ActorSugarUtil) AsyncRPCWithDeadline(actor Actor, to ActorUID, args proto.Message, cb ActorAsyncRPCFunc, cbctx any, deadline time.Time) error {
	traceID := actorOrNewTraceID(actor)
	argsPayload, err := NewS2SPayload(args, traceID, h.S2S)
	if err != nil {
		return err
	}

	cbctx = cbctxActorAsyncRPC(cb, cbctx, traceID)
	if err := actor.AsyncRPCWithDeadline(to, &argsPayload, actorAsyncRPCCallback, cbctx, deadline); err != nil {
		gactor.CbCtxRelease(cbctx.(*kv.M))
		return err
	}
	return nil
}

// AsyncRPCWithTimeout 向 to 指向的 Actor 发起异步 RPC 调用.
// timeout 为超时间隔.
func (h *ActorSugarUtil) AsyncRPCWithTimeout(actor Actor, to ActorUID, args proto.Message, cb ActorAsyncRPCFunc, cbctx any, timeout time.Duration) error {
	return h.AsyncRPCWithDeadline(actor, to, args, cb, cbctx, time.Now().Add(timeout))
}

// AsyncRPC 向 to 指向的 Actor 发起异步 RPC 调用.
// 使用配置的默认超时间隔.
func (h *ActorSugarUtil) AsyncRPC(actor Actor, to ActorUID, args proto.Message, cb ActorAsyncRPCFunc, cbctx any) error {
	traceID := actorOrNewTraceID(actor)
	argsPayload, err := NewS2SPayload(args, traceID, h.S2S)
	if err != nil {
		return err
	}

	cbctx = cbctxActorAsyncRPC(cb, cbctx, traceID)
	if err := actor.AsyncRPC(to, &argsPayload, actorAsyncRPCCallback, cbctx); err != nil {
		gactor.CbCtxRelease(cbctx.(*kv.M))
		return err
	}
	return nil
}

// AsyncRPCWithContext 向 to 指向的 Actor 发起异步 RPC 调用.
// 超时 deadline 从 ctx 获取，若未设置, 使用默认超时时间.
func (h *ActorSugarUtil) AsyncRPCWithContext(ctx context.Context, actor Actor, to ActorUID, args proto.Message, cb ActorAsyncRPCFunc, cbctx any) error {
	traceID := actorOrNewTraceID(actor)
	argsPayload, err := NewS2SPayload(args, traceID, h.S2S)
	if err != nil {
		return err
	}
	cbctx = cbctxActorAsyncRPC(cb, cbctx, traceID)
	if err := actor.AsyncRPCWithContext(ctx, to, &argsPayload, actorAsyncRPCCallback, cbctx); err != nil {
		gactor.CbCtxRelease(cbctx.(*kv.M))
		return err
	}
	return nil
}

// cbctxActorAsyncCall 创建异步调用回调上下文.
// traceID 用于在回调恢复时还原链路追踪ID.
func cbctxActorAsyncCall(cb gactor.ActorFunc, cbctx any, traceID trace.TraceID) *kv.M {
	return gactor.NewCbCtx(cbctxKeyCb, cb, cbctxKeyCbCtx, cbctx, cbctxKeyTraceID, traceID)
}

// actorAsyncCallCallback Actor 异步调用回调.
func actorAsyncCallCallback(args gactor.ActorFuncArgs) {
	cbctx := args.CbCtx.(*kv.M)
	defer gactor.CbCtxRelease(cbctx)
	cb := kv.Must(cbctx, cbctxKeyCb).(gactor.ActorFunc)
	innerCbCtx := kv.Must(cbctx, cbctxKeyCbCtx)
	// 恢复发起异步调用时的链路追踪ID到 Actor ambient.
	setActorTraceID(args.Actor, kv.Must(cbctx, cbctxKeyTraceID))

	cb(gactor.ActorFuncArgs{Actor: args.Actor, CbCtx: innerCbCtx, Value: args.Value, Err: args.Err})
}

// AsyncCall 基于 Actor 的异步调用.
// cbctx 为回调上下文, 会随回调参数原样返回.
// 回调恢复时还原发起时的链路追踪ID, 保证异步链路上的 traceId 连续.
func (h *ActorSugarUtil) AsyncCall(actor Actor, f gactor.ActorFunc, cbctx any, timeout time.Duration) (gactor.ActorAsyncCaller, error) {
	cbctx = cbctxActorAsyncCall(f, cbctx, actorOrNewTraceID(actor))
	caller, err := actor.AsyncCall(actorAsyncCallCallback, cbctx, timeout)
	if err != nil {
		gactor.CbCtxRelease(cbctx.(*kv.M))
		return nil, err
	}
	return caller, nil
}

// Cast 向 to 指向的 Actor 投递消息.
// payload 为投递的负载消息.
func (h *ActorSugarUtil) Cast(actor Actor, to ActorUID, payload proto.Message) error {
	s2sPayload, err := NewS2SPayload(payload, actorOrNewTraceID(actor), h.S2S)
	if err != nil {
		return err
	}

	return actor.Cast(to, &s2sPayload)
}
