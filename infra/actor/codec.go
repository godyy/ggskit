package actor

import (
	"errors"

	"github.com/godyy/gactor"
	codecc2s "github.com/godyy/ggskit/base/codec/c2s"
	codecs2s "github.com/godyy/ggskit/base/codec/s2s"
	pkgerrors "github.com/pkg/errors"
	"google.golang.org/protobuf/proto"
)

// CodecConfig Actor 数据包编解码器配置.
type CodecConfig struct {
	ProtoRegistry *ProtoRegistry
}

// Codec Actor 数据包编解码器.
type Codec struct {
	*ProtoRegistry
}

// NewCodec 创建 Actor 数据包编解码器.
func NewCodec(cfg *CodecConfig) (*Codec, error) {
	if cfg == nil {
		return nil, errors.New("codec config is nil")
	}
	if cfg.ProtoRegistry == nil {
		return nil, errors.New("proto registry is nil")
	}
	return &Codec{
		ProtoRegistry: cfg.ProtoRegistry,
	}, nil
}

// GetBytes 获取指定容量的字节切片.
func (c *Codec) GetBytes(cap int) []byte {
	return make([]byte, 0, cap)
}

// PutBytes 回收字节切片.
func (c *Codec) PutBytes(b []byte) {
}

// Encode 编码数据包.
// allocator 提供了获取数据包类型和分配数据包切片的功能.
// 根据数据包类型编码 payload, 然后调用 allocator 分配
// 数据包切片, 将编码后的 payload 数据写入数据包切片中.
// 数据包类型包括:
//
//	PacketTypeRawResp, PacketTypeRawPush
//	PacketTypeS2SRpc, PacketTypeS2SRpcResp, PacketTypeS2SCast, PacketTypeS2SForward
func (c *Codec) Encode(allocator gactor.PacketBufAllocator, ph gactor.PacketHead, payload any) (*gactor.Buffer, error) {
	switch ph.PacketType() {
	case gactor.PacketTypeRawResp, gactor.PacketTypeRawPush, gactor.PacketTypeS2SForward:
		p := payload.(*C2SPayload)
		msgBytes, err := proto.Marshal(p.Msg)
		if err != nil {
			return nil, pkgerrors.WithMessagef(err, "marshal msg of pid %d failed", p.PID)
		}
		head := codecc2s.NewHead(p.Pt, p.Seq, p.PID)
		buf, err := allocator(ph, len(head)+len(msgBytes))
		if err != nil {
			return nil, pkgerrors.WithMessagef(err, "alloc buf failed")
		}
		if _, err := buf.Write(head[:]); err != nil {
			return nil, pkgerrors.WithMessage(err, "write head to buf failed")
		}
		if _, err := buf.Write(msgBytes); err != nil {
			return nil, pkgerrors.WithMessage(err, "write msg to buf failed")
		}
		return buf, nil

	case gactor.PacketTypeS2SRpc, gactor.PacketTypeS2SRpcResp, gactor.PacketTypeS2SCast:
		p := payload.(*S2SPayload)
		msgBytes, err := proto.Marshal(p.Msg)
		if err != nil {
			return nil, pkgerrors.WithMessagef(err, "marshal msg of pid %d failed", p.PID)
		}
		buf, err := allocator(ph, codecs2s.PayloadHeadLen+len(msgBytes))
		if err != nil {
			return nil, pkgerrors.WithMessagef(err, "alloc buf failed")
		}
		if err := buf.WriteUint32(uint32(p.PID)); err != nil {
			return nil, pkgerrors.WithMessage(err, "write pid to buf failed")
		}
		if _, err := buf.Write(p.TraceID[:]); err != nil {
			return nil, pkgerrors.WithMessage(err, "write trace id to buf failed")
		}
		if _, err := buf.Write(msgBytes); err != nil {
			return nil, pkgerrors.WithMessage(err, "write msg to buf failed")
		}
		return buf, nil

	default:
		return nil, errors.New("not implemented")
	}
}

// EncodePayload 编码负载数据.
// 根据数据包类型 pt 编码 payload 并生成数据切片返回.
// 数据包类型包括:
//
//	PacketTypeRawPush
//	PacketTypeS2SRpc, PacketTypeS2SCast, PacketTypeS2SForward
func (c *Codec) EncodePayload(pt gactor.PacketType, payload any) ([]byte, error) {
	switch pt {
	case gactor.PacketTypeRawPush, gactor.PacketTypeS2SForward:
		var buffer gactor.Buffer
		p := payload.(*C2SPayload)
		msgBytes, err := proto.Marshal(p.Msg)
		if err != nil {
			return nil, pkgerrors.WithMessagef(err, "marshal msg of pid %d failed", p.PID)
		}
		head := codecc2s.NewHead(p.Pt, p.Seq, p.PID)
		buffer.Grow(len(head) + len(msgBytes))
		if _, err := buffer.Write(head[:]); err != nil {
			return nil, pkgerrors.WithMessage(err, "write head to buf failed")
		}
		if _, err := buffer.Write(msgBytes); err != nil {
			return nil, pkgerrors.WithMessage(err, "write msg to buf failed")
		}
		return buffer.Data(), nil

	case gactor.PacketTypeS2SRpc, gactor.PacketTypeS2SCast:
		p := payload.(*S2SPayload)
		return codecs2s.EncodePayload(c.S2S, p.PID, p.TraceID, p.Msg)
	default:
		return nil, errors.New("not implemented")
	}
}

// DecodePayload 解码负载数据.
// 根据数据包类型 pt 解码 b 中负载数据并填充入 v 指向的对象中.
// 数据包类型包括:
//
//	PacketTypeRawReq
//	PacketTypeS2SRpc, PacketTypeS2SRpcResp, PacketTypeS2SCast
//
// 返回 ErrBytesEscape, 表示 b 中的数据切片被外部劫持, 系统
// 内部将不再自动回收数据切片.
func (c *Codec) DecodePayload(pt gactor.PacketType, b *gactor.Buffer, payload any) error {
	switch pt {
	case gactor.PacketTypeRawReq:
		p := payload.(*C2SPayload)
		var head codecc2s.Head
		if _, err := b.Read(head[:]); err != nil {
			return pkgerrors.WithMessage(err, "read head from buf failed")
		}
		p.Pt = head.GetPt()
		p.Seq = head.GetSeq()
		p.PID = head.GetPid()
		msg, err := c.C2S.Create(p.PID)
		if err != nil {
			return pkgerrors.WithMessagef(err, "msg of pid %d not registered", p.PID)
		}
		if err := proto.Unmarshal(b.UnreadData(), msg); err != nil {
			return pkgerrors.WithMessagef(err, "unmarshal msg of pid %d failed", p.PID)
		}
		p.Msg = msg

	case gactor.PacketTypeS2SRpc, gactor.PacketTypeS2SRpcResp, gactor.PacketTypeS2SCast:
		p := payload.(*S2SPayload)
		pid, traceID, msg, err := codecs2s.DecodePayload(c.S2S, b.UnreadData())
		if err != nil {
			return err
		}
		p.PID = pid
		p.TraceID = traceID
		p.Msg = msg

	default:
		return errors.New("not implemented")
	}

	return nil
}
