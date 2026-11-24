package s2s

import (
	"encoding/binary"
	"fmt"

	"github.com/godyy/ggskit/base/protocol"
	"github.com/godyy/ggskit/base/trace"
	pkgerrors "github.com/pkg/errors"
	"google.golang.org/protobuf/proto"
)

const (
	pidLen = 4 // 协议ID字节长度.

	// PayloadHeadLen 负载头长度: 协议ID + TraceID.
	PayloadHeadLen = pidLen + trace.TraceIDLen
)

// ProtoRegistry 提供 S2S 编解码所需的协议注册能力.
type ProtoRegistry interface {
	GetPid(msg proto.Message) (protocol.PID, bool)
	Create(pid protocol.PID) (proto.Message, error)
	Check(pid protocol.PID, msg proto.Message) error
}

// EncodePayload 编码负载数据.
// 负载格式: [协议ID 4B][TraceID 16B][proto].
func EncodePayload(reg ProtoRegistry, pid protocol.PID, traceID trace.TraceID, msg proto.Message) ([]byte, error) {
	if err := reg.Check(pid, msg); err != nil {
		return nil, err
	}
	msgBytes, err := proto.Marshal(msg)
	if err != nil {
		return nil, pkgerrors.WithMessagef(err, "marshal msg of pid %d failed", pid)
	}
	payload := make([]byte, PayloadHeadLen+len(msgBytes))
	binary.BigEndian.PutUint32(payload, uint32(pid))
	copy(payload[pidLen:PayloadHeadLen], traceID[:])
	copy(payload[PayloadHeadLen:], msgBytes)
	return payload, nil
}

// DecodePayload 解码负载数据.
func DecodePayload(reg ProtoRegistry, p []byte) (protocol.PID, trace.TraceID, proto.Message, error) {
	if len(p) < PayloadHeadLen {
		return 0, trace.TraceID{}, nil, fmt.Errorf("payload len %d must >= %d", len(p), PayloadHeadLen)
	}

	pid := protocol.PID(binary.BigEndian.Uint32(p))
	var traceID trace.TraceID
	copy(traceID[:], p[pidLen:PayloadHeadLen])

	msg, err := reg.Create(pid)
	if err != nil {
		return 0, trace.TraceID{}, nil, pkgerrors.WithMessagef(err, "msg of pid %d not registered", pid)
	}
	if err := proto.Unmarshal(p[PayloadHeadLen:], msg); err != nil {
		return 0, trace.TraceID{}, nil, pkgerrors.WithMessagef(err, "unmarshal msg of pid %d failed", pid)
	}
	return pid, traceID, msg, nil
}
