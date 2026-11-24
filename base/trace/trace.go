// Package trace 提供基于 W3C Trace Context 的 128 位随机 TraceID.
//
// 采用与主流(OpenTelemetry / W3C traceparent)一致的方案:
// 128 位随机数, 不依赖节点 ID, 不做采样, 仅用于日志/链路串联.
package trace

import (
	"encoding/binary"
	"encoding/hex"
	"math/rand/v2"
)

// TraceIDLen TraceID 字节长度.
// 与 W3C Trace Context 的 trace-id 对齐, 固定 16 字节(128 位).
const TraceIDLen = 16

// TraceID 128 位追踪 ID, 用于串联跨 Actor/节点的调用链.
type TraceID [TraceIDLen]byte

// New 生成一个随机的 TraceID.
//
// 使用 128 位随机数保证唯一性, 无需节点 ID 参与协调, 也不做采样;
// 随机源为并发安全且无锁, 适合游戏请求等热点路径.
func New() TraceID {
	var id TraceID
	for {
		binary.BigEndian.PutUint64(id[:8], rand.Uint64())
		binary.BigEndian.PutUint64(id[8:], rand.Uint64())
		// W3C 规定全零为无效 trace-id, 概率极低, 命中则重新生成.
		if id.IsValid() {
			return id
		}
	}
}

// IsValid 是否为有效 TraceID(非全零).
func (id TraceID) IsValid() bool {
	return id != TraceID{}
}

// IsZero 是否为零值(表示未设置).
func (id TraceID) IsZero() bool {
	return id == TraceID{}
}

// String 返回 32 位小写十六进制表示, 便于日志输出.
func (id TraceID) String() string {
	var buf [TraceIDLen * 2]byte
	hex.Encode(buf[:], id[:])
	return string(buf[:])
}
