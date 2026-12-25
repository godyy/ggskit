package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"time"

	"github.com/godyy/gcluster/center"
	"github.com/godyy/glog"
	pkgerrors "github.com/pkg/errors"
	etcdv3 "go.etcd.io/etcd/client/v3"
)

// ErrNodeNotFound 节点未找到错误.
var ErrNodeNotFound = errors.New("node not found")

// ErrNodeAlreadyRegistered 节点ID已被其它实例注册.
// 用于节点ID唯一性守卫: 同一 nodeID 在集群内同一时刻只能有一个存活实例.
var ErrNodeAlreadyRegistered = errors.New("node already registered")

// Node 节点信息.
type Node struct {
	Category string `json:"category"`        // 节点种类.
	Name     string `json:"name"`            // 名称.
	Addr     string `json:"addr"`            // 节点集群内通信地址.
	Extra    []byte `json:"extra,omitempty"` // 扩展元数据原始字节(线上/跨节点传输用).

	// extra 扩展元数据的类型化对象, 不参与序列化.
	// 可由 GetExtra 取回原地修改, 由 SetExtra 整体设置.
	extra any
}

// NewNode 创建节点信息.
func NewNode(category, name, addr string) *Node {
	return &Node{
		Category: category,
		Name:     name,
		Addr:     addr,
	}
}

// checkValid 检查节点是否有效.
func (n *Node) checkValid() error {
	if n == nil {
		return errors.New("node is nil")
	}
	if n.Category == "" {
		return errors.New("node category is empty")
	}
	if n.Name == "" {
		return errors.New("node name is empty")
	}
	if n.Addr == "" {
		return errors.New("node addr is empty")
	}
	return nil
}

// GetNodeId 节点ID.
func (n *Node) GetNodeId() string {
	return MakeNodeID(n.Category, n.Name)
}

// GetNodeAddr 获取节点地址.
func (n *Node) GetNodeAddr() string {
	return n.Addr
}

// GetExtra 返回节点扩展元数据的类型化对象.
// 返回的是节点自身持有的实例(不是克隆), 可原地修改; 修改后需经 UpdateSelf 持久化.
func (n *Node) GetExtra() any {
	return n.extra
}

// SetExtra 设置节点扩展元数据的类型化对象.
func (n *Node) SetExtra(v any) {
	n.extra = v
}

// NodeExtraAs 将节点扩展元数据断言为类型 T.
func NodeExtraAs[T any](n *Node) (T, bool) {
	var zero T
	if n == nil {
		return zero, false
	}
	v, ok := n.extra.(T)
	return v, ok
}

// String 节点信息字符串表示.
func (n *Node) String() string {
	if len(n.Extra) > 0 {
		return fmt.Sprintf("{Category:%s, Name:%s, Addr:%s, Extra:%s}", n.Category, n.Name, n.Addr, string(n.Extra))
	}
	return fmt.Sprintf("{Category:%s, Name:%s, Addr:%s}", n.Category, n.Name, n.Addr)
}

// NodeIDSep 节点ID分隔符.
const NodeIDSep = "/"

// MakeNodeID 生成节点ID.
func MakeNodeID(category, name string) string {
	return category + NodeIDSep + name
}

// ParseNodeID 解析节点ID.
func ParseNodeID(nodeId string) (category, name string, ok bool) {
	return strings.Cut(nodeId, NodeIDSep)
}

const (
	dialTimeout          = time.Second * 5  // 默认拨号超时
	dialKeepAliveTime    = time.Second * 30 // 默认保持连接活跃间隔时间
	dialKeepAliveTimeout = time.Second * 5  // 默认保持连接活跃超时时间
	leaseTTL             = int64(15)        // 默认租约存活时间(秒)

	checkAliveTimeout = 1 * time.Second  // 检查租约是否存活超时
	opTimeout         = time.Second * 5  // 默认操作超时时间
	syncNodesTimeout  = 10 * time.Second // 默认同步节点超时时间
)

// CenterConfig 集群中心配置.
type CenterConfig struct {
	// EndPoints etcd 节点地址列表.
	EndPoints []string

	// Root etcd 根路径.
	Root string

	// WatchPrefix 监听用的路径前缀.
	// 最终的监听路径为 root+WatchPrefix.
	WatchPrefix string

	// Self 自身节点信息.
	Self *Node

	// ExtraParser 扩展元数据解析回调: 按节点 category 把 Node.Extra 原始字节解析为业务对象.
	// 可为 nil, 表示不做解析(GetExtra 返回 nil).
	ExtraParser func(category string, data []byte) (any, error)

	// ExtraSerializer 扩展元数据序列化回调: 把业务对象序列化为 Node.Extra 原始字节.
	// 可为 nil, 表示自身不发布类型化扩展元数据(需自行设置 Node.Extra 裸字节).
	ExtraSerializer func(v any) ([]byte, error)

	// CenterListener 监听器.
	Listener CenterListener

	// 日志工具.
	Log glog.Logger
}

func (c *CenterConfig) init() error {
	if len(c.EndPoints) == 0 {
		return errors.New("no EndPoints")
	}

	if c.Root == "" {
		return errors.New("no Root")
	}
	c.Root = normalizePath(c.Root)

	if c.WatchPrefix != "" {
		c.WatchPrefix = normalizePath(c.WatchPrefix)
	}

	if c.Self == nil {
		return errors.New("no Self")
	}
	if err := c.Self.checkValid(); err != nil {
		return pkgerrors.WithMessage(err, "self node invalid")
	}

	if c.Listener == nil {
		return errors.New("no Listener")
	}

	if c.Log == nil {
		return errors.New("no Log")
	}

	return nil
}

// normalizePath 标准化 etcd 路径：前导斜杠、去尾斜杠、折叠重复斜杠
func normalizePath(r string) string {
	r = strings.TrimSpace(r)
	if r == "" {
		return r
	}
	r = strings.TrimSuffix(r, "/")
	if !strings.HasPrefix(r, "/") {
		r = "/" + r
	}
	for strings.Contains(r, "//") {
		r = strings.ReplaceAll(r, "//", "/")
	}
	return r
}

// NodeEventType 节点事件类型.
type NodeEventType int8

const (
	NodeEventAdd NodeEventType = iota // 节点新增
	NodeEventDel                      // 节点删除
)

// NodeEvent 节点变更事件.
type NodeEvent struct {
	Type NodeEventType // 节点类型.
	Node *Node         // 节点信息.
}

// CenterListener Center监听器.
type CenterListener interface {
	// OnNodesSync 节点列表同步事件.
	OnNodesSync(nodes []*Node)
	// OnNodeEvents 节点变更事件批量通知.
	OnNodeEvents(events []NodeEvent)
}

// Center Center 负责管理和维护集群中的节点信息.
// 使用etcd，通过配置根路径，在根路径下注册自身节点,并获取根路径下注册的所有其它节点.
// 同时还会异步监听根路径下产生的节点新增/删除事件,并实时更新本地节点列表.
type Center struct {
	cfg        *CenterConfig
	selfNodeId string
	etcdCli    *etcdv3.Client

	// selfMu 保护自身节点 cfg.Self 与 leaseID, 串行化自身节点的注册/持久化.
	selfMu sync.Mutex

	mu    sync.RWMutex
	nodes map[string]*Node

	leaseID         etcdv3.LeaseID
	watchCancel     context.CancelFunc
	keepAliveCancel context.CancelFunc
}

func NewCenter(cfg *CenterConfig) (*Center, error) {
	if err := cfg.init(); err != nil {
		return nil, err
	}
	return &Center{
		cfg:        cfg,
		selfNodeId: cfg.Self.GetNodeId(),
		nodes:      make(map[string]*Node),
	}, nil
}

// Start 启动集群中心，注册自身并同步/监听节点列表。
func (c *Center) Start(ctx context.Context) (err error) {
	defer func() {
		if err == nil {
			return
		}

		if c.leaseID != 0 {
			_, _ = c.etcdCli.Revoke(ctx, c.leaseID)
			c.leaseID = 0
		}

		if c.etcdCli != nil {
			c.etcdCli.Close()
			c.etcdCli = nil
		}

		c.nodes = nil
	}()

	// 创建 etcd 客户端.
	etcdCli, err := etcdv3.New(etcdv3.Config{
		Endpoints:            c.cfg.EndPoints,
		DialTimeout:          dialTimeout,
		DialKeepAliveTime:    dialKeepAliveTime,
		DialKeepAliveTimeout: dialKeepAliveTimeout,
		Logger:               c.cfg.Log.ZapLogger().Named("etcd"),
	})
	if err != nil {
		return pkgerrors.WithMessage(err, "create etcd client")
	}
	c.etcdCli = etcdCli

	// 获取租约
	if err := c.grantLease(ctx); err != nil {
		return err
	}

	// 注册自身节点
	if err := c.registerSelf(ctx); err != nil {
		return err
	}

	// 同步所有节点信息
	rev, err := c.syncNodes(ctx, false)
	if err != nil {
		return pkgerrors.WithMessage(err, "sync all nodes from etcd")
	}

	// 启动保持连接活跃后台
	kaCtx, kaCancel := context.WithCancel(context.Background())
	c.keepAliveCancel = kaCancel
	go c.keepAlive(kaCtx)

	// 启动监听节点变更后台
	wCtx, wCancel := context.WithCancel(context.Background())
	c.watchCancel = wCancel
	go c.watch(wCtx, rev)

	return nil
}

// Close 关闭集群中心，撤销注册并关闭 etcd 客户端。
func (c *Center) Close(ctx context.Context) {
	if c.watchCancel != nil {
		c.watchCancel()
	}
	if c.keepAliveCancel != nil {
		c.keepAliveCancel()
	}
	if c.leaseID != 0 {
		_, _ = c.etcdCli.Revoke(ctx, c.leaseID)
	}
	if c.etcdCli != nil {
		c.etcdCli.Close()
	}
}

func (c *Center) getLog() glog.Logger {
	return c.cfg.Log
}

// GetSelf 返回自身节点。
func (c *Center) GetSelf() *Node { return c.cfg.Self }

// GetNode 返回指定节点（不含自身）。
func (c *Center) GetNode(nodeID string) (center.Node, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.nodes == nil {
		return nil, errors.New("nodes not initialize")
	}
	if nodeID == c.selfNodeId {
		return c.cfg.Self, nil
	}
	node, ok := c.nodes[nodeID]
	if !ok {
		return nil, ErrNodeNotFound
	}
	return node, nil
}

// parseNodeKey 从 etcd key 中解析出节点ID.
// 期望的 key 格式为：root+/nodeID
func parseNodeKey(root, key string) (string, bool) {
	return strings.CutPrefix(key, root+"/")
}

// parseNode 解析节点信息.
func (c *Center) parseNode(key string, val []byte) (*Node, string, error) {
	nodeId, ok := parseNodeKey(c.cfg.Root, key)
	if !ok {
		return nil, "", fmt.Errorf("invalid node key %s", key)
	}
	category, name, ok := ParseNodeID(nodeId)
	if !ok {
		return nil, "", fmt.Errorf("invalid node id %s", nodeId)
	}
	n := &Node{}
	if err := json.Unmarshal(val, n); err != nil {
		return nil, "", fmt.Errorf("unmarshal node %s: %w", nodeId, err)
	}
	if err := n.checkValid(); err != nil {
		return nil, "", err
	}
	if n.Category != category {
		return nil, "", fmt.Errorf("node %s category not match, expect %s, got %s", nodeId, category, n.Category)
	}
	if n.Name != name {
		return nil, "", fmt.Errorf("node %s name not match, expect %s, got %s", nodeId, name, n.Name)
	}
	// 解析扩展元数据: 失败时记日志并保留节点(GetExtra 为 nil), 不因 Extra 损坏丢弃在线信息.
	if c.cfg.ExtraParser != nil && len(n.Extra) > 0 {
		extra, err := c.cfg.ExtraParser(n.Category, n.Extra)
		if err != nil {
			c.getLog().Errorf("parse node %s extra: %v", nodeId, err)
		} else {
			n.extra = extra
		}
	}
	return n, nodeId, nil
}

// grantLease 申请租约.
func (c *Center) grantLease(ctx context.Context) error {
	ttl := leaseTTL
	leaseResp, err := c.etcdCli.Grant(ctx, ttl)
	if err != nil {
		return pkgerrors.WithMessage(err, "grant etcd lease")
	}
	c.leaseID = leaseResp.ID
	return nil
}

// checkLeaseAlive 检查租约是否活跃.
func (c *Center) checkLeaseAlive(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, checkAliveTimeout)
	defer cancel()
	resp, err := c.etcdCli.TimeToLive(ctx, c.leaseID)
	if err != nil {
		return false, err
	}
	return resp.TTL > 0, nil
}

// registerSelf 使用当前租约将自身节点信息写入 etcd。
// 采用「仅当 key 不存在才写入」的事务, 保证同一 nodeID 同一时刻只有一个存活实例.
func (c *Center) registerSelf(ctx context.Context) error {
	c.selfMu.Lock()
	defer c.selfMu.Unlock()
	return c.registerSelfLocked(ctx)
}

// registerSelfLocked 注册自身节点, 需在 selfMu 持有下调用.
// 采用「仅当 key 不存在才写入」的事务, 保证同一 nodeID 同一时刻只有一个存活实例.
func (c *Center) registerSelfLocked(ctx context.Context) error {
	// 序列化前把类型化扩展元数据同步到裸字节字段.
	if err := c.syncSelfExtraLocked(); err != nil {
		return err
	}

	val, err := json.Marshal(c.cfg.Self)
	if err != nil {
		return pkgerrors.WithMessage(err, "marshal self node")
	}
	key := c.cfg.Root + "/" + c.selfNodeId
	resp, err := c.etcdCli.Txn(ctx).
		If(etcdv3.Compare(etcdv3.CreateRevision(key), "=", 0)).
		Then(etcdv3.OpPut(key, string(val), etcdv3.WithLease(c.leaseID))).
		Commit()
	if err != nil {
		return pkgerrors.WithMessage(err, "put self node to etcd")
	}
	if !resp.Succeeded {
		// key 已存在, 说明已有其它实例以该 nodeID 注册.
		return ErrNodeAlreadyRegistered
	}
	return nil
}

// syncSelfExtraLocked 把自身类型化扩展元数据序列化到裸字节字段 Extra, 需在 selfMu 持有下调用.
// 未配置 ExtraSerializer 时不处理(退化为直接使用 Node.Extra 裸字节).
func (c *Center) syncSelfExtraLocked() error {
	if c.cfg.ExtraSerializer == nil {
		return nil
	}
	b, err := c.cfg.ExtraSerializer(c.cfg.Self.extra)
	if err != nil {
		return pkgerrors.WithMessage(err, "serialize self node extra")
	}
	c.cfg.Self.Extra = b
	return nil
}

// UpdateSelf 将自身节点信息(含扩展元数据)重新发布到 etcd.
// 数据已维护在 Node 上, 本接口只做持久化: 使用普通 Put(非唯一性事务), 允许覆盖自身已注册的 key.
func (c *Center) UpdateSelf(ctx context.Context) error {
	c.selfMu.Lock()
	defer c.selfMu.Unlock()

	// 序列化前把类型化扩展元数据同步到裸字节字段.
	if err := c.syncSelfExtraLocked(); err != nil {
		return err
	}

	val, err := json.Marshal(c.cfg.Self)
	if err != nil {
		return pkgerrors.WithMessage(err, "marshal self node")
	}
	key := c.cfg.Root + "/" + c.selfNodeId
	if _, err := c.etcdCli.Put(ctx, key, string(val), etcdv3.WithLease(c.leaseID)); err != nil {
		return pkgerrors.WithMessage(err, "put self node to etcd")
	}
	return nil
}

// grantLeaseAndReregisterSelf 重新申请租约并重新注册自身节点。
func (c *Center) grantLeaseAndReregisterSelf(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, opTimeout*2)
	defer cancel()

	c.selfMu.Lock()
	defer c.selfMu.Unlock()

	if err := c.grantLease(ctx); err != nil {
		return err
	}
	if err := c.registerSelfLocked(ctx); err != nil {
		return err
	}
	return nil
}

// syncNodes 同步所有节点信息.
func (c *Center) syncNodes(ctx context.Context, withTimeout bool) (int64, error) {
	if withTimeout {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, syncNodesTimeout)
		defer cancel()
	}

	prefix := c.getWatchPrefix()
	resp, err := c.etcdCli.Get(ctx, prefix, etcdv3.WithPrefix())
	if err != nil {
		return 0, err
	}

	nodeMap := make(map[string]*Node, len(resp.Kvs))
	nodeList := make([]*Node, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		n, id, err := c.parseNode(string(kv.Key), kv.Value)
		if err != nil {
			c.getLog().Errorf("syncNodes: parse node %s: %v", string(kv.Key), err)
			continue
		}
		if id == c.selfNodeId {
			continue
		}
		nodeMap[id] = n
		nodeList = append(nodeList, n)
		c.getLog().Infof("syncNodes: add node %s", n)
	}

	c.mu.Lock()
	c.nodes = nodeMap
	c.mu.Unlock()

	c.cfg.Listener.OnNodesSync(nodeList)

	return resp.Header.Revision, nil
}

// addNode 添加节点.
func (c *Center) addNode(id string, n *Node) {
	c.mu.Lock()
	c.nodes[id] = n
	c.mu.Unlock()
	c.getLog().Infof("addNode: %s", n)
}

// delNode 删除节点.
func (c *Center) delNode(nodeId string) *Node {
	c.mu.Lock()
	n, ok := c.nodes[nodeId]
	if !ok {
		c.mu.Unlock()
		c.getLog().Errorf("delNode: node %s not found", nodeId)
		return nil
	}
	delete(c.nodes, nodeId)
	c.mu.Unlock()
	c.getLog().Infof("delNode: %s", nodeId)
	return n
}

// keepAlive 保持租约活跃.
func (c *Center) keepAlive(ctx context.Context) {
	var (
		alive   = true
		backoff = getRetryBackoff(0) // 重试退避时间
	)

	for {
		// ctx canceled
		if ctx.Err() != nil {
			return
		}

		// 如果租约存活，检查确认租约是否存活.
		// 否则, 重新申请租约.
		if alive {
			if b, err := c.checkLeaseAlive(ctx); err != nil {
				// 表示etcd服务器存在问题, 稍后重试.
				c.getLog().Errorf("keep-alive: check lease alive failed, %v", err)
				backoff = doRetryBackoff(ctx, backoff, 0)
				continue
			} else {
				if b != alive {
					alive = b
					backoff = getRetryBackoff(0)
					if !alive {
						// 租约失效, 稍后重新申请租约
						c.getLog().Error("keep-alive: lease expired or invalid")
						continue
					}
				}
			}
		} else {
			if err := c.grantLeaseAndReregisterSelf(ctx); err != nil {
				// 失败则稍后重试
				c.getLog().Errorf("keep-alive: %v", err)
				backoff = doRetryBackoff(ctx, backoff, 0)
				continue
			}

			alive = true
			backoff = getRetryBackoff(0)
		}

		// 创建保活通道
		ch, err := c.etcdCli.KeepAlive(ctx, c.leaseID)
		if err != nil {
			c.getLog().Errorf("keep-alive: create channel failed: %v", err)
			backoff = doRetryBackoff(ctx, backoff, 0)
			continue
		}
		backoff = getRetryBackoff(0)

	keep_alive_internal:
		for {
			select {
			case <-ctx.Done():
				// ctx canceled
				return
			case resp := <-ch:
				if resp == nil || resp.TTL <= 0 {
					// 租约到期或失效，标记租约失效, 稍后重新申请租约
					c.getLog().Error("keep-alive: channel closed")
					backoff = doRetryBackoff(ctx, backoff, time.Duration(rand.Int63n(100)*10)*time.Millisecond)
					break keep_alive_internal
				}
			}
		}
	}
}

// watch 监听节点变更.
func (c *Center) watch(ctx context.Context, startRev int64) {
	var (
		prefix  = c.getWatchPrefix() // 监听前缀
		lastRev = startRev           // 最后一次同步数据的修订好号
		backoff = getRetryBackoff(0) // 重试退避时间
		sync    = false              // 是否需要同步数据
	)

	for {
		// ctx canceled
		if ctx.Err() != nil {
			return
		}

		// 同步数据，获取最新的修订号
		if sync {
			rev, err := c.syncNodes(ctx, true)
			if err != nil {
				// 同步失败，稍后重试
				c.getLog().Errorf("watch: sync nodes: %v", err)
				backoff = doRetryBackoff(ctx, backoff, 0)
				continue
			}

			lastRev = rev
			sync = false
			backoff = getRetryBackoff(0)
		}

		// 创建监听通道
		wch := c.etcdCli.Watch(ctx, prefix, etcdv3.WithPrefix(), etcdv3.WithRev(lastRev+1))

		// 开始监听
	watch_internal:
		for {
			select {
			case <-ctx.Done():
				// ctx canceled
				return
			case wresp, ok := <-wch:
				if !ok {
					// 通道关闭（断线等），跳出以重建监听通道
					c.getLog().Error("watch: channel closed")
					backoff = doRetryBackoff(ctx, backoff, time.Duration(rand.Int63n(100)*10)*time.Millisecond)
					break watch_internal
				}
				if wresp.Canceled {
					// 监听被取消：可能因为压缩或其他错误
					// 如果出现压缩，或无法获取更多事件，需要重新同步并从最新修订恢复
					if wresp.CompactRevision > 0 || wresp.Err() != nil {
						c.getLog().Errorf("watch: compact revision: %d, err: %v", wresp.CompactRevision, wresp.Err())
						sync = true
					}
					backoff = doRetryBackoff(ctx, backoff, time.Duration(rand.Int63n(100)*10)*time.Millisecond)
					break watch_internal
				}
				// 正常事件，处理并更新最新修订
				lastRev = wresp.Header.Revision

				// 处理事件
				events := make([]NodeEvent, 0, len(wresp.Events))
				for _, ev := range wresp.Events {
					switch ev.Type {
					case etcdv3.EventTypePut:
						n, id, err := c.parseNode(string(ev.Kv.Key), ev.Kv.Value)
						if err != nil {
							c.getLog().Errorf("watch: add: parse node %s: %v", string(ev.Kv.Key), err)
							continue
						}
						if id == c.selfNodeId {
							continue
						}
						c.addNode(id, n)
						events = append(events, NodeEvent{Type: NodeEventAdd, Node: n})
					case etcdv3.EventTypeDelete:
						nodeId, ok := parseNodeKey(c.cfg.Root, string(ev.Kv.Key))
						if !ok {
							c.getLog().Errorf("watch: del: invalid node key %s", string(ev.Kv.Key))
							continue
						}
						if n := c.delNode(nodeId); n != nil {
							events = append(events, NodeEvent{Type: NodeEventDel, Node: n})
						}
					}
				}
				if len(events) > 0 {
					c.cfg.Listener.OnNodeEvents(events)
				}
			}
		}
	}
}

// getWatchPrefix 返回用于监听的 etcd 前缀。
func (c *Center) getWatchPrefix() string {
	return c.cfg.Root + c.cfg.WatchPrefix + "/"
}

const (
	minRetryBackoff = time.Millisecond * 200 // 最小重试退避时间
	maxRetryBackoff = time.Second * 5        // 最大重试退避时间
)

// getRetryBackoff 获取重试退避时间.
// 支持指数退避.
func getRetryBackoff(cur time.Duration) time.Duration {
	if cur < minRetryBackoff {
		return minRetryBackoff
	}
	if cur >= maxRetryBackoff {
		return maxRetryBackoff
	}
	cur = cur << 2
	if cur > maxRetryBackoff {
		cur = maxRetryBackoff
	}
	return cur
}

// doRetryBackoff 执行重试退避.
// cur 当前需要退避的时间. add 为附加延迟时间, 不计入下次退避时间的计算.
// 返回下一次需要退避的时间.
func doRetryBackoff(ctx context.Context, cur time.Duration, add time.Duration) time.Duration {
	select {
	case <-ctx.Done():
	case <-time.After(cur + add):
	}
	return getRetryBackoff(cur)
}
