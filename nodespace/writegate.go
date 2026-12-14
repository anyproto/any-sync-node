package nodespace

import (
	"context"
	"sync"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/commonspace/sync/syncdeps"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/pool"
	"github.com/anyproto/any-sync/net/streampool"
)

const (
	writeDeniedMinProtoVersion = uint32(14)
	writeDeniedCooldown        = 10 * time.Second
	writeDeniedRingCap         = 4096
)

// WriteDeniedNotifier sends rate-limited write-denial notices to peers.
type WriteDeniedNotifier interface {
	NotifyWriteDenied(peerCtx context.Context, spaceId string)
}

// WriteGate gates peer writes to hosted spaces and notifies denied peers.
type WriteGate interface {
	syncdeps.WriteGate
	WriteDeniedNotifier
}

type noticeKey struct {
	peerId  string
	spaceId string
}

type noticeNode struct {
	at   time.Time
	key  noticeKey
	prev int32
	next int32
}

type writeGate struct {
	auth       auth.AuthService
	streamPool streampool.StreamPool
	pool       pool.Pool
	now        func() time.Time
	index      map[noticeKey]int32
	nodes      []noticeNode
	cooldown   time.Duration
	cap        int
	mu         sync.Mutex
	head       int32
	tail       int32
}

func (g *writeGate) Init(a *app.App) error {
	g.auth = a.MustComponent(auth.CName).(auth.AuthService)
	g.streamPool = a.MustComponent(streampool.CName).(streampool.StreamPool)
	g.pool, _ = a.Component(pool.CName).(pool.Pool)
	return nil
}

func (g *writeGate) Name() string {
	return syncdeps.CNameWriteGate
}

func (g *writeGate) AllowPeerWrite(peerCtx context.Context, spaceId, op string) bool {
	if g.auth.IsAllow(peerCtx, auth.Action{
		SpaceId: spaceId,
		Op:      op,
		Perm:    authproto.Permission_SyncWrite,
	}) {
		return true
	}
	g.NotifyWriteDenied(peerCtx, spaceId)
	return false
}

func (g *writeGate) NotifyWriteDenied(peerCtx context.Context, spaceId string) {
	if spaceId == "" {
		return
	}
	peerId, err := peer.CtxPeerId(peerCtx)
	if err != nil || peerId == "" {
		return
	}
	if g.peerProtoVersion(peerCtx, peerId) < writeDeniedMinProtoVersion {
		return
	}
	if !g.allowNotice(peerId, spaceId) {
		return
	}
	msg := spacesyncproto.NewWriteDenied(spaceId, authproto.Permission_SyncWrite)
	_ = g.streamPool.SendById(peerCtx, msg, peerId)
}

func (g *writeGate) peerProtoVersion(peerCtx context.Context, peerId string) uint32 {
	if ver, err := peer.CtxProtoVersion(peerCtx); err == nil {
		return ver
	}
	if g.pool != nil {
		if pr, err := g.pool.Pick(peerCtx, peerId); err == nil && pr != nil {
			if ver, err := peer.CtxProtoVersion(pr.Context()); err == nil {
				return ver
			}
		}
	}
	return 0
}

func (g *writeGate) allowNotice(peerId, spaceId string) bool {
	now := g.now()
	key := noticeKey{peerId: peerId, spaceId: spaceId}

	g.mu.Lock()
	defer g.mu.Unlock()

	if slot, ok := g.index[key]; ok {
		if now.Sub(g.nodes[slot].at) < g.cooldown {
			return false
		}
		g.unlink(slot)
		g.nodes[slot].at = now
		g.pushTail(slot)
		return true
	}

	var slot int32
	if len(g.nodes) < g.cap {
		slot = int32(len(g.nodes))
		g.nodes = append(g.nodes, noticeNode{at: now, key: key, prev: -1, next: -1})
	} else {
		slot = g.head
		g.unlink(slot)
		delete(g.index, g.nodes[slot].key)
		g.nodes[slot] = noticeNode{at: now, key: key, prev: -1, next: -1}
	}
	g.index[key] = slot
	g.pushTail(slot)
	return true
}

func (g *writeGate) unlink(slot int32) {
	n := g.nodes[slot]
	if n.prev >= 0 {
		g.nodes[n.prev].next = n.next
	} else {
		g.head = n.next
	}
	if n.next >= 0 {
		g.nodes[n.next].prev = n.prev
	} else {
		g.tail = n.prev
	}
}

func (g *writeGate) pushTail(slot int32) {
	g.nodes[slot].prev = g.tail
	g.nodes[slot].next = -1
	if g.tail >= 0 {
		g.nodes[g.tail].next = slot
	} else {
		g.head = slot
	}
	g.tail = slot
}

// NewWriteGate returns a root WriteGate component registered under syncdeps.CNameWriteGate.
func NewWriteGate() WriteGate {
	return newWriteGate(writeDeniedRingCap, writeDeniedCooldown)
}

func newWriteGate(ringCap int, cooldown time.Duration) *writeGate {
	if ringCap <= 0 {
		ringCap = writeDeniedRingCap
	}
	initCap := min(ringCap, 64)
	return &writeGate{
		now:      time.Now,
		index:    make(map[noticeKey]int32, initCap),
		nodes:    make([]noticeNode, 0, initCap),
		cooldown: cooldown,
		cap:      ringCap,
		head:     -1,
		tail:     -1,
	}
}
