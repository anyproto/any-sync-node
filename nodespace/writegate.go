package nodespace

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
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
	maxNoticesPerPeer          = 128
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

type noticeKey [sha256.Size]byte

type noticeNode struct {
	at   time.Time
	key  noticeKey
	peer noticeKey
	prev int32
	next int32
}

type writeGate struct {
	auth       auth.AuthService
	streamPool streampool.StreamPool
	pool       pool.Pool
	now        func() time.Time
	index      map[noticeKey]int32
	peerCounts map[noticeKey]uint16
	nodes      []noticeNode
	cooldown   time.Duration
	cap        int
	mu         sync.Mutex
	head       int32
	tail       int32
	free       int32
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
	key := makeNoticeKey(peerId, spaceId)
	peerKey := makePeerKey(peerId)
	at, ok := g.allowNotice(key, peerKey)
	if !ok {
		return
	}
	msg := spacesyncproto.NewWriteDenied(spaceId, authproto.Permission_SyncWrite)
	if err := g.streamPool.SendById(peerCtx, msg, peerId); err != nil {
		g.releaseNotice(key, at)
	}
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

func (g *writeGate) allowNotice(key, peerKey noticeKey) (time.Time, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()

	now := g.now()
	g.evictExpired(now)

	if slot, ok := g.index[key]; ok {
		if now.Sub(g.nodes[slot].at) < g.cooldown {
			return time.Time{}, false
		}
		g.unlink(slot)
		g.nodes[slot].at = now
		g.pushTail(slot)
		return now, true
	}

	if len(g.index) >= g.cap || g.peerCounts[peerKey] >= maxNoticesPerPeer {
		return time.Time{}, false
	}

	slot := g.allocSlot(key, peerKey, now)
	g.index[key] = slot
	g.peerCounts[peerKey]++
	g.pushTail(slot)
	return now, true
}

func (g *writeGate) releaseNotice(key noticeKey, at time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if slot, ok := g.index[key]; ok && g.nodes[slot].at.Equal(at) {
		g.freeSlot(slot)
	}
}

func (g *writeGate) evictExpired(now time.Time) {
	for g.head >= 0 && now.Sub(g.nodes[g.head].at) >= g.cooldown {
		g.freeSlot(g.head)
	}
}

func (g *writeGate) allocSlot(key, peerKey noticeKey, now time.Time) int32 {
	if g.free >= 0 {
		slot := g.free
		g.free = g.nodes[slot].next
		g.nodes[slot] = noticeNode{at: now, key: key, peer: peerKey, prev: -1, next: -1}
		return slot
	}
	slot := int32(len(g.nodes))
	g.nodes = append(g.nodes, noticeNode{at: now, key: key, peer: peerKey, prev: -1, next: -1})
	return slot
}

func (g *writeGate) freeSlot(slot int32) {
	n := g.nodes[slot]
	g.unlink(slot)
	delete(g.index, n.key)
	if cnt := g.peerCounts[n.peer]; cnt <= 1 {
		delete(g.peerCounts, n.peer)
	} else {
		g.peerCounts[n.peer] = cnt - 1
	}
	g.nodes[slot] = noticeNode{prev: -1, next: g.free}
	g.free = slot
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
		now:        time.Now,
		index:      make(map[noticeKey]int32, initCap),
		peerCounts: make(map[noticeKey]uint16, initCap),
		nodes:      make([]noticeNode, 0, initCap),
		cooldown:   cooldown,
		cap:        ringCap,
		head:       -1,
		tail:       -1,
		free:       -1,
	}
}

func makePeerKey(peerId string) noticeKey {
	var stack [256]byte
	if len(peerId) <= len(stack) {
		n := copy(stack[:], peerId)
		return sha256.Sum256(stack[:n])
	}
	return sha256.Sum256([]byte(peerId))
}

func makeNoticeKey(peerId, spaceId string) noticeKey {
	total := 8 + len(peerId) + len(spaceId)
	var stack [512]byte
	var buf []byte
	if total <= len(stack) {
		buf = stack[:total]
	} else {
		buf = make([]byte, total)
	}
	binary.BigEndian.PutUint64(buf[:8], uint64(len(peerId)))
	n := 8 + copy(buf[8:], peerId)
	copy(buf[n:], spaceId)
	return sha256.Sum256(buf)
}
