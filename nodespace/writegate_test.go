package nodespace

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/auth/mock_auth"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/commonspace/sync/syncdeps"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/peer/mock_peer"
	"github.com/anyproto/any-sync/net/pool"
	"github.com/anyproto/any-sync/net/pool/mock_pool"
	"github.com/anyproto/any-sync/net/streampool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"storj.io/drpc"
)

type sentNotice struct {
	msg     *spacesyncproto.ObjectSyncMessage
	peerIds []string
}

type recordingStreamPool struct {
	sendErr     error
	sent        []sentNotice
	addedTags   []string
	removedTags []string
	mu          sync.Mutex
}

func (p *recordingStreamPool) Init(*app.App) error         { return nil }
func (p *recordingStreamPool) Name() string                { return streampool.CName }
func (p *recordingStreamPool) Run(context.Context) error   { return nil }
func (p *recordingStreamPool) Close(context.Context) error { return nil }

func (p *recordingStreamPool) AddStream(drpc.Stream, int, ...string) error  { return nil }
func (p *recordingStreamPool) ReadStream(drpc.Stream, int, ...string) error { return nil }

func (p *recordingStreamPool) Send(context.Context, drpc.Message, streampool.PeerGetter) error {
	return nil
}

func (p *recordingStreamPool) SendById(_ context.Context, msg drpc.Message, peerIds ...string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sendErr != nil {
		return p.sendErr
	}
	objMsg, _ := msg.(*spacesyncproto.ObjectSyncMessage)
	p.sent = append(p.sent, sentNotice{
		msg:     objMsg,
		peerIds: slices.Clone(peerIds),
	})
	return nil
}

func (p *recordingStreamPool) setSendErr(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sendErr = err
}

func (p *recordingStreamPool) Broadcast(context.Context, drpc.Message, ...string) error { return nil }

func (p *recordingStreamPool) AddTagsCtx(_ context.Context, tags ...string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.addedTags = append(p.addedTags, tags...)
	return nil
}

func (p *recordingStreamPool) RemoveTagsCtx(_ context.Context, tags ...string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.removedTags = append(p.removedTags, tags...)
	return nil
}

func (p *recordingStreamPool) RemoveTagsById(uint32, ...string) error { return nil }
func (p *recordingStreamPool) Streams(...string) []drpc.Stream        { return nil }

func (p *recordingStreamPool) notices() []sentNotice {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.sent)
}

func (p *recordingStreamPool) added() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.addedTags)
}

func (p *recordingStreamPool) removed() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.removedTags)
}

type writeGateFixture struct {
	gate       *writeGate
	rootApp    *app.App
	mockAuth   *mock_auth.MockAuthService
	mockPool   *mock_pool.MockService
	streamPool *recordingStreamPool
	now        time.Time
	mu         sync.Mutex
}

func (fx *writeGateFixture) advance(d time.Duration) {
	fx.mu.Lock()
	defer fx.mu.Unlock()
	fx.now = fx.now.Add(d)
}

func newWriteGateFixture(t *testing.T, ringCap int, withPool bool) *writeGateFixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	mockAuth := mock_auth.NewMockAuthService(ctrl)
	mockAuth.EXPECT().Name().Return(auth.CName).AnyTimes()
	mockAuth.EXPECT().Init(gomock.Any()).Return(nil).AnyTimes()

	sp := &recordingStreamPool{}
	gate := newWriteGate(ringCap, writeDeniedCooldown)
	fx := &writeGateFixture{
		gate:       gate,
		rootApp:    new(app.App),
		mockAuth:   mockAuth,
		streamPool: sp,
		now:        time.Unix(1_800_000_000, 0),
	}
	gate.now = func() time.Time {
		fx.mu.Lock()
		defer fx.mu.Unlock()
		return fx.now
	}

	fx.rootApp.Register(mockAuth).Register(sp)
	if withPool {
		mockPool := mock_pool.NewMockService(ctrl)
		mockPool.EXPECT().Name().Return(pool.CName).AnyTimes()
		mockPool.EXPECT().Init(gomock.Any()).Return(nil).AnyTimes()
		fx.mockPool = mockPool
		fx.rootApp.Register(mockPool)
	}
	fx.rootApp.Register(gate)
	require.NoError(t, gate.Init(fx.rootApp))
	return fx
}

func peerProtoCtx(peerId string, protoVersion uint32) context.Context {
	ctx := peer.CtxWithPeerId(context.Background(), peerId)
	return peer.CtxWithProtoVersion(ctx, protoVersion)
}

func TestWriteGate_ChildAppDiscovery(t *testing.T) {
	fx := newWriteGateFixture(t, writeDeniedRingCap, false)
	child := fx.rootApp.ChildApp()
	got, ok := child.Component(syncdeps.CNameWriteGate).(syncdeps.WriteGate)
	require.True(t, ok)
	assert.Same(t, fx.gate, got)
}

func TestWriteGate_AllowAndDeny(t *testing.T) {
	t.Run("allowed write sends no notice", func(t *testing.T) {
		fx := newWriteGateFixture(t, writeDeniedRingCap, false)
		ctx := peerProtoCtx(testClientPeerId, 14)

		fx.mockAuth.EXPECT().IsAllow(ctx, auth.Action{
			SpaceId: testSpaceId,
			Op:      syncdeps.WriteHeadUpdate,
			Perm:    authproto.Permission_SyncWrite,
		}).Return(true)

		assert.True(t, fx.gate.AllowPeerWrite(ctx, testSpaceId, syncdeps.WriteHeadUpdate))
		assert.Empty(t, fx.streamPool.notices())
	})

	t.Run("denied write on proto >= 14 sends WriteDenied notice", func(t *testing.T) {
		fx := newWriteGateFixture(t, writeDeniedRingCap, false)
		ctx := peerProtoCtx(testClientPeerId, 14)

		fx.mockAuth.EXPECT().IsAllow(ctx, auth.Action{
			SpaceId: testSpaceId,
			Op:      syncdeps.WritePull,
			Perm:    authproto.Permission_SyncWrite,
		}).Return(false)

		assert.False(t, fx.gate.AllowPeerWrite(ctx, testSpaceId, syncdeps.WritePull))
		notices := fx.streamPool.notices()
		require.Len(t, notices, 1)
		assert.Equal(t, []string{testClientPeerId}, notices[0].peerIds)
		require.NotNil(t, notices[0].msg)
		assert.Empty(t, notices[0].msg.SpaceId)
		assert.Empty(t, notices[0].msg.Payload)
		require.NotNil(t, notices[0].msg.WriteDenied)
		assert.Equal(t, testSpaceId, notices[0].msg.WriteDenied.SpaceId)
		assert.Equal(t, authproto.Permission_SyncWrite, notices[0].msg.WriteDenied.Perm)
	})

	t.Run("denied write on proto 13 suppresses WriteDenied notice", func(t *testing.T) {
		fx := newWriteGateFixture(t, writeDeniedRingCap, true)
		ctx := peerProtoCtx(testClientPeerId, 13)

		fx.mockAuth.EXPECT().IsAllow(ctx, gomock.Any()).Return(false)

		assert.False(t, fx.gate.AllowPeerWrite(ctx, testSpaceId, syncdeps.WriteHeadUpdate))
		assert.Empty(t, fx.streamPool.notices())
	})

	t.Run("pool Pick fallback resolves proto version when missing from ctx", func(t *testing.T) {
		fx := newWriteGateFixture(t, writeDeniedRingCap, true)
		ctrl := gomock.NewController(t)
		ctxNoProto := peer.CtxWithPeerId(context.Background(), testClientPeerId)

		pr13 := mock_peer.NewMockPeer(ctrl)
		pr13.EXPECT().Context().Return(peer.CtxWithProtoVersion(context.Background(), 13))
		fx.mockPool.EXPECT().Pick(ctxNoProto, testClientPeerId).Return(pr13, nil)
		fx.gate.NotifyWriteDenied(ctxNoProto, testSpaceId)
		assert.Empty(t, fx.streamPool.notices())

		fx.mockPool.EXPECT().Pick(ctxNoProto, testClientPeerId).Return(nil, errors.New("not pooled"))
		fx.gate.NotifyWriteDenied(ctxNoProto, testSpaceId)
		assert.Empty(t, fx.streamPool.notices())

		pr14 := mock_peer.NewMockPeer(ctrl)
		pr14.EXPECT().Context().Return(peer.CtxWithProtoVersion(context.Background(), 14))
		fx.mockPool.EXPECT().Pick(ctxNoProto, testClientPeerId).Return(pr14, nil)
		fx.gate.NotifyWriteDenied(ctxNoProto, testSpaceId)
		require.Len(t, fx.streamPool.notices(), 1)
	})
	t.Run("SendById error resets cooldown so peer is notified once stream opens", func(t *testing.T) {
		fx := newWriteGateFixture(t, 3, false)
		ctx := peerProtoCtx(testClientPeerId, 14)

		fx.streamPool.setSendErr(errors.New("stream not open"))
		fx.gate.NotifyWriteDenied(ctx, testSpaceId)
		assert.Empty(t, fx.streamPool.notices())

		fx.gate.mu.Lock()
		assert.Empty(t, fx.gate.index)
		assert.Empty(t, fx.gate.peerCounts)
		assert.Equal(t, int32(-1), fx.gate.head)
		assert.Equal(t, int32(-1), fx.gate.tail)
		assert.Equal(t, int32(0), fx.gate.free)
		fx.gate.mu.Unlock()

		// Stream opens 50ms later (well inside 10s window): notice is delivered and then rate-limited.
		fx.advance(50 * time.Millisecond)
		fx.streamPool.setSendErr(nil)
		fx.gate.NotifyWriteDenied(ctx, testSpaceId)
		require.Len(t, fx.streamPool.notices(), 1)

		fx.gate.NotifyWriteDenied(ctx, testSpaceId)
		require.Len(t, fx.streamPool.notices(), 1)
	})
}

func TestWriteGate_FixedHashKeyAndDomainSeparation(t *testing.T) {
	kt := reflect.TypeFor[noticeKey]()
	assert.Equal(t, reflect.Array, kt.Kind())
	assert.Equal(t, uintptr(sha256.Size), kt.Size())

	// Length prefix prevents ("peerA", "BC") from colliding with ("peerAB", "C").
	assert.NotEqual(t, makeNoticeKey("peerA", "BC"), makeNoticeKey("peerAB", "C"))

	// Inputs exceeding the 512-byte stack fast path still hash deterministically without retaining strings.
	longSpaceA := strings.Repeat("x", 1024) + ".1"
	longSpaceB := strings.Repeat("x", 1024) + ".2"
	kA := makeNoticeKey("peer1", longSpaceA)
	kB := makeNoticeKey("peer1", longSpaceB)
	assert.Equal(t, kA, makeNoticeKey("peer1", longSpaceA))
	assert.NotEqual(t, kA, kB)

	fx := newWriteGateFixture(t, writeDeniedRingCap, false)
	fx.gate.NotifyWriteDenied(peerProtoCtx("peerA", 14), "BC")
	fx.gate.NotifyWriteDenied(peerProtoCtx("peerAB", 14), "C")
	require.Len(t, fx.streamPool.notices(), 2)
}

func TestWriteGate_CooldownAndRingEviction(t *testing.T) {
	t.Run("rate limits per peerId and spaceId over cooldown window", func(t *testing.T) {
		fx := newWriteGateFixture(t, writeDeniedRingCap, false)
		ctx1 := peerProtoCtx("peer1", 14)
		ctx2 := peerProtoCtx("peer2", 14)

		fx.gate.NotifyWriteDenied(ctx1, "spaceA")
		fx.gate.NotifyWriteDenied(ctx1, "spaceA")
		require.Len(t, fx.streamPool.notices(), 1)

		// Different spaceId and different peerId have independent cooldowns.
		fx.gate.NotifyWriteDenied(ctx1, "spaceB")
		fx.gate.NotifyWriteDenied(ctx2, "spaceA")
		require.Len(t, fx.streamPool.notices(), 3)

		// Still inside cooldown at +9s.
		fx.advance(9 * time.Second)
		fx.gate.NotifyWriteDenied(ctx1, "spaceA")
		require.Len(t, fx.streamPool.notices(), 3)

		// Past cooldown at +11s: emits again.
		fx.advance(2 * time.Second)
		fx.gate.NotifyWriteDenied(ctx1, "spaceA")
		require.Len(t, fx.streamPool.notices(), 4)
	})

	t.Run("warm-up refresh preserves chronological order and drops only when unexpired full", func(t *testing.T) {
		fx := newWriteGateFixture(t, 4, false)
		ctx := peerProtoCtx("peer1", 14)

		// s1 inserted at t=0; s2, s3 inserted at t=5s.
		fx.gate.NotifyWriteDenied(ctx, "s1")
		fx.advance(5 * time.Second)
		fx.gate.NotifyWriteDenied(ctx, "s2")
		fx.gate.NotifyWriteDenied(ctx, "s3")
		require.Len(t, fx.streamPool.notices(), 3)

		// At t=11s: s1 is expired (11s >= 10s), s2 and s3 remain active (6s < 10s).
		fx.advance(6 * time.Second)
		fx.gate.NotifyWriteDenied(ctx, "s1")
		fx.gate.NotifyWriteDenied(ctx, "s4")
		require.Len(t, fx.streamPool.notices(), 5)

		// Ring now holds 4 unexpired entries: s2(5s), s3(5s), s1(11s), s4(11s). Overflow s5 is dropped.
		fx.gate.NotifyWriteDenied(ctx, "s5")
		require.Len(t, fx.streamPool.notices(), 5)

		// At t=16s: s2 and s3 expire (11s >= 10s), while s1 and s4 remain active (5s < 10s).
		fx.advance(5 * time.Second)
		fx.gate.NotifyWriteDenied(ctx, "s5")
		require.Len(t, fx.streamPool.notices(), 6)

		fx.gate.NotifyWriteDenied(ctx, "s1")
		fx.gate.NotifyWriteDenied(ctx, "s4")
		require.Len(t, fx.streamPool.notices(), 6)
	})

	t.Run("per-peer slot cap prevents single flooding peer from starving other peers", func(t *testing.T) {
		fx := newWriteGateFixture(t, writeDeniedRingCap, false)
		flooderCtx := peerProtoCtx("peer-flooder", 14)
		honestCtx := peerProtoCtx("peer-honest", 14)

		for i := range 250 {
			fx.gate.NotifyWriteDenied(flooderCtx, fmt.Sprintf("space.%d", i))
		}
		require.Len(t, fx.streamPool.notices(), maxNoticesPerPeer)

		fx.gate.mu.Lock()
		assert.Equal(t, maxNoticesPerPeer, len(fx.gate.index))
		assert.Equal(t, uint16(maxNoticesPerPeer), fx.gate.peerCounts[makePeerKey("peer-flooder")])
		fx.gate.mu.Unlock()

		// Another peer still receives its WriteDenied notice immediately.
		fx.gate.NotifyWriteDenied(honestCtx, "space.honest")
		require.Len(t, fx.streamPool.notices(), maxNoticesPerPeer+1)

		// After cooldown expires, flooder's entries are evicted and its peerCounts entry is deleted.
		fx.advance(11 * time.Second)
		fx.gate.NotifyWriteDenied(honestCtx, "space.honest")
		require.Len(t, fx.streamPool.notices(), maxNoticesPerPeer+2)

		fx.gate.mu.Lock()
		_, hasFlooder := fx.gate.peerCounts[makePeerKey("peer-flooder")]
		assert.False(t, hasFlooder)
		assert.Equal(t, uint16(1), fx.gate.peerCounts[makePeerKey("peer-honest")])
		assert.Equal(t, 1, len(fx.gate.index))
		fx.gate.mu.Unlock()
	})

	t.Run("full unexpired ring drops overflow without evicting active peers and reuses expired slots", func(t *testing.T) {
		fx := newWriteGateFixture(t, writeDeniedRingCap, false)
		victimCtx := peerProtoCtx("peer-victim", 14)

		// Victim triggers cooldown at t=0.
		fx.gate.NotifyWriteDenied(victimCtx, "space.victim")
		require.Len(t, fx.streamPool.notices(), 1)

		// Multiple attackers flood >4,096 distinct (peer, space) keys at t=1s while victim's cooldown is active.
		fx.advance(time.Second)
		for p := range 40 {
			attackerCtx := peerProtoCtx(fmt.Sprintf("peer-attacker-%d", p), 14)
			for i := range 150 {
				fx.gate.NotifyWriteDenied(attackerCtx, fmt.Sprintf("space.%d", i))
			}
		}
		require.Len(t, fx.streamPool.notices(), writeDeniedRingCap)

		fx.gate.mu.Lock()
		assert.Equal(t, writeDeniedRingCap, len(fx.gate.index))
		assert.Equal(t, writeDeniedRingCap, len(fx.gate.nodes))
		var walked int
		var prevAt time.Time
		for cur := fx.gate.head; cur >= 0; cur = fx.gate.nodes[cur].next {
			if walked > 0 {
				assert.False(t, fx.gate.nodes[cur].at.Before(prevAt))
			}
			prevAt = fx.gate.nodes[cur].at
			walked++
		}
		assert.Equal(t, writeDeniedRingCap, walked)
		fx.gate.mu.Unlock()

		// Victim's cooldown was NOT evicted by the flood.
		fx.advance(time.Second)
		fx.gate.NotifyWriteDenied(victimCtx, "space.victim")
		require.Len(t, fx.streamPool.notices(), writeDeniedRingCap)

		// At t=10s victim expires (10s >= 10s) while attackers' 4,095 entries (9s < 10s) remain active.
		fx.advance(8 * time.Second)
		fx.gate.NotifyWriteDenied(peerProtoCtx("peer-other", 14), "space.other")
		require.Len(t, fx.streamPool.notices(), writeDeniedRingCap+1)

		// At t=12s attackers' entries expire and slots reuse cleanly without growing nodes slice.
		fx.advance(2 * time.Second)
		fx.gate.NotifyWriteDenied(victimCtx, "space.victim")
		require.Len(t, fx.streamPool.notices(), writeDeniedRingCap+2)

		fx.gate.mu.Lock()
		assert.Equal(t, 2, len(fx.gate.index))
		assert.Equal(t, 2, len(fx.gate.peerCounts))
		assert.Equal(t, writeDeniedRingCap, len(fx.gate.nodes))
		fx.gate.mu.Unlock()
	})

	t.Run("concurrent flood stays bounded by default ring capacity and preserves monotonic queue order", func(t *testing.T) {
		fx := newWriteGateFixture(t, writeDeniedRingCap, false)
		fx.gate.now = func() time.Time {
			fx.mu.Lock()
			defer fx.mu.Unlock()
			fx.now = fx.now.Add(time.Microsecond)
			return fx.now
		}
		var wg sync.WaitGroup
		for worker := range 40 {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				ctx := peerProtoCtx(fmt.Sprintf("peer-%d", w), 14)
				for i := range 200 {
					fx.gate.NotifyWriteDenied(ctx, fmt.Sprintf("space-%d-%d", w, i))
				}
			}(worker)
		}
		wg.Wait()

		assert.Len(t, fx.streamPool.notices(), writeDeniedRingCap)
		fx.gate.mu.Lock()
		defer fx.gate.mu.Unlock()
		assert.Equal(t, writeDeniedRingCap, len(fx.gate.index))
		assert.Equal(t, writeDeniedRingCap, len(fx.gate.nodes))
		var walked int
		var prevAt time.Time
		for cur := fx.gate.head; cur >= 0; cur = fx.gate.nodes[cur].next {
			if walked > 0 {
				assert.False(t, fx.gate.nodes[cur].at.Before(prevAt))
			}
			prevAt = fx.gate.nodes[cur].at
			walked++
		}
		assert.Equal(t, writeDeniedRingCap, walked)
	})
}
