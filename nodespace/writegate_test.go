package nodespace

import (
	"context"
	"errors"
	"fmt"
	"slices"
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
	objMsg, _ := msg.(*spacesyncproto.ObjectSyncMessage)
	p.sent = append(p.sent, sentNotice{
		msg:     objMsg,
		peerIds: slices.Clone(peerIds),
	})
	return nil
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

		// Past cooldown at +10s: emits again.
		fx.advance(2 * time.Second)
		fx.gate.NotifyWriteDenied(ctx1, "spaceA")
		require.Len(t, fx.streamPool.notices(), 4)
	})

	t.Run("warm-up refresh preserves chronological order when ring fills", func(t *testing.T) {
		fx := newWriteGateFixture(t, 4, false)
		ctx := peerProtoCtx("peer1", 14)

		// Warm-up: 3 entries inserted while len < cap (3 < 4).
		fx.gate.NotifyWriteDenied(ctx, "s1")
		fx.gate.NotifyWriteDenied(ctx, "s2")
		fx.gate.NotifyWriteDenied(ctx, "s3")
		require.Len(t, fx.streamPool.notices(), 3)

		// Refresh s1 after cooldown while still in warm-up (len == 3 < 4).
		fx.advance(11 * time.Second)
		fx.gate.NotifyWriteDenied(ctx, "s1")
		require.Len(t, fx.streamPool.notices(), 4)

		// Fill to capacity with s4 at +12s, then overflow with s5: oldest expired s2 is evicted, not s1.
		fx.advance(time.Second)
		fx.gate.NotifyWriteDenied(ctx, "s4")
		fx.gate.NotifyWriteDenied(ctx, "s5")
		require.Len(t, fx.streamPool.notices(), 6)

		// s1 was refreshed 1s ago and remains inside cooldown; s2 was evicted and emits immediately.
		fx.gate.NotifyWriteDenied(ctx, "s1")
		require.Len(t, fx.streamPool.notices(), 6)

		fx.gate.NotifyWriteDenied(ctx, "s2")
		require.Len(t, fx.streamPool.notices(), 7)
	})

	t.Run("fixed ring capacity evicts oldest entry and bounds map size", func(t *testing.T) {
		fx := newWriteGateFixture(t, 3, false)
		ctx := peerProtoCtx("peer1", 14)

		fx.gate.NotifyWriteDenied(ctx, "s1")
		fx.gate.NotifyWriteDenied(ctx, "s2")
		fx.gate.NotifyWriteDenied(ctx, "s3")
		require.Len(t, fx.streamPool.notices(), 3)

		// Refresh s1 after cooldown on a full ring, then insert s4: s2 is oldest and gets evicted.
		fx.advance(11 * time.Second)
		fx.gate.NotifyWriteDenied(ctx, "s1")
		require.Len(t, fx.streamPool.notices(), 4)

		fx.gate.NotifyWriteDenied(ctx, "s4")
		require.Len(t, fx.streamPool.notices(), 5)

		fx.gate.mu.Lock()
		assert.Len(t, fx.gate.index, 3)
		assert.Len(t, fx.gate.nodes, 3)
		for k, slot := range fx.gate.index {
			assert.Equal(t, k, fx.gate.nodes[slot].key)
		}
		var walked int
		var prevAt time.Time
		for cur := fx.gate.head; cur >= 0; cur = fx.gate.nodes[cur].next {
			if walked > 0 {
				assert.False(t, fx.gate.nodes[cur].at.Before(prevAt))
			}
			prevAt = fx.gate.nodes[cur].at
			walked++
		}
		assert.Equal(t, 3, walked)
		fx.gate.mu.Unlock()

		// s1 and s4 were sent at +11s (still within cooldown); s2 was evicted so it sends immediately.
		fx.gate.NotifyWriteDenied(ctx, "s1")
		fx.gate.NotifyWriteDenied(ctx, "s4")
		require.Len(t, fx.streamPool.notices(), 5)

		fx.gate.NotifyWriteDenied(ctx, "s2")
		require.Len(t, fx.streamPool.notices(), 6)
	})

	t.Run("concurrent flood stays bounded by default ring capacity", func(t *testing.T) {
		fx := newWriteGateFixture(t, writeDeniedRingCap, false)
		var wg sync.WaitGroup
		for worker := range 8 {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				ctx := peerProtoCtx(fmt.Sprintf("peer-%d", w), 14)
				for i := range 1000 {
					fx.gate.NotifyWriteDenied(ctx, fmt.Sprintf("space-%d-%d", w, i))
				}
			}(worker)
		}
		wg.Wait()

		fx.gate.mu.Lock()
		defer fx.gate.mu.Unlock()
		assert.Equal(t, writeDeniedRingCap, len(fx.gate.index))
		assert.Equal(t, writeDeniedRingCap, len(fx.gate.nodes))
	})
}
