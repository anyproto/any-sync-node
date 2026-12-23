package nodespace

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/auth/mock_auth"
	"github.com/anyproto/any-sync/commonspace/mock_commonspace"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/commonspace/sync/objectsync/objectmessages"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/net/streampool"
	"github.com/anyproto/any-sync/util/multiqueue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/anyproto/any-sync-node/nodestorage"
)

const testStreamSpaceId = "bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi.1k2"

type stubSpaceGetter struct {
	getFn func(ctx context.Context, id string) (NodeSpace, error)
	calls atomic.Int32
}

func (s *stubSpaceGetter) Init(*app.App) error         { return nil }
func (s *stubSpaceGetter) Name() string                { return CName }
func (s *stubSpaceGetter) Run(context.Context) error   { return nil }
func (s *stubSpaceGetter) Close(context.Context) error { return nil }

func (s *stubSpaceGetter) GetSpace(ctx context.Context, id string) (NodeSpace, error) {
	s.calls.Add(1)
	if s.getFn != nil {
		return s.getFn(ctx, id)
	}
	return nil, nil
}

func (s *stubSpaceGetter) PickSpace(context.Context, string) (NodeSpace, error) { return nil, nil }
func (s *stubSpaceGetter) EvictSpace(context.Context, string) error             { return nil }
func (s *stubSpaceGetter) Cache() ocache.OCache                                 { return nil }
func (s *stubSpaceGetter) SetAclObserver(func(spaceId string))                  {}

func (s *stubSpaceGetter) GetStats(context.Context, string, int) (nodestorage.SpaceStats, error) {
	return nodestorage.SpaceStats{}, nil
}

type streamOpenerFixture struct {
	opener      *streamOpener
	mockAuth    *mock_auth.MockAuthService
	streamPool  *recordingStreamPool
	spaceGetter *stubSpaceGetter
	writeGate   *writeGate
}

func newStreamOpenerFixture(t *testing.T) *streamOpenerFixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	mockAuth := mock_auth.NewMockAuthService(ctrl)
	mockAuth.EXPECT().Name().Return(auth.CName).AnyTimes()
	mockAuth.EXPECT().Init(gomock.Any()).Return(nil).AnyTimes()

	sp := &recordingStreamPool{}
	sg := &stubSpaceGetter{}
	wg := newWriteGate(writeDeniedRingCap, writeDeniedCooldown)
	opener := NewStreamOpener().(*streamOpener)

	a := new(app.App)
	a.Register(mockAuth).
		Register(sp).
		Register(sg).
		Register(wg).
		Register(opener)
	require.NoError(t, wg.Init(a))
	require.NoError(t, opener.Init(a))

	return &streamOpenerFixture{
		opener:      opener,
		mockAuth:    mockAuth,
		streamPool:  sp,
		spaceGetter: sg,
		writeGate:   wg,
	}
}

func newHeadUpdateMsg(t *testing.T, spaceId string, payload []byte) *objectmessages.HeadUpdate {
	t.Helper()
	raw := objectmessages.NewMessage()
	raw.SpaceId = spaceId
	raw.ObjectId = "obj-1"
	raw.Payload = payload
	hu := &objectmessages.HeadUpdate{}
	require.NoError(t, hu.SetProtoMessage(raw))
	return hu
}

func TestStreamOpener_HandleMessage(t *testing.T) {
	t.Run("incoming WriteDenied frame short-circuits without touching streamPool or closing stream", func(t *testing.T) {
		fx := newStreamOpenerFixture(t)
		ctx := peerProtoCtx(testClientPeerId, 14)

		raw := objectmessages.NewMessage()
		raw.WriteDenied = &spacesyncproto.WriteDenied{
			SpaceId: testStreamSpaceId,
			Perm:    authproto.Permission_SyncWrite,
		}
		raw.Payload = []byte("ignored")
		hu := &objectmessages.HeadUpdate{}
		require.NoError(t, hu.SetProtoMessage(raw))
		require.NotNil(t, hu.WriteDenied())
		require.NotNil(t, hu.Bytes)

		require.NoError(t, fx.opener.HandleMessage(ctx, testClientPeerId, hu))
		assert.Nil(t, hu.Bytes)
		assert.Empty(t, fx.streamPool.added())
		assert.Empty(t, fx.streamPool.removed())
		assert.Empty(t, fx.streamPool.notices())
		assert.Zero(t, fx.spaceGetter.calls.Load())
	})

	t.Run("subscriptions stay ungated and keep stream open", func(t *testing.T) {
		fx := newStreamOpenerFixture(t)
		ctx := peerProtoCtx(testClientPeerId, 14)

		subBytes, err := (&spacesyncproto.SpaceSubscription{
			SpaceIds: []string{"spaceA", "spaceB"},
			Action:   spacesyncproto.SpaceSubscriptionAction_Subscribe,
		}).MarshalVT()
		require.NoError(t, err)

		require.NoError(t, fx.opener.HandleMessage(ctx, testClientPeerId, newHeadUpdateMsg(t, "", subBytes)))
		assert.Equal(t, []string{"spaceA", "spaceB"}, fx.streamPool.added())

		unsubBytes, err := (&spacesyncproto.SpaceSubscription{
			SpaceIds: []string{"spaceA"},
			Action:   spacesyncproto.SpaceSubscriptionAction_Unsubscribe,
		}).MarshalVT()
		require.NoError(t, err)

		require.NoError(t, fx.opener.HandleMessage(ctx, testClientPeerId, newHeadUpdateMsg(t, "", unsubBytes)))
		assert.Equal(t, []string{"spaceA"}, fx.streamPool.removed())
		assert.Zero(t, fx.spaceGetter.calls.Load())
		assert.Empty(t, fx.streamPool.notices())
	})

	t.Run("malformed or oversized spaceId closes stream before IsAllow and NotifyWriteDenied", func(t *testing.T) {
		fx := newStreamOpenerFixture(t)
		ctx := peerProtoCtx(testClientPeerId, 14)

		badIds := []string{
			strings.Repeat("a", 1<<20) + ".1",
			strings.Repeat("a", maxSpaceIdLen-1) + ".1",
			"spaceId",
			".1",
			"space.",
			".",
			"..",
			"../space.1",
			"a.b.c",
			"space/1.a",
			`space\1.a`,
			"space .1",
			"space.1\n",
			"space.1\x00",
			"space.1-bad",
		}
		for _, bad := range badIds {
			hu := newHeadUpdateMsg(t, bad, []byte("head-update"))
			err := fx.opener.HandleMessage(ctx, testClientPeerId, hu)
			require.ErrorIs(t, err, errInvalidSpaceId)
			assert.Nil(t, hu.Bytes)
		}
		assert.Zero(t, fx.spaceGetter.calls.Load())
		assert.Empty(t, fx.streamPool.notices())
		fx.writeGate.mu.Lock()
		assert.Empty(t, fx.writeGate.index)
		fx.writeGate.mu.Unlock()
	})

	t.Run("denied HeadUpdate drops frame with nil error before GetSpace and notifies peer", func(t *testing.T) {
		fx := newStreamOpenerFixture(t)
		ctx := peerProtoCtx(testClientPeerId, 14)

		fx.mockAuth.EXPECT().IsAllow(ctx, auth.Action{
			SpaceId: testStreamSpaceId,
			Op:      "objectSyncStream",
			Perm:    authproto.Permission_SyncWrite,
		}).Return(false)

		hu := newHeadUpdateMsg(t, testStreamSpaceId, []byte("head-update"))
		err := fx.opener.HandleMessage(ctx, testClientPeerId, hu)
		require.NoError(t, err)
		assert.Zero(t, fx.spaceGetter.calls.Load())
		assert.Nil(t, hu.Bytes)

		notices := fx.streamPool.notices()
		require.Len(t, notices, 1)
		assert.Equal(t, []string{testClientPeerId}, notices[0].peerIds)
		require.NotNil(t, notices[0].msg.GetWriteDenied())
		assert.Equal(t, testStreamSpaceId, notices[0].msg.GetWriteDenied().GetSpaceId())
		assert.Equal(t, authproto.Permission_SyncWrite, notices[0].msg.GetWriteDenied().GetPerm())
	})

	t.Run("allowed HeadUpdate loads space and forwards message", func(t *testing.T) {
		fx := newStreamOpenerFixture(t)
		ctrl := gomock.NewController(t)
		ctx := peerProtoCtx(testClientPeerId, 14)

		maxValidSpaceId := strings.Repeat("a", maxSpaceIdLen-2) + ".1"
		for _, validId := range []string{testStreamSpaceId, "space.1", maxValidSpaceId} {
			mockSpace := mock_commonspace.NewMockSpace(ctrl)
			fx.spaceGetter.getFn = func(_ context.Context, id string) (NodeSpace, error) {
				assert.Equal(t, validId, id)
				return mockSpace, nil
			}

			hu := newHeadUpdateMsg(t, validId, []byte("head-update"))
			fx.mockAuth.EXPECT().IsAllow(ctx, auth.Action{
				SpaceId: validId,
				Op:      "objectSyncStream",
				Perm:    authproto.Permission_SyncWrite,
			}).Return(true)
			mockSpace.EXPECT().HandleMessage(ctx, hu).Return(nil)

			require.NoError(t, fx.opener.HandleMessage(ctx, testClientPeerId, hu))
		}
		assert.Equal(t, int32(3), fx.spaceGetter.calls.Load())
		assert.Empty(t, fx.streamPool.notices())
	})

	t.Run("GetSpace error after IsAllow drops the HeadUpdate and keeps the stream open", func(t *testing.T) {
		fx := newStreamOpenerFixture(t)
		ctx := peerProtoCtx(testClientPeerId, 14)
		fx.spaceGetter.getFn = func(_ context.Context, id string) (NodeSpace, error) {
			assert.Equal(t, testStreamSpaceId, id)
			return nil, errors.New("space load failed")
		}
		fx.mockAuth.EXPECT().IsAllow(ctx, auth.Action{
			SpaceId: testStreamSpaceId,
			Op:      "objectSyncStream",
			Perm:    authproto.Permission_SyncWrite,
		}).Return(true)

		hu := newHeadUpdateMsg(t, testStreamSpaceId, []byte("head-update"))
		require.NoError(t, fx.opener.HandleMessage(ctx, testClientPeerId, hu))
		assert.Equal(t, int32(1), fx.spaceGetter.calls.Load())
		assert.Nil(t, hu.Bytes)
		assert.Empty(t, fx.streamPool.notices())
	})
}

// TestStreamOpener_SharedStream reads a real stream, because it is the stream pool
// that closes the stream on an error of the handler
func TestStreamOpener_SharedStream(t *testing.T) {
	const (
		healthySpaceId = "healthy.1"
		failingSpaceId = "failing.1"
	)
	for _, tc := range []struct {
		name string
		// getFailing is GetSpace for failingSpaceId
		getFailing func(ctrl *gomock.Controller) (NodeSpace, error)
	}{
		{
			name: "space the node doesn't have",
			getFailing: func(*gomock.Controller) (NodeSpace, error) {
				return nil, spacesyncproto.ErrSpaceMissing
			},
		},
		{
			name: "space closed after it was found",
			getFailing: func(ctrl *gomock.Controller) (NodeSpace, error) {
				sp := mock_commonspace.NewMockSpace(ctrl)
				sp.EXPECT().HandleMessage(gomock.Any(), gomock.Any()).Return(multiqueue.ErrClosed)
				return sp, nil
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newStreamOpenerFixture(t)
			ctrl := gomock.NewController(t)
			fx.mockAuth.EXPECT().IsAllow(gomock.Any(), gomock.Any()).Return(true).Times(3)

			delivered := make(chan string, 2)
			healthySpace := mock_commonspace.NewMockSpace(ctrl)
			healthySpace.EXPECT().HandleMessage(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, msg *objectmessages.HeadUpdate) error {
					delivered <- msg.ObjectId()
					return nil
				},
			).Times(2)
			fx.spaceGetter.getFn = func(_ context.Context, id string) (NodeSpace, error) {
				if id == failingSpaceId {
					return tc.getFailing(ctrl)
				}
				return healthySpace, nil
			}

			stream := fx.openClientStream(t)
			for _, msg := range []*spacesyncproto.ObjectSyncMessage{
				{SpaceId: healthySpaceId, ObjectId: "before"},
				{SpaceId: failingSpaceId, ObjectId: "failing"},
				{SpaceId: healthySpaceId, ObjectId: "after"},
			} {
				require.NoError(t, stream.Send(msg))
			}
			for _, want := range []string{"before", "after"} {
				select {
				case got := <-delivered:
					assert.Equal(t, want, got)
				case <-time.After(5 * time.Second):
					require.Failf(t, "head update not delivered", "objectId: %s", want)
				}
			}
		})
	}
}

// openClientStream opens an object sync stream to a node that reads it with the opener
func (fx *streamOpenerFixture) openClientStream(t *testing.T) spacesyncproto.DRPCSpaceSync_ObjectSyncStreamClient {
	t.Helper()
	ctx := context.Background()
	node := &rpcHandler{s: &service{streamPool: streampool.NewStreamPool(fx.opener, streampool.StreamConfig{})}}
	testServer := rpctest.NewTestServer()
	require.NoError(t, spacesyncproto.DRPCRegisterSpaceSync(testServer, node))
	nodePeer, err := testServer.Dial("node")
	require.NoError(t, err)
	t.Cleanup(func() { _ = nodePeer.Close() })
	conn, err := nodePeer.AcquireDrpcConn(ctx)
	require.NoError(t, err)
	stream, err := spacesyncproto.NewDRPCSpaceSyncClient(conn).ObjectSyncStream(ctx)
	require.NoError(t, err)
	return stream
}
