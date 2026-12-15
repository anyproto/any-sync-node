package nodespace

import (
	"context"
	"strconv"
	"sync"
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
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorclient/mock_coordinatorclient"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/nodeconf/mock_nodeconf"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/anyproto/any-sync-node/nodestorage/mock_nodestorage"
)

const (
	testClientPeerId = "clientPeerId"
	testTreePeerId   = "treePeerId"
)

type rpcStubConfig struct {
	auth auth.Config
}

func (c rpcStubConfig) Init(*app.App) error      { return nil }
func (c rpcStubConfig) Name() string             { return "config" }
func (c rpcStubConfig) GetMetric() metric.Config { return metric.Config{} }
func (c rpcStubConfig) GetAuth() auth.Config     { return c.auth }

type requestLogEntry struct {
	fields map[string]any
	rpc    string
}

type recordingMetric struct {
	metric.Metric
	entries []requestLogEntry
	mu      sync.Mutex
}

func (m *recordingMetric) RequestLog(ctx context.Context, rpc string, fields ...zap.Field) {
	enc := zapcore.NewMapObjectEncoder()
	for _, f := range fields {
		f.AddTo(enc)
	}
	m.mu.Lock()
	m.entries = append(m.entries, requestLogEntry{
		rpc:    rpc,
		fields: enc.Fields,
	})
	m.mu.Unlock()
	m.Metric.RequestLog(ctx, rpc, fields...)
}

func (m *recordingMetric) lastEntry() (requestLogEntry, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.entries) == 0 {
		return requestLogEntry{}, false
	}
	return m.entries[len(m.entries)-1], true
}

type rpcHandlerFixture struct {
	handler           *rpcHandler
	coordClient       *mock_coordinatorclient.MockCoordinatorClient
	confService       *mock_nodeconf.MockService
	metric            *recordingMetric
	networkKey        crypto.PrivKey
	accountKey        crypto.PrivKey
	spaceLoads        atomic.Int32
	lastAccessUpdates atomic.Int32
}

func (fx *rpcHandlerFixture) clientCtx(t *testing.T, syncReceipt []byte) context.Context {
	t.Helper()
	return fx.peerCtx(t, testClientPeerId, syncReceipt)
}

func (fx *rpcHandlerFixture) treePeerCtx(t *testing.T) context.Context {
	t.Helper()
	return fx.peerCtx(t, testTreePeerId, nil)
}

func (fx *rpcHandlerFixture) peerCtx(t *testing.T, peerId string, syncReceipt []byte) context.Context {
	t.Helper()
	identity, err := fx.accountKey.GetPublic().Marshall()
	require.NoError(t, err)
	ctx := peer.CtxWithPeerId(context.Background(), peerId)
	ctx = peer.CtxWithIdentity(ctx, identity)
	if syncReceipt != nil {
		ctx = peer.CtxWithHeaders(ctx, map[string][]byte{
			auth.HeaderSyncReceipt: syncReceipt,
		})
	}
	return ctx
}

func (fx *rpcHandlerFixture) issueSyncReceipt(t *testing.T, spaceId string, perm authproto.Permission) []byte {
	t.Helper()
	now := uint64(time.Now().Unix())
	validUntil := now + 3600
	raw, err := auth.IssueReceipt(fx.networkKey, auth.ReceiptParams{
		Account:    fx.accountKey.GetPublic(),
		IssuedAt:   now - 60,
		ValidUntil: validUntil,
		Grants: []*authproto.Grant{
			{
				Perms:      []authproto.Permission{perm},
				ValidUntil: validUntil,
				Scope: &authproto.Grant_Spaces{
					Spaces: &authproto.SpaceList{SpaceIds: []string{spaceId}},
				},
			},
		},
	})
	require.NoError(t, err)
	return raw
}

func (fx *rpcHandlerFixture) spaceCredential(t *testing.T, spaceId string) []byte {
	t.Helper()
	receipt, err := coordinatorproto.PrepareSpaceReceipt(
		spaceId,
		testClientPeerId,
		time.Hour,
		fx.accountKey.GetPublic(),
		fx.networkKey,
	)
	require.NoError(t, err)
	raw, err := receipt.MarshalVT()
	require.NoError(t, err)
	return raw
}

func (fx *rpcHandlerFixture) deniedCount(t *testing.T, op, reason string, enforced bool) float64 {
	t.Helper()
	families, err := fx.metric.Registry().Gather()
	require.NoError(t, err)
	wantEnforced := strconv.FormatBool(enforced)
	for _, mf := range families {
		if mf.GetName() != "auth_write_denied_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			var gotOp, gotReason, gotEnforced string
			for _, lp := range m.GetLabel() {
				switch lp.GetName() {
				case "op":
					gotOp = lp.GetValue()
				case "reason":
					gotReason = lp.GetValue()
				case "enforced":
					gotEnforced = lp.GetValue()
				}
			}
			if gotOp == op && gotReason == reason && gotEnforced == wantEnforced {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func newRpcHandlerFixture(t *testing.T, authSvc auth.AuthService, authConf auth.Config) *rpcHandlerFixture {
	t.Helper()
	ctrl := gomock.NewController(t)

	networkKey, networkPub, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	accountKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)

	confService := mock_nodeconf.NewMockService(ctrl)
	netConf := nodeconf.Configuration{
		Id:        "conf1",
		NetworkId: networkPub.Network(),
		Epoch:     1,
		Nodes: []nodeconf.Node{
			{PeerId: testTreePeerId, Types: []nodeconf.NodeType{nodeconf.NodeTypeTree}},
		},
	}
	confService.EXPECT().Name().Return(nodeconf.CName).AnyTimes()
	confService.EXPECT().Configuration().Return(netConf).AnyTimes()
	confService.EXPECT().ObserveChanges(gomock.Any()).AnyTimes()
	confService.EXPECT().IsResponsible(gomock.Any()).Return(true).AnyTimes()
	confService.EXPECT().NodeTypes(gomock.Any()).DoAndReturn(func(nodeId string) []nodeconf.NodeType {
		if nodeId == testTreePeerId {
			return []nodeconf.NodeType{nodeconf.NodeTypeTree}
		}
		return nil
	}).AnyTimes()

	a := new(app.App)
	baseMetric := metric.New()
	m := &recordingMetric{Metric: baseMetric}
	a.Register(rpcStubConfig{auth: authConf}).
		Register(confService).
		Register(baseMetric)
	require.NoError(t, baseMetric.Init(a))

	if authSvc == nil {
		authSvc = auth.New()
		a.Register(authSvc)
		require.NoError(t, authSvc.Init(a))
		t.Cleanup(func() {
			require.NoError(t, authSvc.Close(context.Background()))
		})
	}

	fx := &rpcHandlerFixture{
		coordClient: mock_coordinatorclient.NewMockCoordinatorClient(ctrl),
		confService: confService,
		metric:      m,
		networkKey:  networkKey,
		accountKey:  accountKey,
	}

	mockSpace := mock_commonspace.NewMockSpace(ctrl)
	mockSpace.EXPECT().Close().Return(nil).AnyTimes()
	mockSpace.EXPECT().TryClose(gomock.Any()).Return(false, nil).AnyTimes()

	indexStorage := mock_nodestorage.NewMockIndexStorage(ctrl)
	indexStorage.EXPECT().UpdateLastAccess(gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, string) error {
			fx.lastAccessUpdates.Add(1)
			return nil
		},
	).AnyTimes()
	nodeStorage := mock_nodestorage.NewMockNodeStorage(ctrl)
	nodeStorage.EXPECT().IndexStorage().Return(indexStorage).AnyTimes()

	spaceCache := ocache.New(func(context.Context, string) (ocache.Object, error) {
		fx.spaceLoads.Add(1)
		return mockSpace, nil
	})
	t.Cleanup(func() {
		require.NoError(t, spaceCache.Close())
	})

	svc := &service{
		spaceCache:           spaceCache,
		confService:          confService,
		spaceStorageProvider: nodeStorage,
		metric:               m,
		coordClient:          fx.coordClient,
		auth:                 authSvc,
	}
	fx.handler = &rpcHandler{s: svc}
	return fx
}

func spacePushReq(spaceId string, credential []byte) *spacesyncproto.SpacePushRequest {
	return &spacesyncproto.SpacePushRequest{
		Payload: &spacesyncproto.SpacePayload{
			SpaceHeader: &spacesyncproto.RawSpaceHeaderWithId{
				Id:        spaceId,
				RawHeader: []byte("header"),
			},
			AclPayloadId:           "aclId",
			AclPayload:             []byte("acl"),
			SpaceSettingsPayloadId: "settingsId",
			SpaceSettingsPayload:   []byte("settings"),
		},
		Credential: credential,
	}
}

func TestRpcHandler_SpacePush(t *testing.T) {
	wantAction := auth.Action{
		SpaceId: testSpaceId,
		Op:      "spacePush",
		Perm:    authproto.Permission_SyncWrite,
	}

	t.Run("mock auth denies client before checkReceipt and GetSpace", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mockAuth := mock_auth.NewMockAuthService(ctrl)
		fx := newRpcHandlerFixture(t, mockAuth, auth.Config{})

		mockAuth.EXPECT().IsAllow(gomock.Any(), wantAction).Return(false)

		// Credential is nil: checkReceipt would return ErrReceiptInvalid if reached.
		resp, err := fx.handler.SpacePush(fx.clientCtx(t, nil), spacePushReq(testSpaceId, nil))
		require.ErrorIs(t, err, auth.ErrGrantRequired)
		assert.Nil(t, resp)
		assert.Zero(t, fx.spaceLoads.Load())
		assert.Zero(t, fx.lastAccessUpdates.Load())
	})

	t.Run("mock auth allows client", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mockAuth := mock_auth.NewMockAuthService(ctrl)
		fx := newRpcHandlerFixture(t, mockAuth, auth.Config{})

		mockAuth.EXPECT().IsAllow(gomock.Any(), wantAction).Return(true)

		resp, err := fx.handler.SpacePush(
			fx.clientCtx(t, nil),
			spacePushReq(testSpaceId, fx.spaceCredential(t, testSpaceId)),
		)
		require.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, int32(1), fx.spaceLoads.Load())
		assert.Equal(t, int32(1), fx.lastAccessUpdates.Load())
	})

	t.Run("real auth allows client with valid signed sync receipt", func(t *testing.T) {
		fx := newRpcHandlerFixture(t, nil, auth.Config{Enforced: true})
		receipt := fx.issueSyncReceipt(t, testSpaceId, authproto.Permission_SyncWrite)

		resp, err := fx.handler.SpacePush(
			fx.clientCtx(t, receipt),
			spacePushReq(testSpaceId, fx.spaceCredential(t, testSpaceId)),
		)
		require.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, int32(1), fx.spaceLoads.Load())
		assert.Zero(t, fx.deniedCount(t, "spacePush", "missing", true))
	})

	t.Run("real auth denies missing receipt when enforced", func(t *testing.T) {
		fx := newRpcHandlerFixture(t, nil, auth.Config{Enforced: true})

		resp, err := fx.handler.SpacePush(fx.clientCtx(t, nil), spacePushReq(testSpaceId, nil))
		require.ErrorIs(t, err, auth.ErrGrantRequired)
		assert.Nil(t, resp)
		assert.Zero(t, fx.spaceLoads.Load())
		assert.Equal(t, float64(1), fx.deniedCount(t, "spacePush", "missing", true))
	})

	t.Run("real auth allows missing receipt and counts would-deny when not enforced", func(t *testing.T) {
		fx := newRpcHandlerFixture(t, nil, auth.Config{Enforced: false})

		resp, err := fx.handler.SpacePush(
			fx.clientCtx(t, nil),
			spacePushReq(testSpaceId, fx.spaceCredential(t, testSpaceId)),
		)
		require.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, int32(1), fx.spaceLoads.Load())
		assert.Equal(t, float64(1), fx.deniedCount(t, "spacePush", "missing", false))
	})

	t.Run("real auth exempts nodeconf tree peer without receipt", func(t *testing.T) {
		fx := newRpcHandlerFixture(t, nil, auth.Config{Enforced: true})

		resp, err := fx.handler.SpacePush(fx.treePeerCtx(t), spacePushReq(testSpaceId, nil))
		require.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, int32(1), fx.spaceLoads.Load())
		assert.Zero(t, fx.deniedCount(t, "spacePush", "missing", true))
	})
}

func TestRpcHandler_AclAddRecord(t *testing.T) {
	wantAction := auth.Action{
		SpaceId: testSpaceId,
		Op:      "aclAddRecord",
		Perm:    authproto.Permission_SyncWrite,
	}

	rawRec := &consensusproto.RawRecord{Payload: []byte("acl-record")}
	recBytes, err := rawRec.MarshalVT()
	require.NoError(t, err)

	t.Run("empty spaceId rejected before auth check", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mockAuth := mock_auth.NewMockAuthService(ctrl)
		fx := newRpcHandlerFixture(t, mockAuth, auth.Config{})

		resp, err := fx.handler.AclAddRecord(fx.clientCtx(t, nil), &spacesyncproto.AclAddRecordRequest{
			SpaceId: "",
			Payload: recBytes,
		})
		require.ErrorIs(t, err, spacesyncproto.ErrUnexpected)
		assert.Nil(t, resp)
		assert.Zero(t, fx.spaceLoads.Load())
	})

	t.Run("mock auth denies client without calling coordClient", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mockAuth := mock_auth.NewMockAuthService(ctrl)
		fx := newRpcHandlerFixture(t, mockAuth, auth.Config{})

		mockAuth.EXPECT().IsAllow(gomock.Any(), wantAction).Return(false)

		// Invalid protobuf bytes also verify the gate runs before UnmarshalVT and coordClient.AclAddRecord.
		resp, err := fx.handler.AclAddRecord(fx.clientCtx(t, nil), &spacesyncproto.AclAddRecordRequest{
			SpaceId: testSpaceId,
			Payload: []byte{0xff, 0xff},
		})
		require.ErrorIs(t, err, auth.ErrGrantRequired)
		assert.Nil(t, resp)
		assert.Zero(t, fx.spaceLoads.Load())
	})

	t.Run("mock auth allows client and proxies to coordClient", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mockAuth := mock_auth.NewMockAuthService(ctrl)
		fx := newRpcHandlerFixture(t, mockAuth, auth.Config{})

		mockAuth.EXPECT().IsAllow(gomock.Any(), wantAction).Return(true)
		fx.coordClient.EXPECT().
			AclAddRecord(gomock.Any(), testSpaceId, gomock.AssignableToTypeOf(&consensusproto.RawRecord{})).
			DoAndReturn(func(_ context.Context, spaceId string, rec *consensusproto.RawRecord) (*consensusproto.RawRecordWithId, error) {
				assert.Equal(t, testSpaceId, spaceId)
				assert.Equal(t, rawRec.Payload, rec.Payload)
				return &consensusproto.RawRecordWithId{
					Id:      "rec-1",
					Payload: recBytes,
				}, nil
			})

		resp, err := fx.handler.AclAddRecord(fx.clientCtx(t, nil), &spacesyncproto.AclAddRecordRequest{
			SpaceId: testSpaceId,
			Payload: recBytes,
		})
		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, "rec-1", resp.RecordId)
		assert.Equal(t, recBytes, resp.Payload)
		assert.Equal(t, int32(1), fx.spaceLoads.Load())
	})

	t.Run("real auth denies missing receipt when enforced and allows signed receipt", func(t *testing.T) {
		fx := newRpcHandlerFixture(t, nil, auth.Config{Enforced: true})

		resp, err := fx.handler.AclAddRecord(fx.clientCtx(t, nil), &spacesyncproto.AclAddRecordRequest{
			SpaceId: testSpaceId,
			Payload: recBytes,
		})
		require.ErrorIs(t, err, auth.ErrGrantRequired)
		assert.Nil(t, resp)
		assert.Equal(t, float64(1), fx.deniedCount(t, "aclAddRecord", "missing", true))

		fx.coordClient.EXPECT().
			AclAddRecord(gomock.Any(), testSpaceId, gomock.AssignableToTypeOf(&consensusproto.RawRecord{})).
			Return(&consensusproto.RawRecordWithId{Id: "rec-2", Payload: recBytes}, nil)

		receipt := fx.issueSyncReceipt(t, testSpaceId, authproto.Permission_SyncWrite)
		resp, err = fx.handler.AclAddRecord(fx.clientCtx(t, receipt), &spacesyncproto.AclAddRecordRequest{
			SpaceId: testSpaceId,
			Payload: recBytes,
		})
		require.NoError(t, err)
		require.NotNil(t, resp)
		assert.Equal(t, "rec-2", resp.RecordId)
	})
}

func TestRpcHandler_RequestLogPrivacy(t *testing.T) {
	fx := newRpcHandlerFixture(t, nil, auth.Config{Enforced: true})

	_, err := fx.handler.SpacePush(fx.clientCtx(t, nil), spacePushReq(testSpaceId, nil))
	require.ErrorIs(t, err, auth.ErrGrantRequired)
	entry, ok := fx.metric.lastEntry()
	require.True(t, ok)
	assert.Equal(t, "space.spacePush", entry.rpc)
	assert.Equal(t, errAccessDenied.Error(), entry.fields["error"])
	assert.NotContains(t, entry.fields["error"], auth.ErrGrantRequired.Error())
	assert.Equal(t, testSpaceId, entry.fields["spaceId"])

	_, err = fx.handler.AclAddRecord(fx.clientCtx(t, nil), &spacesyncproto.AclAddRecordRequest{
		SpaceId: testSpaceId,
		Payload: []byte("raw"),
	})
	require.ErrorIs(t, err, auth.ErrGrantRequired)
	entry, ok = fx.metric.lastEntry()
	require.True(t, ok)
	assert.Equal(t, "space.aclAddRecord", entry.rpc)
	assert.Equal(t, errAccessDenied.Error(), entry.fields["error"])
	assert.NotContains(t, entry.fields["error"], auth.ErrGrantRequired.Error())
	assert.Equal(t, testSpaceId, entry.fields["spaceId"])

	receipt := fx.issueSyncReceipt(t, testSpaceId, authproto.Permission_SyncWrite)
	_, err = fx.handler.SpacePush(
		fx.clientCtx(t, receipt),
		spacePushReq(testSpaceId, fx.spaceCredential(t, testSpaceId)),
	)
	require.NoError(t, err)
	entry, ok = fx.metric.lastEntry()
	require.True(t, ok)
	assert.Equal(t, "space.spacePush", entry.rpc)
	assert.Equal(t, testSpaceId, entry.fields["spaceId"])
	_, hasErr := entry.fields["error"]
	assert.False(t, hasErr)
}
