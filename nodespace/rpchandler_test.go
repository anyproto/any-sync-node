package nodespace

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	anystore "github.com/anyproto/any-store"
	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/auth/mock_auth"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/mock_commonspace"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/recordverifier"
	"github.com/anyproto/any-sync/commonspace/object/acl/syncacl"
	"github.com/anyproto/any-sync/commonspace/object/keyvalue"
	"github.com/anyproto/any-sync/commonspace/object/keyvalue/keyvaluestorage"
	"github.com/anyproto/any-sync/commonspace/object/keyvalue/keyvaluestorage/innerstorage"
	"github.com/anyproto/any-sync/commonspace/object/keyvalue/kvinterfaces"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacestate"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	commonsync "github.com/anyproto/any-sync/commonspace/sync"
	"github.com/anyproto/any-sync/commonspace/sync/syncdeps"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorclient/mock_coordinatorclient"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/nodeconf/mock_nodeconf"
	"github.com/anyproto/any-sync/testutil/accounttest"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"storj.io/drpc"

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

type noopSyncService struct{}

func (noopSyncService) Init(*app.App) error                                       { return nil }
func (noopSyncService) Name() string                                              { return commonsync.CName }
func (noopSyncService) BroadcastMessage(context.Context, drpc.Message) error      { return nil }
func (noopSyncService) HandleMessage(context.Context, drpc.Message) error         { return nil }
func (noopSyncService) QueueRequest(context.Context, syncdeps.Request) error      { return nil }
func (noopSyncService) CloseReceiveQueue(string) error                            { return nil }
func (noopSyncService) HandleStreamRequest(context.Context, syncdeps.Request, drpc.Stream) error {
	return nil
}
func (noopSyncService) SendRequest(context.Context, syncdeps.Request, syncdeps.ResponseCollector) error {
	return nil
}

type storeElementsFixture struct {
	serverKV   kvinterfaces.KeyValueService
	clientKV   kvinterfaces.KeyValueService
	mockAuth   *mock_auth.MockAuthService
	streamPool *recordingStreamPool
	testServer *rpctest.TestServer
	clientKeys *accountdata.AccountKeys
	serverKeys *accountdata.AccountKeys
	spaceId    string
}

func (fx *storeElementsFixture) putServer(t *testing.T, key, val string) string {
	t.Helper()
	require.NoError(t, fx.serverKV.DefaultStore().Set(context.Background(), key, []byte(val)))
	var keyPeerId string
	err := fx.serverKV.DefaultStore().InnerStorage().IteratePrefix(context.Background(), key, func(kv innerstorage.KeyValue) error {
		if kv.Key == key {
			keyPeerId = kv.KeyPeerId
		}
		return nil
	})
	require.NoError(t, err)
	require.NotEmpty(t, keyPeerId)
	return keyPeerId
}

func (fx *storeElementsFixture) buildClientUpload(t *testing.T, key, val string) *spacesyncproto.StoreKeyValue {
	t.Helper()
	require.NoError(t, fx.clientKV.DefaultStore().Set(context.Background(), key, []byte(val)))
	var protoKV *spacesyncproto.StoreKeyValue
	err := fx.clientKV.DefaultStore().InnerStorage().IteratePrefix(context.Background(), key, func(kv innerstorage.KeyValue) error {
		if kv.Key == key {
			protoKV = kv.Proto()
		}
		return nil
	})
	require.NoError(t, err)
	require.NotNil(t, protoKV)
	return protoKV
}

func (fx *storeElementsFixture) serverHasValue(t *testing.T, key, val string) bool {
	t.Helper()
	var found bool
	err := fx.serverKV.DefaultStore().GetAll(context.Background(), key, func(decryptor keyvaluestorage.Decryptor, values []innerstorage.KeyValue) error {
		for _, v := range values {
			decrypted, err := decryptor(v)
			require.NoError(t, err)
			if bytes.Equal(decrypted, []byte(val)) {
				found = true
			}
		}
		return nil
	})
	require.NoError(t, err)
	return found
}

func (fx *storeElementsFixture) openClientStream(t *testing.T) spacesyncproto.DRPCSpaceSync_StoreElementsClient {
	t.Helper()
	clientId, err := fx.clientKeys.SignKey.GetPublic().Marshall()
	require.NoError(t, err)
	serverId, err := fx.serverKeys.SignKey.GetPublic().Marshall()
	require.NoError(t, err)

	mcAtServer, mcAtClient := rpctest.MultiConnPairWithClientServerIdentity(
		fx.clientKeys.PeerId,
		fx.serverKeys.PeerId,
		clientId,
		serverId,
	)
	clientTestServer := rpctest.NewTestServer()
	srvPeer, err := peer.NewPeer(mcAtServer, fx.testServer)
	require.NoError(t, err)
	cliPeer, err := peer.NewPeer(mcAtClient, clientTestServer)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = cliPeer.Close()
		_ = srvPeer.Close()
	})

	conn, err := cliPeer.AcquireDrpcConn(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() {
		cliPeer.ReleaseDrpcConn(context.Background(), conn)
	})

	stream, err := spacesyncproto.NewDRPCSpaceSyncClient(conn).StoreElements(context.Background())
	require.NoError(t, err)
	return stream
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

	t.Run("push that joins a failing load creates the space", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			mockAuth := mock_auth.NewMockAuthService(gomock.NewController(t))
			mockAuth.EXPECT().IsAllow(gomock.Any(), wantAction).Return(true)
			fx := newRpcHandlerFixture(t, mockAuth, auth.Config{})
			fail := make(chan struct{})
			created := mock_commonspace.NewMockSpace(gomock.NewController(t))
			created.EXPECT().Close().Return(nil)
			// as the space service does: only a load that knows the description creates the space
			fx.handler.s.spaceCache = ocache.New(func(ctx context.Context, _ string) (ocache.Object, error) {
				if _, ok := ctx.Value(commonspace.AddSpaceCtxKey).(commonspace.SpaceDescription); ok {
					return created, nil
				}
				<-fail
				return nil, spacesyncproto.ErrSpaceMissing
			})
			defer func() { require.NoError(t, fx.handler.s.spaceCache.Close()) }()

			headUpdateErr := make(chan error, 1)
			go func() {
				_, err := fx.handler.s.GetSpace(context.Background(), testSpaceId)
				headUpdateErr <- err
			}()
			synctest.Wait()
			go func() {
				// the push waits for the load
				synctest.Wait()
				close(fail)
			}()
			_, err := fx.handler.SpacePush(fx.treePeerCtx(t), spacePushReq(testSpaceId, nil))
			require.NoError(t, err)
			require.ErrorIs(t, <-headUpdateErr, spacesyncproto.ErrSpaceMissing)
		})
	})
}

func TestRpcHandler_addSpace(t *testing.T) {
	for _, tc := range []struct {
		name  string
		load  func(cancel context.CancelFunc) error
		loads int
	}{
		{
			name:  "always joins a failing load",
			load:  func(context.CancelFunc) error { return spacesyncproto.ErrSpaceMissing },
			loads: addSpaceAttempts,
		},
		{
			name:  "own load fails",
			load:  func(context.CancelFunc) error { return fmt.Errorf("init settings: %w", spacesyncproto.ErrSpaceMissing) },
			loads: 1,
		},
		{
			name: "context ends",
			load: func(cancel context.CancelFunc) error {
				cancel()
				return spacesyncproto.ErrSpaceMissing
			},
			loads: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			loads := 0
			h := &rpcHandler{s: &service{spaceCache: ocache.New(func(context.Context, string) (ocache.Object, error) {
				loads++
				return nil, tc.load(cancel)
			})}}
			defer func() { require.NoError(t, h.s.spaceCache.Close()) }()

			require.ErrorIs(t, h.addSpace(ctx, testSpaceId), spacesyncproto.ErrSpaceMissing)
			require.Equal(t, tc.loads, loads)
		})
	}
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

func newTestKVService(t *testing.T, parent *app.App, keys *accountdata.AccountKeys, createPayload spacestorage.SpaceStorageCreatePayload) kvinterfaces.KeyValueService {
	t.Helper()
	ctx := context.Background()
	storePath := filepath.Join(t.TempDir(), "kv.db")
	anyStore, err := anystore.Open(ctx, storePath, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = anyStore.Close() })

	st, err := spacestorage.Create(ctx, anyStore, createPayload)
	require.NoError(t, err)

	var spaceApp *app.App
	if parent != nil {
		spaceApp = parent.ChildApp()
	} else {
		spaceApp = new(app.App)
	}
	kv := keyvalue.New()
	spaceApp.Register(&spacestate.SpaceState{
		SpaceId:       st.Id(),
		SpaceIsClosed: &atomic.Bool{},
		TreesUsed:     &atomic.Int32{},
	}).
		Register(accounttest.NewWithAcc(keys)).
		Register(st).
		Register(keyvaluestorage.NoOpIndexer{}).
		Register(noopSyncService{}).
		Register(syncacl.New(recordverifier.NewValidateFull())).
		Register(kv)

	require.NoError(t, spaceApp.Start(ctx))
	t.Cleanup(func() {
		require.NoError(t, spaceApp.Close(ctx))
	})
	return kv
}

func newStoreElementsFixture(t *testing.T) *storeElementsFixture {
	t.Helper()
	ctrl := gomock.NewController(t)

	clientKeys, err := accountdata.NewRandom()
	require.NoError(t, err)
	serverKeys, err := accountdata.NewRandom()
	require.NoError(t, err)
	serverKeys.SignKey = clientKeys.SignKey

	masterKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	metaKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	createPayload, err := spacepayloads.StoragePayloadForSpaceCreate(spacepayloads.SpaceCreatePayload{
		SigningKey:     clientKeys.SignKey,
		SpaceType:      "space",
		ReplicationKey: 10,
		MasterKey:      masterKey,
		ReadKey:        crypto.NewAES(),
		MetadataKey:    metaKey,
		Metadata:       []byte("account"),
	})
	require.NoError(t, err)

	mockAuth := mock_auth.NewMockAuthService(ctrl)
	mockAuth.EXPECT().Name().Return(auth.CName).AnyTimes()
	mockAuth.EXPECT().Init(gomock.Any()).Return(nil).AnyTimes()

	sp := &recordingStreamPool{}
	wg := NewWriteGate()
	rootApp := new(app.App)
	rootApp.Register(mockAuth).Register(sp).Register(wg)
	require.NoError(t, wg.Init(rootApp))

	serverKV := newTestKVService(t, rootApp, serverKeys, createPayload)
	clientKV := newTestKVService(t, nil, clientKeys, createPayload)
	spaceId := createPayload.SpaceHeaderWithId.Id

	mockSpace := mock_commonspace.NewMockSpace(ctrl)
	mockSpace.EXPECT().KeyValue().Return(serverKV).AnyTimes()
	mockSpace.EXPECT().Close().Return(nil).AnyTimes()
	mockSpace.EXPECT().TryClose(gomock.Any()).Return(false, nil).AnyTimes()

	indexStorage := mock_nodestorage.NewMockIndexStorage(ctrl)
	indexStorage.EXPECT().UpdateLastAccess(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	nodeStorage := mock_nodestorage.NewMockNodeStorage(ctrl)
	nodeStorage.EXPECT().IndexStorage().Return(indexStorage).AnyTimes()

	spaceCache := ocache.New(func(context.Context, string) (ocache.Object, error) {
		return mockSpace, nil
	})
	t.Cleanup(func() {
		require.NoError(t, spaceCache.Close())
	})

	ts := rpctest.NewTestServer()
	svc := &service{
		spaceCache:           spaceCache,
		spaceStorageProvider: nodeStorage,
		auth:                 mockAuth,
	}
	require.NoError(t, spacesyncproto.DRPCRegisterSpaceSync(ts, &rpcHandler{s: svc}))

	return &storeElementsFixture{
		serverKV:   serverKV,
		clientKV:   clientKV,
		mockAuth:   mockAuth,
		streamPool: sp,
		testServer: ts,
		clientKeys: clientKeys,
		serverKeys: serverKeys,
		spaceId:    spaceId,
	}
}

func recvStoreElementsAll(t *testing.T, stream spacesyncproto.DRPCSpaceSync_StoreElementsClient) []*spacesyncproto.StoreKeyValue {
	t.Helper()
	var received []*spacesyncproto.StoreKeyValue
	for {
		msg, err := stream.Recv()
		require.NoError(t, err)
		if msg.KeyPeerId == "" {
			return received
		}
		received = append(received, msg)
	}
}

func TestRpcHandler_StoreElements(t *testing.T) {
	t.Run("pure download makes zero IsAllow calls", func(t *testing.T) {
		fx := newStoreElementsFixture(t)
		serverKeyId := fx.putServer(t, "srv-k1", "srv-v1")

		stream := fx.openClientStream(t)
		require.NoError(t, stream.Send(&spacesyncproto.StoreKeyValue{SpaceId: fx.spaceId}))
		require.NoError(t, stream.Send(&spacesyncproto.StoreKeyValue{KeyPeerId: serverKeyId}))
		require.NoError(t, stream.Send(&spacesyncproto.StoreKeyValue{}))

		got := recvStoreElementsAll(t, stream)
		require.NoError(t, stream.CloseSend())
		require.Len(t, got, 1)
		assert.Equal(t, serverKeyId, got[0].KeyPeerId)
		assert.NotEmpty(t, got[0].Value)
		assert.Empty(t, fx.streamPool.notices())
	})

	t.Run("denied mixed upload and download drops uploaded values and streams requested values", func(t *testing.T) {
		fx := newStoreElementsFixture(t)
		serverKeyId := fx.putServer(t, "srv-k2", "srv-v2")
		uploadKV := fx.buildClientUpload(t, "cli-denied", "val-denied")

		fx.mockAuth.EXPECT().IsAllow(gomock.Any(), auth.Action{
			SpaceId: fx.spaceId,
			Op:      syncdeps.WriteStoreElements,
			Perm:    authproto.Permission_SyncWrite,
		}).Return(false).Times(1)

		stream := fx.openClientStream(t)
		require.NoError(t, stream.Send(&spacesyncproto.StoreKeyValue{SpaceId: fx.spaceId}))
		require.NoError(t, stream.Send(uploadKV))
		require.NoError(t, stream.Send(&spacesyncproto.StoreKeyValue{KeyPeerId: serverKeyId}))
		require.NoError(t, stream.Send(&spacesyncproto.StoreKeyValue{}))

		got := recvStoreElementsAll(t, stream)
		require.NoError(t, stream.CloseSend())
		require.Len(t, got, 1)
		assert.Equal(t, serverKeyId, got[0].KeyPeerId)
		assert.NotEmpty(t, got[0].Value)

		// Wait briefly for server handler post-terminator cleanup before checking server state & notices.
		require.Eventually(t, func() bool {
			return len(fx.streamPool.notices()) == 1
		}, time.Second, 5*time.Millisecond)

		assert.False(t, fx.serverHasValue(t, "cli-denied", "val-denied"))
		notices := fx.streamPool.notices()
		require.Len(t, notices, 1)
		assert.Equal(t, []string{fx.clientKeys.PeerId}, notices[0].peerIds)
		require.NotNil(t, notices[0].msg.GetWriteDenied())
		assert.Equal(t, fx.spaceId, notices[0].msg.GetWriteDenied().GetSpaceId())
		assert.Equal(t, authproto.Permission_SyncWrite, notices[0].msg.GetWriteDenied().GetPerm())
	})

	t.Run("allowed upload persists values without WriteDenied notice", func(t *testing.T) {
		fx := newStoreElementsFixture(t)
		uploadKV := fx.buildClientUpload(t, "cli-allowed", "val-allowed")

		fx.mockAuth.EXPECT().IsAllow(gomock.Any(), auth.Action{
			SpaceId: fx.spaceId,
			Op:      syncdeps.WriteStoreElements,
			Perm:    authproto.Permission_SyncWrite,
		}).Return(true).Times(1)

		stream := fx.openClientStream(t)
		require.NoError(t, stream.Send(&spacesyncproto.StoreKeyValue{SpaceId: fx.spaceId}))
		require.NoError(t, stream.Send(uploadKV))
		require.NoError(t, stream.Send(&spacesyncproto.StoreKeyValue{}))

		got := recvStoreElementsAll(t, stream)
		require.NoError(t, stream.CloseSend())
		assert.Empty(t, got)

		require.Eventually(t, func() bool {
			return fx.serverHasValue(t, "cli-allowed", "val-allowed")
		}, time.Second, 5*time.Millisecond)
		assert.Empty(t, fx.streamPool.notices())
	})
}
