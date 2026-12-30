package nodespace

import (
	"context"
	"math"
	"path/filepath"
	"testing"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/mock_auth"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/config"
	"github.com/anyproto/any-sync/commonspace/object/treemanager"
	"github.com/anyproto/any-sync/commonspace/object/treemanager/mock_treemanager"
	"github.com/anyproto/any-sync/commonspace/peermanager"
	"github.com/anyproto/any-sync/commonspace/peermanager/mock_peermanager"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/testutil/accounttest"
	"github.com/anyproto/any-sync/testutil/anymock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/anyproto/any-sync-node/archive/mock_archive"
	"github.com/anyproto/any-sync-node/nodehead"
	"github.com/anyproto/any-sync-node/nodestorage"
)

type emptyStoreConfig struct {
	rpcStubConfig
	dir string
}

func (c emptyStoreConfig) GetSpace() config.Config { return config.Config{} }
func (c emptyStoreConfig) GetStorage() nodestorage.Config {
	return nodestorage.Config{AnyStorePath: filepath.Join(c.dir, "spaces")}
}

// storedSpaces opens or creates the store of a space for real and returns a mock space for it
type storedSpaces struct {
	commonspace.SpaceService
	space commonspace.Space
}

func (s storedSpaces) NewSpace(ctx context.Context, id string, deps commonspace.Deps) (commonspace.Space, error) {
	sp, err := s.SpaceService.NewSpace(ctx, id, deps)
	if err != nil {
		return nil, err
	}
	return s.space, sp.Storage().Close(ctx)
}

// samePeerManager gives every space the same peer manager. The one of the node imports this package
type samePeerManager struct {
	peermanager.PeerManager
}

func (m samePeerManager) NewPeerManager(context.Context, string) (peermanager.PeerManager, error) {
	return m.PeerManager, nil
}

// A client gets a space back to a node whose store of it lost its data in a power loss.
func TestRpcHandler_emptyStore(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	mockAuth := mock_auth.NewMockAuthService(ctrl)
	mockAuth.EXPECT().IsAllow(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	fx := newRpcHandlerFixture(t, mockAuth, auth.Config{})
	fx.confService.EXPECT().Partition(gomock.Any()).Return(0).AnyTimes()
	archive := mock_archive.NewMockArchive(ctrl)
	archive.EXPECT().Name().Return(nodeArchiveCName).AnyTimes()
	treeManager := mock_treemanager.NewMockTreeManager(ctrl)
	anymock.ExpectComp(treeManager.EXPECT(), treemanager.CName)
	peerManager := mock_peermanager.NewMockPeerManager(ctrl)
	anymock.ExpectComp(peerManager.EXPECT(), peermanager.CName)

	storage, nodeHead := nodestorage.New(), nodehead.New()
	commonSpace, peerManagers := commonspace.New(), samePeerManager{peerManager}
	a := new(app.App)
	a.Register(emptyStoreConfig{dir: t.TempDir()}).
		Register(&accounttest.AccountTestService{}).
		Register(fx.confService).
		Register(archive).
		Register(treeManager).
		Register(rpctest.NewTestPool()).
		Register(storage).
		Register(nodeHead).
		Register(peerManagers).
		Register(commonSpace)
	for _, component := range []app.Component{storage, nodeHead, peerManagers, commonSpace} {
		require.NoError(t, component.Init(a))
	}
	require.NoError(t, storage.(app.ComponentRunnable).Run(ctx))
	t.Cleanup(func() { require.NoError(t, storage.(app.ComponentRunnable).Close(ctx)) })

	_, space, consClient := newTestSpace(t)
	space.EXPECT().Init(gomock.Any()).Return(nil)
	space.EXPECT().Close().Return(nil)
	consClient.EXPECT().AddLog(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)
	consClient.EXPECT().Watch(gomock.Any(), gomock.Any()).Return(nil)
	consClient.EXPECT().UnWatch(gomock.Any()).Return(nil)
	svc := fx.handler.s
	svc.nodeHead = nodeHead
	svc.spaceStorageProvider = storage
	svc.consClient = consClient
	svc.commonSpace = storedSpaces{SpaceService: commonSpace, space: space}
	svc.spaceCache = ocache.New(svc.loadSpace)
	t.Cleanup(func() { require.NoError(t, svc.spaceCache.Close()) })

	payload := nodestorage.NewStorageCreatePayload(t)
	spaceId := nodestorage.CreateIndexedStorage(t, storage, payload, "aabb")
	nodestorage.CutPower(t, storage, spaceId)
	headSync := func(to uint64) (*spacesyncproto.HeadSyncResponse, error) {
		return fx.handler.HeadSync(fx.clientCtx(t, nil), &spacesyncproto.HeadSyncRequest{
			SpaceId:  spaceId,
			DiffType: spacesyncproto.DiffType_V3,
			Ranges:   []*spacesyncproto.HeadSyncRange{{To: to}},
		})
	}
	resp, err := headSync(math.MaxUint64)
	require.NoError(t, err)
	require.Equal(t, []byte{0xaa, 0xbb}, resp.Results[0].Hash, "the node vouches for the lost store")

	// a client with another hash goes on with a part of the range, which opens the store
	_, err = headSync(math.MaxUint64 / 2)
	// this makes the client push the space
	require.ErrorIs(t, err, spacesyncproto.ErrSpaceMissing)
	_, err = headSync(math.MaxUint64)
	require.ErrorIs(t, err, spacesyncproto.ErrSpaceMissing, "the node doesn't vouch for it any more")
	req := &spacesyncproto.SpacePushRequest{
		Payload: &spacesyncproto.SpacePayload{
			SpaceHeader:            payload.SpaceHeaderWithId,
			AclPayloadId:           payload.AclWithId.Id,
			AclPayload:             payload.AclWithId.Payload,
			SpaceSettingsPayloadId: payload.SpaceSettingsWithId.Id,
			SpaceSettingsPayload:   payload.SpaceSettingsWithId.RawChange,
		},
		Credential: fx.spaceCredential(t, spaceId),
	}
	_, err = fx.handler.SpacePush(fx.clientCtx(t, nil), req)
	require.NoError(t, err)

	store, err := storage.WaitSpaceStorage(ctx, spaceId)
	require.NoError(t, err)
	state, err := store.StateStorage().GetState(ctx)
	require.NoError(t, err)
	assert.Equal(t, spaceId, state.SpaceId)
	require.NoError(t, store.Close(ctx))
}
