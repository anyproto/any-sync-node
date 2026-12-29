package nodesync

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/net/rpc/server"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/nodeconf/mock_nodeconf"
	"github.com/anyproto/any-sync/testutil/anymock"
	"github.com/anyproto/any-sync/testutil/testnodeconf"
	"github.com/anyproto/go-chash"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/anyproto/any-sync-node/archive/mock_archive"
	"github.com/anyproto/any-sync-node/nodehead"
	"github.com/anyproto/any-sync-node/nodespace"
	"github.com/anyproto/any-sync-node/nodespace/mock_nodespace"
	"github.com/anyproto/any-sync-node/nodestorage"
	"github.com/anyproto/any-sync-node/nodesync/coldsync"
	"github.com/anyproto/any-sync-node/nodesync/hotsync"
	"github.com/anyproto/any-sync-node/nodesync/hotsync/mock_hotsync"
)

func connect(t *testing.T, a, b *integrationNode) {
	t.Helper()
	mcB, mcA := rpctest.MultiConnPair(b.peerId, a.peerId)
	toB, err := peer.NewPeer(mcB, a.server)
	require.NoError(t, err)
	t.Cleanup(func() { toB.Close() })
	toA, err := peer.NewPeer(mcA, b.server)
	require.NoError(t, err)
	t.Cleanup(func() { toA.Close() })
	require.NoError(t, a.pool.AddPeer(ctx, toB))
}

// a damaged store goes to the quarantine when it is opened, and node sync
// brings the space back from the neighbour
func TestIntegration_DamagedStore(t *testing.T) {
	const hash = "aabb"
	for name, restart := range map[string]bool{"next node sync": false, "node sync after a restart": true} {
		t.Run(name, func(t *testing.T) {
			confServ := testnodeconf.GenNodeConfig(2)
			node, neighbour := newIntegrationNode(t, confServ, 0), newIntegrationNode(t, confServ, 1)
			connect(t, node, neighbour)
			var spaceId, src string
			neighbour.beforeStart(t, func(st nodestorage.NodeStorage) {
				spaceId = genSpace(t, st, hash)
				src = st.StoreDir(spaceId)
			})
			node.beforeStart(t, func(st nodestorage.NodeStorage) {
				require.NoError(t, os.CopyFS(st.StoreDir(spaceId), os.DirFS(src)))
				require.NoError(t, st.IndexSpace(ctx, spaceId, false))
				require.NoError(t, st.ForceRemove(spaceId))
			})
			neighbour.start(t)
			t.Cleanup(func() { require.NoError(t, neighbour.app.Close(ctx)) })
			node.start(t)

			dbPath := filepath.Join(node.storage.StoreDir(spaceId), "store.db")
			require.NoError(t, os.WriteFile(dbPath, []byte("this is not a sqlite database"), 0o644))
			_, err := node.storage.WaitSpaceStorage(ctx, spaceId)
			require.ErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
			_, err = node.head.GetHead(spaceId)
			require.Error(t, err)

			if restart {
				require.NoError(t, node.app.Close(ctx))
				dir := node.conf.dir
				node = newIntegrationNode(t, confServ, 0)
				node.conf.dir = dir
				connect(t, node, neighbour)
				node.start(t)
			} else {
				require.NoError(t, node.sync.Sync())
			}
			t.Cleanup(func() { require.NoError(t, node.app.Close(ctx)) })

			head, err := node.head.GetHead(spaceId)
			require.NoError(t, err)
			require.Equal(t, hash, head)
			store, err := node.storage.WaitSpaceStorage(ctx, spaceId)
			require.NoError(t, err)
			require.NoError(t, store.Close(ctx))
			quarantined, err := os.ReadDir(node.storage.StoreDir(".quarantine"))
			require.NoError(t, err)
			require.Len(t, quarantined, 1)
		})
	}
}

// The hash of a store that lost its data equals the neighbour's. The start drops
// both, so the first node sync gets the space again.
func TestIntegration_emptyStore(t *testing.T) {
	const hash = "aabb"
	confServ := testnodeconf.GenNodeConfig(2)
	lost, neighbour := newIntegrationNode(t, confServ, 0), newIntegrationNode(t, confServ, 1)
	connect(t, lost, neighbour)
	payload := nodestorage.NewStorageCreatePayload(t)
	spaceId := payload.SpaceHeaderWithId.Id
	neighbour.beforeStart(t, func(st nodestorage.NodeStorage) {
		nodestorage.CreateIndexedStorage(t, st, payload, hash)
	})
	lost.beforeStart(t, func(st nodestorage.NodeStorage) {
		nodestorage.CreateIndexedStorage(t, st, payload, hash)
		nodestorage.CutPower(t, st, spaceId)
	})
	neighbour.start(t)
	t.Cleanup(func() { require.NoError(t, neighbour.app.Close(ctx)) })
	lost.start(t)
	t.Cleanup(func() { require.NoError(t, lost.app.Close(ctx)) })

	store, err := lost.storage.WaitSpaceStorage(ctx, spaceId)
	require.NoError(t, err)
	state, err := store.StateStorage().GetState(ctx)
	require.NoError(t, err)
	require.Equal(t, hash, state.NewHash)
	require.NoError(t, store.Close(ctx))
	head, err := lost.head.GetHead(spaceId)
	require.NoError(t, err)
	require.Equal(t, hash, head)
}

// a store that is there but not indexed, e.g. because the first read after a cold
// sync failed, is indexed by the next node sync
func TestIntegration_NotIndexedStore(t *testing.T) {
	const hash = "aabb"
	confServ := testnodeconf.GenNodeConfig(2)
	node, neighbour := newIntegrationNode(t, confServ, 0), newIntegrationNode(t, confServ, 1)
	connect(t, node, neighbour)
	var spaceId string
	neighbour.beforeStart(t, func(st nodestorage.NodeStorage) {
		spaceId = genSpace(t, st, hash)
	})
	neighbour.start(t)
	t.Cleanup(func() { require.NoError(t, neighbour.app.Close(ctx)) })
	node.start(t)
	t.Cleanup(func() { require.NoError(t, node.app.Close(ctx)) })
	require.True(t, node.storage.SpaceExists(spaceId))
	require.NoError(t, node.storage.ForceRemove(spaceId))
	require.NoError(t, node.storage.IndexStorage().DeleteSpaceEntry(ctx, spaceId))
	require.NoError(t, node.head.DeleteHeads(spaceId))

	require.NoError(t, node.sync.Sync())

	head, err := node.head.GetHead(spaceId)
	require.NoError(t, err)
	require.Equal(t, hash, head)
}

// genSpace returns the id of a closed and indexed space
func genSpace(t *testing.T, st nodestorage.NodeStorage, hash string) (spaceId string) {
	t.Helper()
	store := nodestorage.GenStorage(t, st, 3, 64)
	spaceId = store.Id()
	// a background update of the index could come after the close
	store.StateStorage().SetObserver(nil)
	require.NoError(t, store.StateStorage().SetHash(ctx, hash))
	require.NoError(t, st.IndexSpace(ctx, spaceId, false))
	require.NoError(t, store.Close(ctx))
	require.NoError(t, st.ForceRemove(spaceId))
	return spaceId
}

type integrationNode struct {
	app     *app.App
	conf    *integrationConfig
	sync    NodeSync
	storage nodestorage.NodeStorage
	head    nodehead.NodeHead
	pool    *rpctest.TestPool
	server  server.DRPCServer
	peerId  string
}

type integrationConfig struct {
	config
	dir string
}

func (c integrationConfig) GetNodeSync() Config { return Config{SyncOnStart: true} }
func (c integrationConfig) GetStorage() nodestorage.Config {
	return nodestorage.Config{AnyStorePath: filepath.Join(c.dir, "spaces")}
}

// beforeStart gives do the storage that the node will start with
func (n *integrationNode) beforeStart(t *testing.T, do func(storage nodestorage.NodeStorage)) {
	t.Helper()
	storage, a := nodestorage.New(), new(app.App)
	a.Register(n.conf).Register(newMockArchive(t)).Register(storage)
	require.NoError(t, a.Start(ctx))
	do(storage)
	require.NoError(t, a.Close(ctx))
}

// start returns after the first node sync
func (n *integrationNode) start(t *testing.T) {
	t.Helper()
	require.NoError(t, n.app.Start(ctx))
	<-n.sync.WaitSyncOnStart()
}

func newMockArchive(t *testing.T) *mock_archive.MockArchive {
	archive := mock_archive.NewMockArchive(gomock.NewController(t))
	anymock.ExpectComp(archive.EXPECT(), "node.archive")
	return archive
}

func newIntegrationNode(t *testing.T, confServ *testnodeconf.Config, idx int) *integrationNode {
	t.Helper()
	ctrl := gomock.NewController(t)
	account := confServ.GetAccountService(idx)
	node := &integrationNode{
		app:     new(app.App),
		conf:    &integrationConfig{config: config{Config: confServ}, dir: t.TempDir()},
		sync:    New(),
		storage: nodestorage.New(),
		head:    nodehead.New(),
		pool:    rpctest.NewTestPool(),
		server:  server.New(),
		peerId:  account.Account().PeerId,
	}
	ring, err := chash.New(chash.Config{PartitionCount: nodeconf.PartitionCount, ReplicationFactor: 3})
	require.NoError(t, err)
	for _, n := range confServ.GetNodeConf().Nodes {
		require.NoError(t, ring.AddMembers(member{n.PeerId}))
	}
	nodeConf := mock_nodeconf.NewMockService(ctrl)
	anymock.ExpectComp(nodeConf.EXPECT(), nodeconf.CName)
	nodeConf.EXPECT().CHash().Return(ring).AnyTimes()
	nodeConf.EXPECT().Partition(gomock.Any()).DoAndReturn(func(spaceId string) int {
		return ring.GetPartition(nodeconf.ReplKey(spaceId))
	}).AnyTimes()
	nodeSpace := mock_nodespace.NewMockService(ctrl)
	anymock.ExpectComp(nodeSpace.EXPECT(), nodespace.CName)
	hotSync := mock_hotsync.NewMockHotSync(ctrl)
	anymock.ExpectComp(hotSync.EXPECT(), hotsync.CName)
	hotSync.EXPECT().SetMetric(gomock.Any(), gomock.Any())

	node.app.Register(node.conf).
		Register(account).
		Register(nodeConf).
		Register(newMockArchive(t)).
		Register(node.storage).
		Register(node.head).
		Register(node.pool).
		Register(node.server).
		Register(nodeSpace).
		Register(coldsync.New()).
		Register(hotSync).
		Register(node.sync)
	return node
}
