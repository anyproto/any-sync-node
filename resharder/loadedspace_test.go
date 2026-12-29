package resharder

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/debugstat"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/config"
	"github.com/anyproto/any-sync/commonspace/credentialprovider"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/treemanager"
	commonpeermanager "github.com/anyproto/any-sync/commonspace/peermanager"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/consensus/consensusclient"
	"github.com/anyproto/any-sync/consensus/consensusclient/mock_consensusclient"
	"github.com/anyproto/any-sync/coordinator/coordinatorclient"
	"github.com/anyproto/any-sync/coordinator/coordinatorclient/mock_coordinatorclient"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/net/rpc/server"
	"github.com/anyproto/any-sync/net/streampool"
	"github.com/anyproto/any-sync/node/nodeclient"
	"github.com/anyproto/any-sync/testutil/accounttest"
	"github.com/anyproto/any-sync/testutil/anymock"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/anyproto/any-sync/util/syncqueues"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/anyproto/any-sync-node/archive"
	"github.com/anyproto/any-sync-node/archive/adopter"
	"github.com/anyproto/any-sync-node/nodehead"
	"github.com/anyproto/any-sync-node/nodespace"
	"github.com/anyproto/any-sync-node/nodespace/nodecache"
	"github.com/anyproto/any-sync-node/nodespace/peermanager"
	"github.com/anyproto/any-sync-node/nodespace/spacedeleter"
	"github.com/anyproto/any-sync-node/nodestorage"
	"github.com/anyproto/any-sync-node/nodesync"
	"github.com/anyproto/any-sync-node/nodesync/hotsync"
	"github.com/anyproto/any-sync-node/nodesync/mock_nodesync"
)

// TestScenario_LoadedSpace covers a space that is in use when its local copy
// goes away: the node runs the real space service, tree cache and deleter.
func TestScenario_LoadedSpace(t *testing.T) {
	t.Run("handed off, adopted back and handed off again", func(t *testing.T) {
		net := newScenarioNet(t, "B", "C", "D", "E", "F", "G")
		node := net.addLoadedNode(t, "A")
		net.setTreeNodes(1, "A", "B", "C")
		space := node.createSpace(t)
		hash := node.writeSpace(t, space)
		stream := node.openPeerStream(t)
		stream.requireOpenAfterUpdate(t, space)

		// A leaves: the space is handed off while it is loaded
		net.setTreeNodes(2, "B", "C", "D")
		node.resharder.drainCycle()
		node.requireStatus(t, space.id, nodestorage.SpaceStatusMoved)
		assert.False(t, node.storage.SpaceExists(space.id))
		node.requireEvicted(t)
		// peers send to a former owner until they have the new configuration
		stream.requireOpenAfterUpdate(t, space)

		// the owners restore the space, so D hands back a live one
		net.requireRestored(t, space.id, hash, "B", "C", "D")

		// A returns: D hands the space back
		net.setTreeNodes(3, "A", "B", "C")
		net.nodes["D"].resharder.drainCycle()
		net.nodes["D"].requireStatus(t, space.id, nodestorage.SpaceStatusMoved)
		node.requireStatus(t, space.id, nodestorage.SpaceStatusOk)
		hash = node.writeSpace(t, space)

		// A leaves again, for nodes that have no copy: the second drain finishes too
		net.setTreeNodes(4, "E", "F", "G")
		node.resharder.drainCycle()
		node.requireStatus(t, space.id, nodestorage.SpaceStatusMoved)
		node.requireEvicted(t)
		// the new owners have the new change
		net.requireRestored(t, space.id, hash, "E", "F", "G")

		// the network deletes the space that A gave up
		node.deleteSpace(t, space)
		stream.requireOpenAfterUpdate(t, space)
	})
	t.Run("deleted through the deletion log", func(t *testing.T) {
		net := newScenarioNet(t, "B", "C")
		node := net.addLoadedNode(t, "A")
		net.setTreeNodes(1, "A", "B", "C")
		space := node.createSpace(t)
		node.writeSpace(t, space)
		stream := node.openPeerStream(t)
		rounds := node.peers.rounds.Load()
		require.Eventually(t, func() bool {
			return node.peers.rounds.Load() >= rounds+2
		}, time.Second*10, time.Millisecond*10, "a loaded space syncs with the other owners")

		node.deleteSpace(t, space)
		assert.False(t, node.storage.SpaceExists(space.id))
		node.requireEvicted(t)
		rounds = node.peers.rounds.Load()
		assert.Never(t, func() bool { return node.peers.rounds.Load() != rounds }, time.Millisecond*2500, time.Millisecond*100,
			"a deleted space must not be synced")
		_, err := node.spaces.GetSpace(ctx, space.id)
		require.Error(t, err)
		stream.requireOpenAfterUpdate(t, space)
	})
}

type loadedSpace struct {
	id     string
	treeId string
	owner  *accountdata.AccountKeys
}

// loadedNode is a scenario node that loads real spaces.
type loadedNode struct {
	*testNode
	spaces      nodespace.Service
	trees       treemanager.TreeManager
	peers       *countedPeers
	deletionLog chan []*coordinatorproto.DeletionLogRecord
	// syncDone lets the deleter start
	syncDone chan struct{}
}

func (net *scenarioNet) addLoadedNode(t *testing.T, name string) *loadedNode {
	ctrl := gomock.NewController(t)
	conf := newRingConf(name)
	conf.set(net.historyRef.last, newTreeRing(t, net.order))
	net.confs[name] = conf
	n := &loadedNode{
		testNode: &testNode{
			name:         name,
			a:            new(app.App),
			storage:      nodestorage.New(),
			archive:      archive.New(),
			archiveStore: newMemStore(net.bucket, name),
			adopter:      adopter.New(),
			resharder:    New().(*resharder),
		},
		spaces:      nodespace.New(),
		trees:       nodecache.New(200),
		peers:       &countedPeers{PeerManagerProvider: peermanager.New()},
		deletionLog: make(chan []*coordinatorproto.DeletionLogRecord, 1),
		syncDone:    make(chan struct{}),
	}
	consClient := mock_consensusclient.NewMockService(ctrl)
	anymock.ExpectComp(consClient.EXPECT(), consensusclient.CName)
	consClient.EXPECT().AddLog(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	consClient.EXPECT().Watch(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	consClient.EXPECT().UnWatch(gomock.Any()).Return(nil).AnyTimes()
	coordClient := mock_coordinatorclient.NewMockCoordinatorClient(ctrl)
	anymock.ExpectComp(coordClient.EXPECT(), coordinatorclient.CName)
	coordClient.EXPECT().DeletionLog(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, string, int) ([]*coordinatorproto.DeletionLogRecord, error) {
			return <-n.deletionLog, nil
		}).AnyTimes()
	nodeSync := mock_nodesync.NewMockNodeSync(ctrl)
	anymock.ExpectComp(nodeSync.EXPECT(), nodesync.CName)
	nodeSync.EXPECT().WaitSyncOnStart().Return(n.syncDone).AnyTimes()

	n.a.Register(loadedNodeConfig{testNodeConfig{dir: t.TempDir()}}).
		Register(accounttest.NewWithAcc(newAccount(t))).
		Register(metric.New()).
		Register(debugstat.New()).
		Register(credentialprovider.NewNoOp()).
		Register(coordClient).
		Register(consClient).
		Register(net.historyRef).
		Register(conf).
		Register(nodeSync).
		Register(n.archiveStore).
		Register(n.archive).
		Register(n.storage).
		Register(syncqueues.New()).
		Register(rpctest.NewTestServer()).
		Register(auth.New()).
		Register(rpctest.NewTestPool()).
		Register(nodeclient.New()).
		Register(nodespace.NewStreamOpener()).
		Register(streampool.New()).
		Register(nodehead.New()).
		Register(n.trees).
		Register(hotsync.New()).
		Register(commonspace.New()).
		Register(n.spaces).
		Register(spacedeleter.New()).
		Register(n.peers).
		Register(n.adopter).
		Register(n.resharder)
	require.NoError(t, n.a.Start(ctx))
	t.Cleanup(func() {
		close(n.deletionLog)
		require.NoError(t, n.a.Close(ctx))
	})
	net.addNode(n.testNode)
	return n
}

// createSpace stores a new space and loads it with one tree in the tree cache.
func (n *loadedNode) createSpace(t *testing.T) (res loadedSpace) {
	res.owner = newAccount(t)
	payload, err := spacepayloads.StoragePayloadForSpaceCreate(spacepayloads.SpaceCreatePayload{
		SigningKey:     res.owner.SignKey,
		SpaceType:      "space",
		ReplicationKey: 10,
		MasterKey:      newAccount(t).SignKey,
		ReadKey:        crypto.NewAES(),
		MetadataKey:    newAccount(t).SignKey,
		Metadata:       []byte("account"),
	})
	require.NoError(t, err)
	res.id = payload.SpaceHeaderWithId.Id
	st, err := n.storage.CreateSpaceStorage(ctx, payload)
	require.NoError(t, err)
	require.NoError(t, st.Close(ctx))
	sp, err := n.spaces.GetSpace(ctx, res.id)
	require.NoError(t, err)
	tree, err := sp.TreeBuilder().CreateTree(ctx, objecttree.ObjectTreeCreatePayload{
		PrivKey:    res.owner.SignKey,
		ChangeType: "test",
		SpaceId:    res.id,
		Seed:       []byte("seed"),
	})
	require.NoError(t, err)
	res.treeId = tree.RootRawChange.Id
	require.NoError(t, n.trees.ValidateAndPutTree(ctx, res.id, tree))
	return
}

// writeSpace adds a change to the space's tree through the caches and returns
// the new hash of the space once the index has it.
func (n *loadedNode) writeSpace(t *testing.T, space loadedSpace) (hash string) {
	sp, err := n.spaces.GetSpace(ctx, space.id)
	require.NoError(t, err)
	before, err := sp.Storage().StateStorage().GetState(ctx)
	require.NoError(t, err)
	tree, err := n.trees.GetTree(ctx, space.id, space.treeId)
	require.NoError(t, err)
	tree.Lock()
	_, err = tree.AddContent(ctx, objecttree.SignableChangeContent{
		Data:     []byte("change"),
		Key:      space.owner.SignKey,
		DataType: "test",
	})
	tree.Unlock()
	require.NoError(t, err)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		entry, err := n.storage.IndexStorage().SpaceStatusEntry(ctx, space.id)
		require.NoError(c, err)
		state, err := sp.Storage().StateStorage().GetState(ctx)
		require.NoError(c, err)
		require.NotEqual(c, before.NewHash, state.NewHash)
		require.Equal(c, state.NewHash, entry.NewHash)
		hash = state.NewHash
	}, time.Second*10, time.Millisecond*10)
	return
}

// deleteSpace deletes the space through the deletion log. It works once per node.
func (n *loadedNode) deleteSpace(t *testing.T, space loadedSpace) {
	n.deletionLog <- []*coordinatorproto.DeletionLogRecord{
		{Id: "1", SpaceId: space.id, Status: coordinatorproto.DeletionLogRecordStatus_RemovePrepare},
		{Id: "2", SpaceId: space.id, Status: coordinatorproto.DeletionLogRecordStatus_Remove},
	}
	close(n.syncDone)
	n.requireStatus(t, space.id, nodestorage.SpaceStatusRemove)
}

// openPeerStream opens the stream that a peer uses for all its spaces.
func (n *loadedNode) openPeerStream(t *testing.T) (res *peerStream) {
	p, err := n.a.MustComponent(server.CName).(*rpctest.TestServer).Dial("client")
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })
	conn, err := p.AcquireDrpcConn(ctx)
	require.NoError(t, err)
	stream, err := spacesyncproto.NewDRPCSpaceSyncClient(conn).ObjectSyncStream(ctx)
	require.NoError(t, err)
	go func() {
		for {
			if _, err := stream.Recv(); err != nil {
				return
			}
		}
	}()
	return &peerStream{DRPCSpaceSync_ObjectSyncStreamClient: stream, pool: n.a.MustComponent(streampool.CName).(streampool.StreamPool)}
}

func (n *loadedNode) requireEvicted(t *testing.T) {
	require.Eventually(t, func() bool {
		return n.spaces.Cache().Len() == 0
	}, time.Second*5, time.Millisecond*10, "a space without its store must not stay loaded")
}

// requireRestored waits until the nodes restored the space eagerly and checks
// the hash in their dbs. A restore in flight would outlive the test.
func (net *scenarioNet) requireRestored(t *testing.T, spaceId, hash string, names ...string) {
	for _, name := range names {
		storage := net.nodes[name].storage
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			// a missing entry is an error here, but Ok in SpaceStatus
			entry, err := storage.IndexStorage().SpaceStatusEntry(ctx, spaceId)
			require.NoError(c, err)
			require.Equal(c, nodestorage.SpaceStatusOk, entry.Status)
		}, time.Second*5, time.Millisecond*10, name)
		st, err := storage.WaitSpaceStorage(ctx, spaceId)
		require.NoError(t, err)
		state, err := st.StateStorage().GetState(ctx)
		require.NoError(t, err)
		assert.Equal(t, hash, state.NewHash, name)
		require.NoError(t, st.Close(ctx))
	}
}

func (n *testNode) requireStatus(t *testing.T, spaceId string, want nodestorage.SpaceStatus) {
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got, err := n.storage.IndexStorage().SpaceStatus(ctx, spaceId)
		assert.NoError(c, err)
		assert.Equal(c, want, got, "index status")
	}, time.Second*5, time.Millisecond*10)
}

type peerStream struct {
	spacesyncproto.DRPCSpaceSync_ObjectSyncStreamClient
	pool    streampool.StreamPool
	updates int
}

// requireOpenAfterUpdate sends an update for the space, and then a subscription
// that the node only sees if it still reads the stream.
func (s *peerStream) requireOpenAfterUpdate(t *testing.T, space loadedSpace) {
	s.updates++
	other := fmt.Sprintf("other.space%d", s.updates)
	subscription, err := (&spacesyncproto.SpaceSubscription{SpaceIds: []string{other}}).MarshalVT()
	require.NoError(t, err)
	require.NoError(t, s.Send(&spacesyncproto.ObjectSyncMessage{SpaceId: space.id, ObjectId: space.treeId}))
	require.NoError(t, s.Send(&spacesyncproto.ObjectSyncMessage{Payload: subscription}))
	require.Eventually(t, func() bool { return len(s.pool.Streams(other)) == 1 }, time.Second*10, time.Millisecond*10,
		"an update of one space closed the stream for all")
}

// countedPeers counts the requests for the peers of a space: a head sync round
// makes one.
type countedPeers struct {
	commonpeermanager.PeerManagerProvider
	rounds atomic.Int32
}

func (p *countedPeers) NewPeerManager(ctx context.Context, spaceId string) (commonpeermanager.PeerManager, error) {
	m, err := p.PeerManagerProvider.NewPeerManager(ctx, spaceId)
	return &countedPeerManager{PeerManager: m, rounds: &p.rounds}, err
}

type countedPeerManager struct {
	commonpeermanager.PeerManager
	rounds *atomic.Int32
}

func (m *countedPeerManager) GetResponsiblePeers(ctx context.Context) ([]peer.Peer, error) {
	m.rounds.Add(1)
	return m.PeerManager.GetResponsiblePeers(ctx)
}

type loadedNodeConfig struct {
	testNodeConfig
}

func (c loadedNodeConfig) GetSpace() config.Config {
	return config.Config{GCTTL: 600, SyncPeriod: 1, KeepTreeDataInMemory: true}
}
func (c loadedNodeConfig) GetMetric() metric.Config   { return metric.Config{} }
func (c loadedNodeConfig) GetAuth() auth.Config       { return auth.Config{} }
func (c loadedNodeConfig) GetHotSync() hotsync.Config { return hotsync.Config{} }
func (c loadedNodeConfig) GetStreamConfig() streampool.StreamConfig {
	return streampool.StreamConfig{SendQueueSize: 100, DialQueueWorkers: 1, DialQueueSize: 100}
}

func newAccount(t *testing.T) *accountdata.AccountKeys {
	acc, err := accountdata.NewRandom()
	require.NoError(t, err)
	return acc
}
