package peermanager

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/mock_auth"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/config"
	"github.com/anyproto/any-sync/commonspace/credentialprovider"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/treemanager"
	"github.com/anyproto/any-sync/commonspace/peermanager"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/consensus/consensusclient"
	"github.com/anyproto/any-sync/consensus/consensusclient/mock_consensusclient"
	"github.com/anyproto/any-sync/consensus/consensusproto"
	"github.com/anyproto/any-sync/coordinator/coordinatorclient"
	"github.com/anyproto/any-sync/coordinator/coordinatorclient/mock_coordinatorclient"
	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/net"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/net/streampool"
	"github.com/anyproto/any-sync/node/nodeclient"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/nodeconf/testconf"
	"github.com/anyproto/any-sync/testutil/accounttest"
	"github.com/anyproto/any-sync/testutil/anymock"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/anyproto/any-sync/util/syncqueues"
	"github.com/cheggaaa/mb/v3"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/anyproto/any-sync-node/nodehead"
	"github.com/anyproto/any-sync-node/nodespace"
	"github.com/anyproto/any-sync-node/nodespace/nodecache"
	"github.com/anyproto/any-sync-node/nodestorage"
)

const (
	waitTimeout = 30 * time.Second
	waitTick    = 50 * time.Millisecond
)

var ctx = context.Background()

// Broadcasts that were dropped by a full queue. The stream pool tells only the log about those of a stream.
var dialQueueDrops, streamQueueDrops atomic.Int32

// dropCounter counts the log entries about full queues
type dropCounter struct {
	zapcore.Core
}

func (c dropCounter) With(fields []zapcore.Field) zapcore.Core {
	return dropCounter{Core: c.Core.With(fields)}
}

func (c dropCounter) Check(e zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	return ce.AddCore(e, c)
}

func (c dropCounter) Write(e zapcore.Entry, fields []zapcore.Field) error {
	isOverflow := slices.ContainsFunc(fields, func(f zapcore.Field) bool {
		err, ok := f.Interface.(error)
		return ok && errors.Is(err, mb.ErrOverflowed)
	})
	switch {
	case isOverflow && e.Message == "broadcast sendResponsible error":
		dialQueueDrops.Add(1)
	case isOverflow && e.Message == "send peer error":
		streamQueueDrops.Add(1)
	}
	if !c.Enabled(e.Level) {
		return nil
	}
	return c.Core.Write(e, fields)
}

func TestMain(m *testing.M) {
	countDrops := zap.WrapCore(func(core zapcore.Core) zapcore.Core { return dropCounter{Core: core} })
	logger.SetDefault(logger.Default().WithOptions(countDrops))
	// this makes the existing loggers use the new default
	logger.SetNamedLevels(nil)
	os.Exit(m.Run())
}

// cluster is a set of tree nodes that own every space, connected with each other
type cluster struct {
	nodes []*clusterNode
}

type clusterNode struct {
	a      *app.App
	keys   *accountdata.AccountKeys
	server *rpctest.TestServer
	pool   *clusterPool
	// loads holds back the loading of spaces
	loads  gate
	spaces nodespace.Service
	trees  treemanager.TreeManager
	heads  nodehead.NodeHead
	peers  *clusterPeers
	store  nodestorage.NodeStorage
	// written holds the heads of the trees that this node has changed, by space and tree id
	written map[string]map[string][]string
}

func newCluster(t *testing.T, size int, streamConf streampool.StreamConfig) *cluster {
	c := &cluster{}
	var peerIds []string
	for range size {
		keys, err := accountdata.NewRandom()
		require.NoError(t, err)
		peerIds = append(peerIds, keys.PeerId)
		c.nodes = append(c.nodes, &clusterNode{keys: keys, server: rpctest.NewTestServer(), pool: newClusterPool(), loads: newGate()})
	}
	for _, n := range c.nodes {
		n.start(t, peerIds, streamConf)
	}
	for i, n := range c.nodes {
		for _, remote := range c.nodes[i+1:] {
			n.connect(t, remote)
		}
	}
	return c
}

func (n *clusterNode) start(t *testing.T, peerIds []string, streamConf streampool.StreamConfig) {
	ctrl := gomock.NewController(t)
	coord := mock_coordinatorclient.NewMockCoordinatorClient(ctrl)
	anymock.ExpectComp(coord.EXPECT(), coordinatorclient.CName)
	cons := mock_consensusclient.NewMockService(ctrl)
	anymock.ExpectComp(cons.EXPECT(), consensusclient.CName)
	cons.EXPECT().AddLog(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ string, _ *consensusproto.RawRecordWithId) error {
		return n.loads.pass(ctx)
	}).AnyTimes()
	cons.EXPECT().Watch(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	cons.EXPECT().UnWatch(gomock.Any()).Return(nil).AnyTimes()
	allowAll := mock_auth.NewMockAuthService(ctrl)
	anymock.ExpectComp(allowAll.EXPECT(), auth.CName)
	allowAll.EXPECT().IsAllow(gomock.Any(), gomock.Any()).Return(true).AnyTimes()

	n.spaces = nodespace.New()
	n.trees = nodecache.New(200)
	n.heads = nodehead.New()
	n.peers = &clusterPeers{provider: New().(*provider)}
	n.store = nodestorage.New()
	n.written = make(map[string]map[string][]string)
	n.a = new(app.App)
	n.a.Register(clusterConfig{dir: t.TempDir(), stream: streamConf}).
		Register(accounttest.NewWithAcc(n.keys)).
		Register(metric.New()).
		Register(credentialprovider.NewNoOp()).
		Register(coord).
		Register(&clusterConf{StubConf: &testconf.StubConf{}, self: n.keys.PeerId, peerIds: peerIds}).
		Register(noArchive{}).
		Register(n.store).
		Register(syncqueues.New()).
		Register(n.server).
		Register(allowAll).
		Register(n.pool).
		Register(nodeclient.New()).
		Register(cons).
		Register(nodespace.NewStreamOpener()).
		Register(streampool.New()).
		Register(nodespace.NewWriteGate()).
		Register(n.heads).
		Register(n.trees).
		Register(commonspace.New()).
		Register(n.spaces).
		Register(n.peers)
	require.NoError(t, n.a.Start(ctx))
	t.Cleanup(func() {
		close(n.pool.closed)
		n.pool.lookups.open()
		n.loads.open()
		require.NoError(t, n.a.Close(ctx))
	})
}

func (n *clusterNode) connect(t *testing.T, remote *clusterNode) {
	identity, err := n.keys.SignKey.GetPublic().Marshall()
	require.NoError(t, err)
	remoteIdentity, err := remote.keys.SignKey.GetPublic().Marshall()
	require.NoError(t, err)
	atRemote, conn := rpctest.MultiConnPairWithClientServerIdentity(n.keys.PeerId, remote.keys.PeerId, identity, remoteIdentity)
	peerAtRemote, err := peer.NewPeer(atRemote, remote.server)
	require.NoError(t, err)
	require.NoError(t, remote.pool.AddPeer(ctx, peerAtRemote))
	p, err := peer.NewPeer(conn, n.server)
	require.NoError(t, err)
	require.NoError(t, n.pool.AddPeer(ctx, p))
	t.Cleanup(func() {
		_ = peerAtRemote.Close()
		_ = p.Close()
	})
}

func (n *clusterNode) streams() streampool.StreamPool {
	return n.a.MustComponent(streampool.CName).(streampool.StreamPool)
}

// waitBroadcasts returns when the dial queue has handled everything that is in it now, if it has one worker
func (n *clusterNode) waitBroadcasts(t *testing.T) {
	done := make(chan struct{})
	// the queue may be full
	require.Eventually(t, func() bool {
		return n.streams().Send(ctx, nil, func(context.Context) ([]peer.Peer, error) {
			close(done)
			return nil, nil
		}) == nil
	}, waitTimeout, waitTick, "no room in the dial queue")
	select {
	case <-done:
	case <-time.After(waitTimeout):
		require.Fail(t, "the dial queue is stuck")
	}
}

// stopLoops leaves it to the test when changed spaces are compared, however long its other steps take
func (c *cluster) stopLoops() {
	for _, n := range c.nodes {
		n.peers.reconciler.loop.Close()
	}
}

// closeSpace unloads the space and returns when it's closed. EvictSpace would leave
// it: its db is open.
func (n *clusterNode) closeSpace(t *testing.T, spaceId string) {
	closed, err := n.spaces.Cache().Remove(ctx, spaceId)
	require.NoError(t, err)
	require.True(t, closed)
}

// setDown makes the given nodes, and only them, unreachable for this node
func (n *clusterNode) setDown(remotes ...*clusterNode) {
	n.pool.down.Clear()
	for _, remote := range remotes {
		n.pool.down.Store(remote.keys.PeerId, false)
	}
}

// createSharedSpace returns when all nodes have the new space, and have made their first head sync of it.
// That runs in the background and could do the work of the reconciler later.
func (c *cluster) createSharedSpace(t *testing.T) (id string, owner crypto.PrivKey) {
	t.Helper()
	id, owner = c.createSpace(t)
	for _, n := range c.nodes {
		n.requireFirstSync(t, id)
	}
	c.requireReconciled(t, id, c.nodes...)
	return id, owner
}

// requireFirstSync returns when the head sync that starts with the space has ended
func (n *clusterNode) requireFirstSync(t *testing.T, spaceId string) {
	t.Helper()
	require.Eventually(t, func() bool {
		_, ok := n.peers.synced.Load(spaceId)
		return ok
	}, waitTimeout, waitTick, "no first head sync")
}

// createSpace pushes a new space to the first node
func (c *cluster) createSpace(t *testing.T) (id string, owner crypto.PrivKey) {
	owner, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	masterKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	metaKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	payload, err := spacepayloads.StoragePayloadForSpaceCreate(spacepayloads.SpaceCreatePayload{
		SigningKey:     owner,
		SpaceType:      "space",
		ReplicationKey: 10,
		MasterKey:      masterKey,
		ReadKey:        crypto.NewAES(),
		MetadataKey:    metaKey,
		Metadata:       []byte("account"),
	})
	require.NoError(t, err)
	id = payload.SpaceHeaderWithId.Id
	_, err = c.nodes[0].spaces.GetSpace(context.WithValue(ctx, commonspace.AddSpaceCtxKey, commonspace.SpaceDescription{
		SpaceHeader:          payload.SpaceHeaderWithId,
		AclId:                payload.AclWithId.Id,
		AclPayload:           payload.AclWithId.Payload,
		SpaceSettingsId:      payload.SpaceSettingsWithId.Id,
		SpaceSettingsPayload: payload.SpaceSettingsWithId.RawChange,
	}), id)
	require.NoError(t, err)
	return id, owner
}

// addTree puts a tree with one change to the node and closes it, so that the space can be closed too
func (n *clusterNode) addTree(t *testing.T, spaceId string, owner crypto.PrivKey, seed int) (id string) {
	sp, err := n.spaces.GetSpace(ctx, spaceId)
	require.NoError(t, err)
	payload, err := sp.TreeBuilder().CreateTree(ctx, objecttree.ObjectTreeCreatePayload{
		PrivKey:    owner,
		ChangeType: "test",
		SpaceId:    spaceId,
		Seed:       fmt.Append(nil, seed),
		Timestamp:  time.Now().Unix(),
	})
	require.NoError(t, err)
	tree, err := sp.TreeBuilder().PutTree(ctx, payload, nil)
	require.NoError(t, err)
	tree.Lock()
	res, err := tree.AddContent(ctx, objecttree.SignableChangeContent{Data: []byte("change"), Key: owner})
	tree.Unlock()
	require.NoError(t, err)
	require.NoError(t, tree.Close())
	if n.written[spaceId] == nil {
		n.written[spaceId] = make(map[string][]string)
	}
	n.written[spaceId][tree.Id()] = res.Heads
	return tree.Id()
}

// changeTree adds a change to a tree that the node has
func (n *clusterNode) changeTree(t *testing.T, spaceId, treeId string, owner crypto.PrivKey) {
	tree, err := n.trees.GetTree(ctx, spaceId, treeId)
	require.NoError(t, err)
	tree.Lock()
	defer tree.Unlock()
	res, err := tree.AddContent(ctx, objecttree.SignableChangeContent{Data: []byte("another change"), Key: owner})
	require.NoError(t, err)
	n.written[spaceId][treeId] = res.Heads
}

// sameCopies tells if the nodes have the same heads, and these are the ones of all that the first node has written.
// The heads of a space are updated in the background, so the same ones alone can be old.
func sameCopies(spaceId string, nodes ...*clusterNode) bool {
	return sameHeads(spaceId, nodes...) && !slices.ContainsFunc(nodes[1:], func(n *clusterNode) bool {
		return !n.hasTrees(spaceId, nodes[0].written[spaceId])
	})
}

// hasTrees looks into the store, because the space may be closed
func (n *clusterNode) hasTrees(spaceId string, heads map[string][]string) bool {
	store, err := n.store.SpaceStorage(ctx, spaceId)
	if err != nil {
		return false
	}
	defer func() { _ = store.Close(ctx) }()
	for treeId, want := range heads {
		entry, err := store.HeadStorage().GetEntry(ctx, treeId)
		if err != nil || !slices.Equal(entry.Heads, want) {
			return false
		}
	}
	return true
}

func sameHeads(spaceId string, nodes ...*clusterNode) bool {
	want, err := nodes[0].heads.GetHead(spaceId)
	return err == nil && !slices.ContainsFunc(nodes[1:], func(n *clusterNode) bool {
		got, err := n.heads.GetHead(spaceId)
		return err != nil || got != want
	})
}

// makeDue lets the node compare all changed spaces now
func (n *clusterNode) makeDue(t *testing.T) {
	n.expireMarks()
	_ = n.peers.reconciler.check(t.Context())
}

// expireMarks makes all marks due for the next check
func (n *clusterNode) expireMarks() {
	r := n.peers.reconciler
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range r.peers {
		p.dialAfter = time.Time{}
		for spaceId, m := range p.marks {
			m.due = time.Time{}
			p.marks[spaceId] = m
		}
	}
}

// requireCantReach returns when a worker has failed to reach the peer for its marks
func (n *clusterNode) requireCantReach(t *testing.T, remote *clusterNode) {
	t.Helper()
	n.makeDue(t)
	r := n.peers.reconciler
	require.Eventually(t, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		p, ok := r.peers[remote.keys.PeerId]
		return ok && p.workers == 0 && p.dialAfter.After(time.Now()) && len(p.marks) > 0
	}, waitTimeout, waitTick, "no failed lookup")
}

func (n *clusterNode) hasMarks() bool {
	r := n.peers.reconciler
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range r.peers {
		if len(p.running) > 0 || len(p.marks) > 0 {
			return true
		}
	}
	return false
}

// requireReconciled lets the given nodes reconcile until all copies are the same and they have nothing left to do
func (c *cluster) requireReconciled(t *testing.T, spaceId string, by ...*clusterNode) {
	t.Helper()
	require.Eventually(t, func() bool {
		if sameCopies(spaceId, c.nodes...) && !slices.ContainsFunc(by, (*clusterNode).hasMarks) {
			return true
		}
		for _, n := range by {
			n.makeDue(t)
		}
		return false
	}, waitTimeout, waitTick, "copies differ")
}

// addTreeToAll adds a tree and returns when all nodes have it
func (c *cluster) addTreeToAll(t *testing.T, spaceId string, owner crypto.PrivKey) (treeId string) {
	t.Helper()
	before, err := c.nodes[0].heads.GetHead(spaceId)
	require.NoError(t, err)
	treeId = c.nodes[0].addTree(t, spaceId, owner, 0)
	// until then the copies are still the same without the tree
	require.Eventually(t, func() bool {
		head, err := c.nodes[0].heads.GetHead(spaceId)
		return err == nil && head != before
	}, waitTimeout, waitTick, "no change")
	c.requireReconciled(t, spaceId, c.nodes...)
	return treeId
}

// requireStayDifferent fails if a copy becomes the same as that of the first node without a comparison
func (c *cluster) requireStayDifferent(t *testing.T, spaceId string) {
	t.Helper()
	isSame := func(n *clusterNode) bool { return sameCopies(spaceId, c.nodes[0], n) }
	require.Eventually(t, func() bool { return !slices.ContainsFunc(c.nodes[1:], isSame) }, waitTimeout, waitTick, "no change")
	// not require.Never, whose last look may go on after its return
	for range time.Second / waitTick {
		time.Sleep(waitTick)
		require.False(t, slices.ContainsFunc(c.nodes[1:], isSame), "no update was dropped")
	}
}

type clusterConfig struct {
	dir    string
	stream streampool.StreamConfig
}

func (c clusterConfig) Init(*app.App) error                      { return nil }
func (c clusterConfig) Name() string                             { return "config" }
func (c clusterConfig) GetMetric() metric.Config                 { return metric.Config{} }
func (c clusterConfig) GetStreamConfig() streampool.StreamConfig { return c.stream }

func (c clusterConfig) GetSpace() config.Config {
	return config.Config{GCTTL: 60, SyncPeriod: 240}
}

func (c clusterConfig) GetStorage() nodestorage.Config {
	return nodestorage.Config{Path: c.dir, AnyStorePath: c.dir}
}

type clusterConf struct {
	*testconf.StubConf
	self    string
	peerIds []string
}

func (c *clusterConf) IsResponsible(string) bool { return true }
func (c *clusterConf) NodeTypes(string) []nodeconf.NodeType {
	return []nodeconf.NodeType{nodeconf.NodeTypeTree}
}
func (c *clusterConf) Configuration() (conf nodeconf.Configuration) {
	conf = c.StubConf.Configuration()
	conf.Nodes = nil
	for _, id := range c.peerIds {
		conf.Nodes = append(conf.Nodes, nodeconf.Node{PeerId: id, Types: []nodeconf.NodeType{nodeconf.NodeTypeTree}})
	}
	return conf
}

func (c *clusterConf) NodeIds(string) []string {
	return slices.DeleteFunc(slices.Clone(c.peerIds), func(id string) bool { return id == c.self })
}

type noArchive struct{}

func (noArchive) Init(*app.App) error                   { return nil }
func (noArchive) Name() string                          { return "node.archive" }
func (noArchive) Restore(context.Context, string) error { return nil }

// clusterPeers knows the spaces whose first head sync has ended
type clusterPeers struct {
	*provider
	synced sync.Map
}

func (p *clusterPeers) NewPeerManager(ctx context.Context, spaceId string) (peermanager.PeerManager, error) {
	pm, err := p.provider.NewPeerManager(ctx, spaceId)
	return clusterPeerManager{PeerManager: pm, onSynced: func() { p.synced.Store(spaceId, true) }}, err
}

type clusterPeerManager struct {
	peermanager.PeerManager
	onSynced func()
}

func (m clusterPeerManager) GetResponsiblePeers(ctx context.Context) ([]peer.Peer, error) {
	// a head sync cancels its context at the end
	context.AfterFunc(ctx, m.onSynced)
	return m.PeerManager.GetResponsiblePeers(ctx)
}

// clusterPool can hold back lookups of all peers and refuse single ones
type clusterPool struct {
	*rpctest.TestPool
	lookups gate
	// down holds the peers that can't be reached, with true for those that don't even refuse
	down sync.Map
	// closed ends the lookups of those
	closed chan struct{}
}

func newClusterPool() *clusterPool {
	return &clusterPool{TestPool: rpctest.NewTestPool(), lookups: newGate(), closed: make(chan struct{})}
}

func (p *clusterPool) Get(ctx context.Context, id string) (peer.Peer, error) {
	if err := p.lookups.pass(ctx); err != nil {
		return nil, err
	}
	if hangs, ok := p.down.Load(id); ok {
		if hangs.(bool) {
			select {
			case <-ctx.Done():
			case <-p.closed:
			}
		}
		return nil, net.ErrUnableToConnect
	}
	return p.TestPool.Get(ctx, id)
}

func (p *clusterPool) GetOneOf(ctx context.Context, ids []string) (peer.Peer, error) {
	for _, id := range ids {
		if _, down := p.down.Load(id); !down {
			return p.Get(ctx, id)
		}
	}
	return nil, net.ErrUnableToConnect
}

// gate lets callers pass while it holds its token
type gate chan struct{}

func newGate() gate {
	g := make(gate, 1)
	g.open()
	return g
}

func (g gate) open() {
	select {
	case g <- struct{}{}:
	default:
	}
}

func (g gate) close() { <-g }

func (g gate) pass(ctx context.Context) error {
	select {
	case <-g:
		g.open()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
