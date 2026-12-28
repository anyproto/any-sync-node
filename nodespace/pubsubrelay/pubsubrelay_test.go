package pubsubrelay

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/auth/authproto"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/acl/syncacl/mock_syncacl"
	"github.com/anyproto/any-sync/commonspace/pubsub"
	"github.com/anyproto/any-sync/commonspace/pubsub/pubsubproto"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/pool"
	"github.com/anyproto/any-sync/net/pool/mock_pool"
	"github.com/anyproto/any-sync/net/rpc/rpctest"
	"github.com/anyproto/any-sync/net/rpc/rpctest/multiconntest"
	"github.com/anyproto/any-sync/net/secureservice"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/nodeconf/mock_nodeconf"
	"github.com/anyproto/any-sync/testutil/accounttest"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/anyproto/any-sync-node/nodespace"
	"github.com/anyproto/any-sync-node/nodespace/mock_nodespace"
)

type relayAuthConfig struct {
	auth auth.Config
}

func (c relayAuthConfig) Init(*app.App) error  { return nil }
func (c relayAuthConfig) Name() string         { return "config" }
func (c relayAuthConfig) GetAuth() auth.Config { return c.auth }

type countingAuth struct {
	inner auth.AuthService
	calls atomic.Int32
}

func (c *countingAuth) Init(a *app.App) error         { return c.inner.Init(a) }
func (c *countingAuth) Name() string                  { return auth.CName }
func (c *countingAuth) Run(ctx context.Context) error { return c.inner.Run(ctx) }

func (c *countingAuth) Close(ctx context.Context) error {
	return c.inner.Close(ctx)
}

func (c *countingAuth) Inspect(ctx context.Context, action auth.Action) auth.State {
	return c.inner.Inspect(ctx, action)
}

func (c *countingAuth) IsAllow(ctx context.Context, action auth.Action) bool {
	c.calls.Add(1)
	return c.inner.IsAllow(ctx, action)
}

type staticHeaderProvider struct {
	headers map[string][]byte
}

func (h staticHeaderProvider) ProtoHeaders(string) (map[string][]byte, uint64) {
	return h.headers, 1
}

type staticPeerProvider struct {
	peers []peer.Peer
}

func (s *staticPeerProvider) SpacePeers(context.Context, string) ([]peer.Peer, error) {
	return s.peers, nil
}

type pubsubReceived struct {
	topic   string
	payload string
}

type pubsubClientFx struct {
	acc      *accountdata.AccountKeys
	svc      pubsub.Service
	app      *app.App
	ts       *rpctest.TestServer
	peers    *staticPeerProvider
	statuses chan *pubsubproto.Status
	received chan pubsubReceived
}

func (fx *pubsubClientFx) handler() pubsub.Handler {
	return func(_, topic string, _ crypto.PubKey, payload []byte) {
		fx.received <- pubsubReceived{topic: topic, payload: string(payload)}
	}
}

func (fx *pubsubClientFx) waitReceived(t *testing.T) pubsubReceived {
	t.Helper()
	select {
	case msg := <-fx.received:
		return msg
	case <-time.After(3 * time.Second):
		require.FailNow(t, "timed out waiting for pubsub message")
		return pubsubReceived{}
	}
}

func (fx *pubsubClientFx) waitStatus(t *testing.T) *pubsubproto.Status {
	t.Helper()
	select {
	case st := <-fx.statuses:
		return st
	case <-time.After(3 * time.Second):
		require.FailNow(t, "timed out waiting for pubsub status")
		return nil
	}
}

func (fx *pubsubClientFx) expectSilence(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case msg := <-fx.received:
		require.FailNowf(t, "unexpected pubsub delivery", "got %+v", msg)
	case <-time.After(d):
	}
}

type relayNodeFx struct {
	relay      *relay
	auth       *countingAuth
	app        *app.App
	ts         *rpctest.TestServer
	pool       *mock_pool.MockService
	nodeconf   *mock_nodeconf.MockService
	acc        *accountdata.AccountKeys
	networkKey crypto.PrivKey
}

func (fx *relayNodeFx) issueSyncReceipt(t *testing.T, pub crypto.PubKey, spaceId string) []byte {
	t.Helper()
	now := uint64(time.Now().Unix())
	validUntil := now + 3600
	raw, err := auth.IssueReceipt(fx.networkKey, auth.ReceiptParams{
		Account:    pub,
		IssuedAt:   now - 60,
		ValidUntil: validUntil,
		Grants: []*authproto.Grant{
			{
				Perms:      []authproto.Permission{authproto.Permission_SyncWrite},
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

func (fx *relayNodeFx) connectClient(t *testing.T, client *pubsubClientFx, syncReceipt []byte) {
	t.Helper()
	clientId, err := client.acc.SignKey.GetPublic().Marshall()
	require.NoError(t, err)
	nodeId, err := fx.acc.SignKey.GetPublic().Marshall()
	require.NoError(t, err)

	ctxAtNode := peer.CtxWithPeerId(context.Background(), client.acc.PeerId)
	ctxAtNode = peer.CtxWithIdentity(ctxAtNode, clientId)
	ctxAtNode = peer.CtxWithProtoVersion(ctxAtNode, secureservice.ProtoVersion)

	ctxAtClient := peer.CtxWithPeerId(context.Background(), fx.acc.PeerId)
	ctxAtClient = peer.CtxWithIdentity(ctxAtClient, nodeId)
	ctxAtClient = peer.CtxWithProtoVersion(ctxAtClient, secureservice.ProtoVersion)
	if syncReceipt != nil {
		ctxAtClient = peer.CtxWithHeaderProvider(ctxAtClient, staticHeaderProvider{
			headers: map[string][]byte{auth.HeaderSyncReceipt: syncReceipt},
		})
	}

	mcAtNode, mcAtClient := multiconntest.MultiConnPair(ctxAtNode, ctxAtClient)
	pAtNode, err := peer.NewPeer(mcAtNode, fx.ts)
	require.NoError(t, err)
	pAtClient, err := peer.NewPeer(mcAtClient, client.ts)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = pAtClient.Close()
		_ = pAtNode.Close()
	})
	client.peers.peers = []peer.Peer{pAtClient}
}

func newRelay(t *testing.T) (*relay, *mock_nodeconf.MockService, *mock_pool.MockService) {
	ctrl := gomock.NewController(t)
	t.Cleanup(ctrl.Finish)
	nc := mock_nodeconf.NewMockService(ctrl)
	p := mock_pool.NewMockService(ctrl)
	r := &relay{
		nodeconf:   nc,
		pool:       p,
		selfPeerId: "self",
	}
	return r, nc, p
}

func TestRelayIsResponsible(t *testing.T) {
	r, nc, _ := newRelay(t)
	nc.EXPECT().IsResponsible("space1").Return(true)
	nc.EXPECT().IsResponsible("space2").Return(false)
	assert.True(t, r.IsResponsible("space1"))
	assert.False(t, r.IsResponsible("space2"))
}

func TestRelayIsResponsibleNode(t *testing.T) {
	r, nc, _ := newRelay(t)
	nc.EXPECT().NodeIds("space1").Return([]string{"nodeA", "nodeB"}).AnyTimes()
	assert.True(t, r.IsResponsibleNode("space1", "nodeA"))
	assert.True(t, r.IsResponsibleNode("space1", "nodeB"))
	assert.False(t, r.IsResponsibleNode("space1", "clientX"))
}

func TestRelayOtherResponsiblePeersExcludesSelf(t *testing.T) {
	r, nc, p := newRelay(t)
	// nodeconf.NodeIds already excludes self, but the relay also self-skips
	// defensively; this stub includes "self" to exercise that guard.
	nc.EXPECT().NodeIds("space1").Return([]string{"self", "nodeA", "nodeB"})
	pa := rpctest.MockPeer{}
	pb := rpctest.MockPeer{}
	p.EXPECT().Get(gomock.Any(), "nodeA").Return(pa, nil)
	p.EXPECT().Get(gomock.Any(), "nodeB").Return(pb, nil)
	// self is never dialed

	peers, err := r.OtherResponsiblePeers(context.Background(), "space1")
	require.NoError(t, err)
	require.Len(t, peers, 2)
}

func TestRelayOtherResponsiblePeersSkipsUndialable(t *testing.T) {
	r, nc, p := newRelay(t)
	nc.EXPECT().NodeIds("space1").Return([]string{"nodeA", "nodeB"})
	pb := rpctest.MockPeer{}
	p.EXPECT().Get(gomock.Any(), "nodeA").Return(nil, errors.New("unreachable"))
	p.EXPECT().Get(gomock.Any(), "nodeB").Return(pb, nil)

	peers, err := r.OtherResponsiblePeers(context.Background(), "space1")
	require.NoError(t, err)
	require.Len(t, peers, 1, "unreachable node is skipped, not fatal")
}

func TestRelayOtherResponsiblePeersSingleNode(t *testing.T) {
	r, nc, _ := newRelay(t)
	// only self is responsible (small network): empty result, no error
	nc.EXPECT().NodeIds("space1").Return([]string{"self"})
	peers, err := r.OtherResponsiblePeers(context.Background(), "space1")
	require.NoError(t, err)
	require.Empty(t, peers)
}

// TestOnAclUpdateNonBlocking is the regression test for the consensus-mutex
// deadlock: onAclUpdate runs on the consensus stream reader while it holds the
// consensusclient mutex, so it must only enqueue — never touch the space cache
// synchronously (which would deadlock against Watch/UnWatch). With no worker
// running, the space service must not be called at all.
func TestOnAclUpdateNonBlocking(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ns := mock_nodespace.NewMockService(ctrl)
	// no PickSpace/GetSpace expectations: any synchronous cache access fails the test
	r := &relay{
		nodeSpace:    ns,
		revalPending: make(map[string]struct{}),
		revalWake:    make(chan struct{}, 1),
	}

	done := make(chan struct{})
	go func() {
		r.onAclUpdate("space1")
		r.onAclUpdate("space1") // dedup
		r.onAclUpdate("space2")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		require.FailNow(t, "onAclUpdate blocked — must be non-blocking on the consensus goroutine")
	}

	r.revalMu.Lock()
	defer r.revalMu.Unlock()
	require.Len(t, r.revalPending, 2)
	require.Contains(t, r.revalPending, "space1")
	require.Contains(t, r.revalPending, "space2")
}

// TestRevalidateSpaceMissIsNoop verifies a PickSpace miss (space not hosted /
// closing) is a no-op that never resurrects the space or touches the engine.
func TestRevalidateSpaceMissIsNoop(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ns := mock_nodespace.NewMockService(ctrl)
	ns.EXPECT().PickSpace(gomock.Any(), "space1").Return(nil, errors.New("not found"))
	r := &relay{
		nodeSpace: ns,
		// engine intentionally nil: a miss must return before touching it
	}
	r.ctx, r.ctxCancel = context.WithCancel(context.Background())
	defer r.ctxCancel()
	require.NotPanics(t, func() { r.revalidateSpace("space1") })
}

// TestRevalidateWorkerDrainsQueue verifies the worker drains enqueued spaceIds
// and calls PickSpace off the enqueuing goroutine.
func TestRevalidateWorkerDrainsQueue(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ns := mock_nodespace.NewMockService(ctrl)
	picked := make(chan string, 1)
	ns.EXPECT().PickSpace(gomock.Any(), "space1").DoAndReturn(
		func(_ context.Context, id string) (nodespace.NodeSpace, error) {
			picked <- id
			return nil, errors.New("miss")
		})
	r := &relay{
		nodeSpace:    ns,
		revalPending: make(map[string]struct{}),
		revalWake:    make(chan struct{}, 1),
	}
	r.ctx, r.ctxCancel = context.WithCancel(context.Background())
	r.workerWG.Add(1)
	go r.revalidateWorker()
	defer func() { r.ctxCancel(); r.workerWG.Wait() }()

	r.onAclUpdate("space1")
	select {
	case id := <-picked:
		require.Equal(t, "space1", id)
	case <-time.After(2 * time.Second):
		require.FailNow(t, "worker did not drain the queue")
	}
}

func newRelayNodeFx(t *testing.T, spaceId string, aclList list.AclList, networkKey crypto.PrivKey) *relayNodeFx {
	t.Helper()
	ctrl := gomock.NewController(t)
	acc, err := accountdata.NewRandom()
	require.NoError(t, err)

	nc := mock_nodeconf.NewMockService(ctrl)
	nc.EXPECT().Name().Return(nodeconf.CName).AnyTimes()
	nc.EXPECT().Init(gomock.Any()).Return(nil).AnyTimes()
	nc.EXPECT().Run(gomock.Any()).Return(nil).AnyTimes()
	nc.EXPECT().Close(gomock.Any()).Return(nil).AnyTimes()
	nc.EXPECT().ObserveChanges(gomock.Any()).AnyTimes()
	nc.EXPECT().IsResponsible(spaceId).Return(true).AnyTimes()

	p := mock_pool.NewMockService(ctrl)
	p.EXPECT().Name().Return(pool.CName).AnyTimes()
	p.EXPECT().Init(gomock.Any()).Return(nil).AnyTimes()
	p.EXPECT().Run(gomock.Any()).Return(nil).AnyTimes()
	p.EXPECT().Close(gomock.Any()).Return(nil).AnyTimes()

	mockAcl := mock_syncacl.NewMockSyncAcl(ctrl)
	mockAcl.EXPECT().RLock().Do(func() { aclList.RLock() }).AnyTimes()
	mockAcl.EXPECT().RUnlock().Do(func() { aclList.RUnlock() }).AnyTimes()
	mockAcl.EXPECT().AclState().DoAndReturn(func() *list.AclState { return aclList.AclState() }).AnyTimes()

	mockSpace := mock_nodespace.NewMockNodeSpace(ctrl)
	mockSpace.EXPECT().Acl().Return(mockAcl).AnyTimes()

	ns := mock_nodespace.NewMockService(ctrl)
	ns.EXPECT().Name().Return(nodespace.CName).AnyTimes()
	ns.EXPECT().Init(gomock.Any()).Return(nil).AnyTimes()
	ns.EXPECT().Run(gomock.Any()).Return(nil).AnyTimes()
	ns.EXPECT().Close(gomock.Any()).Return(nil).AnyTimes()
	ns.EXPECT().SetAclObserver(gomock.Any()).AnyTimes()
	ns.EXPECT().GetSpace(gomock.Any(), spaceId).Return(mockSpace, nil).AnyTimes()

	ts := rpctest.NewTestServer()
	ca := &countingAuth{inner: auth.New()}
	r := New().(*relay)

	fx := &relayNodeFx{
		relay:      r,
		auth:       ca,
		app:        new(app.App),
		ts:         ts,
		pool:       p,
		nodeconf:   nc,
		acc:        acc,
		networkKey: networkKey,
	}
	fx.app.Register(ns)
	return fx
}

func startRelayMesh(t *testing.T, spaceId string, node1, node2 *relayNodeFx) {
	t.Helper()
	nodeIds := []string{node1.acc.PeerId, node2.acc.PeerId}
	netConf := nodeconf.Configuration{
		Id:        "conf1",
		NetworkId: node1.networkKey.GetPublic().Network(),
		Epoch:     1,
		Nodes: []nodeconf.Node{
			{PeerId: node1.acc.PeerId, Types: []nodeconf.NodeType{nodeconf.NodeTypeTree}},
			{PeerId: node2.acc.PeerId, Types: []nodeconf.NodeType{nodeconf.NodeTypeTree}},
		},
	}
	for _, n := range []*relayNodeFx{node1, node2} {
		n.nodeconf.EXPECT().Configuration().Return(netConf).AnyTimes()
		n.nodeconf.EXPECT().NodeIds(spaceId).Return(nodeIds).AnyTimes()
	}

	id1, err := node1.acc.SignKey.GetPublic().Marshall()
	require.NoError(t, err)
	id2, err := node2.acc.SignKey.GetPublic().Marshall()
	require.NoError(t, err)

	mcAt1, mcAt2 := rpctest.MultiConnPairWithClientServerIdentity(
		node2.acc.PeerId,
		node1.acc.PeerId,
		id2,
		id1,
	)
	pAt1, err := peer.NewPeer(mcAt1, node1.ts)
	require.NoError(t, err)
	pAt2, err := peer.NewPeer(mcAt2, node2.ts)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = pAt2.Close()
		_ = pAt1.Close()
	})

	node1.pool.EXPECT().Get(gomock.Any(), node2.acc.PeerId).Return(pAt1, nil).AnyTimes()
	node2.pool.EXPECT().Get(gomock.Any(), node1.acc.PeerId).Return(pAt2, nil).AnyTimes()

	for _, n := range []*relayNodeFx{node1, node2} {
		n.app.Register(relayAuthConfig{auth: auth.Config{Enforced: true}}).
			Register(accounttest.NewWithAcc(n.acc)).
			Register(n.nodeconf).
			Register(n.pool).
			Register(n.ts).
			Register(n.auth).
			Register(n.relay)
		require.NoError(t, n.app.Start(context.Background()))
	}
	t.Cleanup(func() {
		require.NoError(t, node2.app.Close(context.Background()))
		require.NoError(t, node1.app.Close(context.Background()))
	})
}

func newPubsubClientFx(t *testing.T, acc *accountdata.AccountKeys) *pubsubClientFx {
	t.Helper()
	peers := &staticPeerProvider{}
	fx := &pubsubClientFx{
		acc:      acc,
		ts:       rpctest.NewTestServer(),
		peers:    peers,
		statuses: make(chan *pubsubproto.Status, 16),
		received: make(chan pubsubReceived, 64),
	}
	fx.svc = pubsub.New(pubsub.Deps{
		Peers:    peers,
		OnStatus: func(_ string, st *pubsubproto.Status) { fx.statuses <- st },
		Config:   pubsub.Config{ResyncInterval: time.Hour},
	})
	fx.app = new(app.App)
	fx.app.Register(accounttest.NewWithAcc(acc)).Register(fx.svc)
	require.NoError(t, fx.app.Start(context.Background()))
	require.NoError(t, pubsub.RegisterRpc(fx.ts.Mux, fx.svc))
	t.Cleanup(func() {
		require.NoError(t, fx.app.Close(context.Background()))
	})
	return fx
}

func drainReceived(ch chan pubsubReceived) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

func TestRelayPublishGate(t *testing.T) {
	const spaceId = "space1"
	ctx := context.Background()

	networkKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)

	exec := list.NewAclExecutor(spaceId)
	require.NoError(t, exec.Execute("owner.init::owner"))
	require.NoError(t, exec.Execute("owner.add::sub,rw,m1"))
	require.NoError(t, exec.Execute("owner.add::pub2,rw,m2"))

	ownerAcc := exec.ActualAccounts()["owner"].Keys
	subAcc := exec.ActualAccounts()["sub"].Keys
	pub2Acc := exec.ActualAccounts()["pub2"].Keys
	aclList := exec.ActualAccounts()["owner"].Acl

	node1 := newRelayNodeFx(t, spaceId, aclList, networkKey)
	node2 := newRelayNodeFx(t, spaceId, aclList, networkKey)
	startRelayMesh(t, spaceId, node1, node2)

	ungrantedSub := newPubsubClientFx(t, subAcc)
	grantedPub := newPubsubClientFx(t, ownerAcc)
	grantedPubOnNode2 := newPubsubClientFx(t, pub2Acc)

	node1.connectClient(t, ungrantedSub, nil)
	node1.connectClient(t, grantedPub, node1.issueSyncReceipt(t, ownerAcc.SignKey.GetPublic(), spaceId))
	node2.connectClient(t, grantedPubOnNode2, node2.issueSyncReceipt(t, pub2Acc.SignKey.GetPublic(), spaceId))

	// 1. Ungranted subscriber subscribes on node1 and receives publishes from granted client.
	_, err = ungrantedSub.svc.Subscribe(spaceId, "chat/>", ungrantedSub.handler())
	require.NoError(t, err)
	_, err = grantedPub.svc.Subscribe(spaceId, "chat/blocked", grantedPub.handler())
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_ = grantedPub.svc.Publish(ctx, spaceId, "chat/ready", []byte("ready"))
		select {
		case msg := <-ungrantedSub.received:
			return msg.payload == "ready"
		case <-time.After(25 * time.Millisecond):
			return false
		}
	}, 3*time.Second, 15*time.Millisecond)
	drainReceived(ungrantedSub.received)

	require.NoError(t, grantedPub.svc.Publish(ctx, spaceId, "chat/hello", []byte("from-granted")))
	got := ungrantedSub.waitReceived(t)
	assert.Equal(t, "chat/hello", got.topic)
	assert.Equal(t, "from-granted", got.payload)

	// 2. Ungranted client Publish returns Status{Code: ErrCodes_GrantRequired}, is not relayed, and keeps stream open.
	require.NoError(t, ungrantedSub.svc.Publish(ctx, spaceId, "chat/blocked", []byte("denied-payload")))
	st := ungrantedSub.waitStatus(t)
	assert.Equal(t, spaceId, st.SpaceId)
	assert.Equal(t, pubsubproto.ErrCodes_GrantRequired, st.Code)
	grantedPub.expectSilence(t, 200*time.Millisecond)
	drainReceived(ungrantedSub.received)

	// Stream remains open: subsequent granted publish still reaches ungrantedSub.
	require.NoError(t, grantedPub.svc.Publish(ctx, spaceId, "chat/after", []byte("still-subscribed")))
	got = ungrantedSub.waitReceived(t)
	assert.Equal(t, "chat/after", got.topic)
	assert.Equal(t, "still-subscribed", got.payload)

	// 3. Relayed node-to-node Publish (Relayed: true from node2 -> node1) fans out without hitting node1's PublishGate.
	callsBeforeRelay := node1.auth.calls.Load()
	require.NoError(t, grantedPubOnNode2.svc.Publish(ctx, spaceId, "chat/relayed", []byte("from-node2")))
	got = ungrantedSub.waitReceived(t)
	assert.Equal(t, "chat/relayed", got.topic)
	assert.Equal(t, "from-node2", got.payload)
	assert.Equal(t, callsBeforeRelay, node1.auth.calls.Load())
}

func TestRelayStreamReleasesConn(t *testing.T) {
	const spaceId = "space1"
	ctx := context.Background()

	networkKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	exec := list.NewAclExecutor(spaceId)
	require.NoError(t, exec.Execute("owner.init::owner"))
	require.NoError(t, exec.Execute("owner.add::sub,rw,m1"))
	pubAcc := exec.ActualAccounts()["owner"].Keys
	aclList := exec.ActualAccounts()["owner"].Acl

	node1 := newRelayNodeFx(t, spaceId, aclList, networkKey)
	node2 := newRelayNodeFx(t, spaceId, aclList, networkKey)
	startRelayMesh(t, spaceId, node1, node2)
	toNode2, err := node1.pool.Get(ctx, node2.acc.PeerId)
	require.NoError(t, err)
	taken := func() int { return toNode2.(peer.StatProvider).ProvideStat().SubConnections }

	sub := newPubsubClientFx(t, exec.ActualAccounts()["sub"].Keys)
	node2.connectClient(t, sub, nil)
	_, err = sub.svc.Subscribe(spaceId, "chat/>", sub.handler())
	require.NoError(t, err)

	// the relay stream ends with the publisher it was opened for
	for _, payload := range []string{"pub1", "pub2", "pub3"} {
		pub := newPubsubClientFx(t, pubAcc)
		node1.connectClient(t, pub, node1.issueSyncReceipt(t, pubAcc.SignKey.GetPublic(), spaceId))
		// repeated, because a message can meet the relay stream of the previous publisher
		require.Eventually(t, func() bool {
			_ = pub.svc.Publish(ctx, spaceId, "chat/hello", []byte(payload))
			select {
			case msg := <-sub.received:
				return msg.payload == payload
			case <-time.After(50 * time.Millisecond):
				return false
			}
		}, 5*time.Second, 15*time.Millisecond)
		assert.Equal(t, 1, taken(), "sub connection of the open relay stream")

		require.NoError(t, pub.peers.peers[0].Close())
		require.Eventually(t, func() bool { return taken() == 0 }, 5*time.Second, 5*time.Millisecond, "sub connection taken by an ended relay stream")
	}
}
