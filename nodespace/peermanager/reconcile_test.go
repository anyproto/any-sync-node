package peermanager

import (
	"testing"

	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/net/streampool"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// smallDialQueue drops broadcasts as soon as the lookup of a peer hangs
var smallDialQueue = streampool.StreamConfig{SendQueueSize: 300, DialQueueWorkers: 1, DialQueueSize: 1}

// not parallel, because the counters are for all tests
func TestReconcile_DialSlowly(t *testing.T) {
	for _, tc := range []struct {
		name string
		// write makes a change that is broadcast
		write func(t *testing.T, n *clusterNode, spaceId, treeId string, owner crypto.PrivKey, i int)
	}{
		{"new trees", func(t *testing.T, n *clusterNode, spaceId, _ string, owner crypto.PrivKey, i int) {
			n.addTree(t, spaceId, owner, i+1)
		}},
		{"changes of a tree", func(t *testing.T, n *clusterNode, spaceId, treeId string, owner crypto.PrivKey, _ int) {
			n.changeTree(t, spaceId, treeId, owner)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCluster(t, 3, smallDialQueue)
			c.stopLoops()
			spaceId, owner := c.createSharedSpace(t)
			treeId := c.addTreeToAll(t, spaceId, owner)

			// A pull would bring the others all changes of the tree.
			// They make one if they get an update after a dropped one, or if a request of the setup is late.
			for _, n := range c.nodes[1:] {
				n.setDown(c.nodes...)
			}
			dialQueueDrops.Store(0)
			c.nodes[0].pool.lookups.close()
			for i := range 20 {
				tc.write(t, c.nodes[0], spaceId, treeId, owner, i)
			}
			c.nodes[0].pool.lookups.open()

			c.requireStayDifferent(t, spaceId)
			assert.Positive(t, dialQueueDrops.Load())
			for _, n := range c.nodes[1:] {
				n.setDown()
			}
			// the others may have got some of the changes, and marks for them
			c.requireReconciled(t, spaceId, c.nodes[0])
			registry := c.nodes[0].a.MustComponent(metric.CName).(metric.Metric).Registry()
			assert.NotEmpty(t, metricValues(t, registry), "the metrics aren't registered")
		})
	}
}

func TestReconcile_SpaceClosed(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 3, smallDialQueue)
	c.stopLoops()
	spaceId, owner := c.createSharedSpace(t)

	c.nodes[0].setDown(c.nodes[1:]...)
	for i := range 20 {
		c.nodes[0].addTree(t, spaceId, owner, i)
	}
	c.nodes[0].waitBroadcasts(t)
	c.requireStayDifferent(t, spaceId)
	require.NoError(t, c.nodes[0].spaces.EvictSpace(ctx, spaceId))

	// The first head sync of a loaded space needs all owners, so the one that hangs shows that it isn't what helps.
	// The other nodes know nothing of the change.
	c.nodes[0].pool.down.Clear()
	c.nodes[0].pool.down.Store(c.nodes[2].keys.PeerId, true)
	require.Eventually(t, func() bool {
		c.nodes[0].makeDue(t)
		return sameCopies(spaceId, c.nodes[:2]...)
	}, waitTimeout, waitTick, "copies differ")
}

// Not parallel, because the counters are for all tests. There is no third node that could pass on the updates.
func TestReconcile_StreamQueueOverflow(t *testing.T) {
	c := newCluster(t, 2, streampool.StreamConfig{SendQueueSize: 300, DialQueueWorkers: 1, DialQueueSize: 100_000})
	c.stopLoops()
	spaceId, owner := c.createSharedSpace(t)
	otherId, otherOwner := c.createSharedSpace(t)
	// Now the other node uses the stream of the first one too.
	// If it opened its own, that would take the messages for which there is no room in the first.
	require.Eventually(t, func() bool { return len(c.nodes[1].streams().Streams(spaceId)) > 0 }, waitTimeout, waitTick)
	treeId := c.addTreeToAll(t, spaceId, owner)

	// an update of a space that loads slowly holds up the stream for all spaces
	require.NoError(t, c.nodes[1].spaces.EvictSpace(ctx, otherId))
	c.nodes[1].loads.close()
	dialQueueDrops.Store(0)
	streamQueueDrops.Store(0)
	c.nodes[0].addTree(t, otherId, otherOwner, 0)
	for range 1500 {
		c.nodes[0].changeTree(t, spaceId, treeId, owner)
	}
	c.nodes[0].waitBroadcasts(t)
	drops := streamQueueDrops.Load()
	require.Positive(t, drops)
	// the queue is full now, so nobody tells the node of a new tree
	for i := range 20 {
		c.nodes[0].addTree(t, spaceId, owner, i+1)
	}
	c.nodes[0].waitBroadcasts(t)
	require.Greater(t, streamQueueDrops.Load(), drops)
	c.nodes[1].loads.open()

	c.requireStayDifferent(t, spaceId)
	assert.Zero(t, dialQueueDrops.Load(), "no broadcast returns an error")
	c.requireReconciled(t, spaceId, c.nodes[0])
}

func TestReconcile_NewSpace(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 3, smallDialQueue)
	c.nodes[0].setDown(c.nodes[1:]...)
	spaceId, _ := c.createSpace(t)
	c.nodes[0].requireFirstSync(t, spaceId)
	c.requireStayDifferent(t, spaceId)

	c.nodes[0].setDown()
	// here the loop of the running component finds the marks
	require.Eventually(t, func() bool {
		c.nodes[0].expireMarks()
		return sameCopies(spaceId, c.nodes...)
	}, waitTimeout, waitTick, "copies differ")
}

func TestReconcile_PeerDown(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 3, streampool.StreamConfig{SendQueueSize: 300, DialQueueWorkers: 1, DialQueueSize: 100})
	c.stopLoops()
	spaceId, owner := c.createSharedSpace(t)

	c.nodes[0].setDown(c.nodes[1:]...)
	c.nodes[1].setDown(c.nodes[2])
	c.nodes[2].setDown(c.nodes[1])
	c.nodes[0].addTree(t, spaceId, owner, 0)
	c.nodes[0].waitBroadcasts(t)
	c.requireStayDifferent(t, spaceId)
	c.nodes[0].setDown(c.nodes[2])
	require.Eventually(t, func() bool {
		c.nodes[0].makeDue(t)
		return sameCopies(spaceId, c.nodes[:2]...)
	}, waitTimeout, waitTick, "the peer that is down holds up the other")
	c.nodes[0].requireCantReach(t, c.nodes[2])
	require.False(t, sameHeads(spaceId, c.nodes[0], c.nodes[2]))

	// The other node has the change too and still can't reach the owner that was down.
	// So this one mustn't have forgotten it.
	c.nodes[0].setDown()
	c.requireReconciled(t, spaceId, c.nodes[0])
}
