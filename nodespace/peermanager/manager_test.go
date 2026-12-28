package peermanager

import (
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anyproto/any-sync/nodeconf"
	"github.com/stretchr/testify/assert"
)

func TestNodePeerManager_OwnersChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conf := newOwnersConf("a", "b")
		pm := &nodePeerManager{p: &provider{nodeconf: conf}, spaceId: testSpace}
		old := pm.getResponsiblePeersObjects()

		conf.owners.Store(&[]string{"c", "d"})
		assert.False(t, pm.isResponsible("c"), "the list is kept for a minute")
		time.Sleep(time.Minute)
		assert.True(t, pm.isResponsible("c"))
		assert.False(t, pm.isResponsible("a"))

		// a send may still be going through the old list
		assert.Equal(t, "a", old[0].peerId)
		assert.Equal(t, "b", old[1].peerId)
	})
}

// This one is for the race detector
func TestNodePeerManager_OwnersReadDuringRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pm := &nodePeerManager{p: &provider{nodeconf: newOwnersConf("a", "b")}, spaceId: testSpace}
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for range 10 {
					assert.True(t, pm.isResponsible("b"))
					// all of them find an old list at the same time
					time.Sleep(time.Minute)
				}
			})
		}
		wg.Wait()
	})
}

type ownersConf struct {
	nodeconf.Service
	owners atomic.Pointer[[]string]
}

func newOwnersConf(owners ...string) *ownersConf {
	c := &ownersConf{}
	c.owners.Store(&owners)
	return c
}

func (c *ownersConf) NodeIds(string) []string { return slices.Clone(*c.owners.Load()) }
