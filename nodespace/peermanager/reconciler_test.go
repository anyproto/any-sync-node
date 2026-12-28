package peermanager

import (
	"context"
	"encoding/hex"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/net"
	"github.com/anyproto/any-sync/net/peer"
	"github.com/anyproto/any-sync/net/pool"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/util/periodicsync"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
	"storj.io/drpc"

	"github.com/anyproto/any-sync-node/nodehead"
	"github.com/anyproto/any-sync-node/nodespace"
)

const (
	testSpace = "space"
	testPeer  = "peer"
	// secondPeer is like testPeer
	secondPeer = "second"
	// otherPeer can't be reached
	otherPeer = "other"
)

func TestReconciler_Equal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "aa")
		fx.spaceChanged(testSpace)
		fx.sleep(compareDelay - time.Second)
		assert.Zero(t, fx.peer.compared, "too early")
		fx.sleep(checkPeriod + time.Second)
		assert.Equal(t, 1, fx.peer.compared)
		fx.sleep(time.Hour)
		assert.Equal(t, 1, fx.peer.compared)
		assert.Zero(t, fx.synced)
	})
}

func TestReconciler_ChangesAllTheTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "aa")
		for range 10 * 60 {
			fx.spaceChanged(testSpace)
			fx.sleep(time.Second)
		}
		assert.InDelta(t, 9, fx.peer.compared, 1)
	})
}

func TestReconciler_DifferentAndChanging(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		// there is a new change during each comparison
		fx.peer.onCompare = func(string) { fx.spaceChanged(testSpace) }
		fx.spaceChanged(testSpace)
		fx.sleep(10*time.Minute + checkPeriod)
		assert.InDelta(t, 10, fx.synced, 1)
	})
}

func TestReconciler_SyncUntilEqual(t *testing.T) {
	for _, tc := range []struct{ name, local, remote string }{
		{"different", "aa", "bb"},
		{"missing on the peer", "aa", ""},
		{"without a hash and missing on the peer", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fx := newReconcilerFixture(t)
				fx.setHeads(tc.local, tc.remote)
				fx.onSync = func(ctx context.Context, _ string) error {
					peers, err := (&nodePeerManager{}).GetResponsiblePeers(ctx)
					if !assert.NoError(t, err) || !assert.Len(t, peers, 1) {
						return err
					}
					assert.Equal(t, testPeer, peers[0].Id())
					// the first sync has no effect, although it returns no error
					if fx.synced == 2 {
						fx.setHeads("aa", "aa")
					}
					return nil
				}
				fx.spaceChanged(testSpace)
				fx.sleep(time.Hour)
				assert.Equal(t, 2, fx.synced)
				assert.Equal(t, 3, fx.peer.compared)
			})
		})
	}
}

func TestReconciler_ClosedSpaces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		fx.isOpen = func(string) bool { return false }
		// the limit is for the loads of all peers
		fx.owners = []string{testPeer, secondPeer}
		synced, turns := make(map[string]bool), make(map[string]int)
		fx.onSync = func(ctx context.Context, spaceId string) error {
			peers, err := (&nodePeerManager{}).GetResponsiblePeers(ctx)
			if !assert.NoError(t, err) || !assert.Len(t, peers, 1) {
				return err
			}
			fx.mu.Lock()
			defer fx.mu.Unlock()
			synced[peers[0].Id()+"/"+spaceId] = true
			turns[peers[0].Id()]++
			return nil
		}
		const spaces = 200
		for i := range spaces {
			fx.spaceChanged(testSpace + strconv.Itoa(i))
		}
		const loadTime = 2 * spaces * time.Second / loadsPerSecond
		fx.sleep(compareDelay + loadTime/2)
		assert.InDelta(t, spaces, fx.loadCount(), 10)
		assert.InDelta(t, turns[testPeer], turns[secondPeer], 10, "one peer gets the turns of the other")
		fx.sleep(4 * loadTime)
		assert.LessOrEqual(t, fx.loadCount(), 5*2*spaces)
		assert.Len(t, synced, 2*spaces, "a space didn't get its turn")
	})
}

func TestReconciler_LoadsOfOthersDontHoldUpOpenSpaces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		fx.isOpen = func(spaceId string) bool { return spaceId == testSpace }
		// somebody else is loading the other spaces
		loading := make(chan struct{})
		waitForLoad := func(ctx context.Context, spaceId string) error {
			if spaceId == testSpace {
				return nil
			}
			select {
			case <-loading:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		fx.onPick, fx.onLoad = waitForLoad, waitForLoad
		var synced []string
		fx.onSync = func(_ context.Context, spaceId string) error {
			fx.mu.Lock()
			defer fx.mu.Unlock()
			synced = append(synced, spaceId)
			return nil
		}
		for i := range workersPerPeer {
			fx.spaceChanged(testSpace + strconv.Itoa(i))
		}
		fx.sleep(time.Second)
		fx.spaceChanged(testSpace)
		fx.sleep(compareDelay + 2*checkPeriod)
		assert.Contains(t, synced, testSpace)
		close(loading)
		fx.sleep(retryDelay)
		assert.Len(t, fx.loaded, workersPerPeer)
	})
}

func TestReconciler_EqualMeanwhileTakesNoTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		fx.isOpen = func(string) bool { return false }
		for i := range 1000 {
			fx.spaceChanged(testSpace + strconv.Itoa(i))
		}
		fx.sleep(compareDelay + 10*time.Second)
		assert.InDelta(t, 10, fx.loadCount(), 5)

		fx.setHeads("aa", "aa")
		fx.setHead(testSpace, "bb")
		fx.spaceChanged(testSpace)
		fx.sleep(compareDelay + 2*checkPeriod)
		assert.Equal(t, 1, fx.loaded[testSpace])
	})
}

func TestReconciler_LoadsDontWaitForComparisons(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		fx.isOpen = func(string) bool { return false }
		fx.peer.onCompare = func(string) { time.Sleep(time.Second) }
		for i := range 1000 {
			fx.spaceChanged(testSpace + strconv.Itoa(i))
			fx.sleep(time.Millisecond)
		}
		fx.sleep(compareDelay + 30*time.Second)
		assert.Greater(t, fx.loadCount(), 10)
	})
}

func TestReconciler_LoadsDontHoldUpOpenSpaces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		fx.isOpen = func(spaceId string) bool { return spaceId == testSpace }
		fx.onSync = func(ctx context.Context, spaceId string) error {
			if spaceId == testSpace {
				return nil
			}
			select {
			case <-time.After(4 * time.Minute):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		for i := range 100 {
			fx.spaceChanged(testSpace + strconv.Itoa(i))
		}
		fx.sleep(compareDelay + time.Minute)
		require.Equal(t, 1, fx.synced, "only one worker loads")

		fx.spaceChanged(testSpace)
		fx.sleep(compareDelay + checkPeriod)
		assert.Equal(t, 2, fx.synced)
	})
}

func TestReconciler_ClosedAndEqual(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "aa")
		fx.isOpen = func(string) bool { return false }
		fx.spaceChanged(testSpace)
		fx.sleep(time.Hour)
		assert.Equal(t, 1, fx.peer.compared)
		assert.Empty(t, fx.loaded)
	})
}

func TestReconciler_Backoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		fx.spaceChanged(testSpace)
		fx.sleep(4 * time.Hour)
		assert.Equal(t, 9, fx.synced, "30 s doubled up to 2 h")
		fx.sleep(24 * time.Hour)
		assert.Equal(t, 9+12, fx.synced, "every 2 h")
	})
}

func TestReconciler_ProgressEndsBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("ff", "00")
		fx.onSync = func(context.Context, string) error {
			fx.setHeads("ff", hex.EncodeToString([]byte{byte(fx.synced)}))
			return nil
		}
		fx.spaceChanged(testSpace)
		fx.sleep(3 * time.Hour)
		assert.Equal(t, 255, fx.synced)
	})
}

func TestReconciler_ChangeDuringComparison(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "aa")
		fx.peer.onCompare = func(string) {
			if fx.peer.compared == 1 {
				fx.spaceChanged(testSpace)
			}
		}
		fx.spaceChanged(testSpace)
		fx.sleep(time.Hour)
		assert.Equal(t, 2, fx.peer.compared)
	})
}

func TestReconciler_ChangeEndsBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		fx.spaceChanged(testSpace)
		// the next comparison is more than an hour away
		fx.sleep(80 * time.Minute)
		synced := fx.synced
		fx.spaceChanged(testSpace)
		fx.sleep(compareDelay + checkPeriod)
		assert.Equal(t, synced+1, fx.synced)
		fx.sleep(retryDelay + checkPeriod)
		assert.Equal(t, synced+2, fx.synced)
	})
}

func TestReconciler_ErrorIsRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		fx.peer.err = errors.New("overloaded")
		fx.spaceChanged(testSpace)
		fx.sleep(24 * time.Hour)
		assert.Zero(t, fx.synced)
		assert.Equal(t, 19, fx.peer.compared, "30 s doubled up to 2 h")
		fx.peer.err = nil
		fx.sleep(maxRetryDelay + checkPeriod)
		assert.Positive(t, fx.synced)
	})
}

func TestReconciler_FailedSyncIsRetried(t *testing.T) {
	failOnce := func() func(context.Context, string) error {
		err := errors.New("overloaded")
		return func(context.Context, string) error {
			defer func() { err = nil }()
			return err
		}
	}
	for name, fail := range map[string]func(fx *reconcilerFixture){
		"load": func(fx *reconcilerFixture) {
			fx.isOpen = func(string) bool { return false }
			fx.onLoad = failOnce()
		},
		"sync": func(fx *reconcilerFixture) { fx.onSync = failOnce() },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fx := newReconcilerFixture(t)
				fx.setHeads("aa", "bb")
				fail(fx)
				fx.spaceChanged(testSpace)
				fx.sleep(compareDelay + checkPeriod)
				synced := fx.synced
				fx.sleep(retryDelay + checkPeriod)
				assert.Equal(t, synced+1, fx.synced)
				assert.EqualValues(t, fx.synced, fx.stat.syncs.Load())
				assert.EqualValues(t, 1, fx.stat.errors.Load())
			})
		})
	}
}

func TestReconciler_PeerDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.owners = []string{testPeer, otherPeer}
		fx.setHeads("aa", "aa")
		const spaces = 10
		for i := range spaces {
			fx.spaceChanged(testSpace + strconv.Itoa(i))
		}
		fx.sleep(24 * time.Hour)
		assert.Equal(t, spaces, fx.peer.compared)
		// one lookup per redial, however many spaces are waiting
		assert.InDelta(t, 24*time.Hour/redialDelay, fx.failedLookups, 30)

		assert.Len(t, fx.peers[otherPeer].marks, spaces)
		fx.owners = []string{testPeer}
		fx.sleep(2 * (redialDelay + checkPeriod))
		assert.Empty(t, fx.peers)
	})
}

func TestReconciler_LookupHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "aa")
		fx.onLookup = func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}
		fx.spaceChanged(testSpace)
		fx.sleep(time.Hour)
		assert.Zero(t, fx.peer.compared)

		// the peer has connected to this node
		fx.onLookup = func(context.Context) error { return nil }
		fx.sleep(redialDelay + checkPeriod)
		assert.Equal(t, 1, fx.peer.compared)
	})
}

func TestReconciler_PauseAfterFailedDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "aa")
		var started, failed []time.Time
		fx.onLookup = func(ctx context.Context) error {
			started = append(started, time.Now())
			<-ctx.Done()
			failed = append(failed, time.Now())
			return ctx.Err()
		}
		fx.spaceChanged(testSpace)
		fx.sleep(20 * time.Minute)
		require.Greater(t, len(started), 3)
		for i := range len(started) - 1 {
			assert.GreaterOrEqual(t, started[i+1].Sub(failed[i]), redialDelay)
		}
	})
}

func TestReconciler_CloseEndsDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "aa")
		dialing := false
		fx.onLookup = func(ctx context.Context) error {
			dialing = true
			<-ctx.Done()
			return ctx.Err()
		}
		fx.spaceChanged(testSpace)
		fx.sleep(compareDelay + checkPeriod)
		require.True(t, dialing)
		// a look through the marks would remove this one
		fx.removed = true
		require.NoError(t, fx.close(ctx))
		assert.Len(t, fx.peers[testPeer].marks, 1, "the marks were looked through during the shutdown")
		assert.Zero(t, fx.stat.dialErrors.Load(), "the peer isn't to blame")
	})
}

func TestReconciler_Metrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		registry := prometheus.NewRegistry()
		registerMetric(fx.reconciler, registry)
		assert.Equal(t, map[string]float64{
			"waiting": 0, "equal": 0, "different": 0, "syncs": 0, "errors": 0, "dial_errors": 0,
		}, metricValues(t, registry))

		// each value is another one, so none can be taken for another
		fx.owners = []string{testPeer, otherPeer}
		fx.setHeads("aa", "aa")
		fx.setHead(testSpace, "bb")
		fx.isOpen = func(string) bool { return false }
		fx.onSync = func(_ context.Context, spaceId string) error {
			fx.setHead(spaceId, "aa")
			return nil
		}
		fx.peer.err = errors.New("overloaded")
		fx.spaceChanged(testSpace)
		fx.sleep(compareDelay + 3*retryDelay + 2*checkPeriod)
		fx.peer.err = nil
		for i := range 3 {
			fx.spaceChanged(testSpace + strconv.Itoa(i))
		}
		fx.sleep(10 * time.Minute)
		fx.spaceChanged(testSpace)
		fx.sleep(10 * time.Minute)

		values := metricValues(t, registry)
		assert.Greater(t, values["dial_errors"], float64(5))
		delete(values, "dial_errors")
		assert.Equal(t, map[string]float64{
			"syncs": 1,
			// the second time is before the load
			"different": 2,
			"errors":    3,
			// all of them for the peer that can't be reached
			"waiting": 4,
			"equal":   5,
		}, values)
	})
}

// metricValues returns the values of the reconciler's metrics
func metricValues(t *testing.T, registry *prometheus.Registry) map[string]float64 {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	values := make(map[string]float64)
	for _, family := range families {
		if name, ok := strings.CutPrefix(family.GetName(), "node_reconciler_"); ok {
			values[name] = family.GetMetric()[0].GetGauge().GetValue()
		}
	}
	return values
}

func TestReconciler_SyncEndsConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		synced := make(map[string]int)
		fx.onLookup = func(context.Context) error {
			fx.peer.closed.Store(false)
			return nil
		}
		fx.onSync = func(_ context.Context, spaceId string) error {
			synced[spaceId]++
			// the other space is due by then
			time.Sleep(2 * time.Second)
			fx.peer.closed.Store(true)
			return nil
		}
		fx.peer.onCompare = func(string) { assert.False(t, fx.peer.IsClosed(), "the connection has ended") }
		fx.spaceChanged(testSpace)
		fx.sleep(time.Second)
		fx.spaceChanged(testSpace + "2")
		fx.sleep(compareDelay + retryDelay)
		assert.Positive(t, synced[testSpace+"2"], "the first space holds up the other")
		fx.sleep(retryDelay + 2*checkPeriod)
		assert.Greater(t, synced[testSpace], 1, "the first space is forgotten")
	})
}

func TestReconciler_NothingToCompare(t *testing.T) {
	for name, change := range map[string]func(fx *reconcilerFixture){
		"space removed":      func(fx *reconcilerFixture) { fx.removed = true },
		"peer is no owner":   func(fx *reconcilerFixture) { fx.owners = nil },
		"this node no owner": func(fx *reconcilerFixture) { fx.notResponsible.Store(true) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fx := newReconcilerFixture(t)
				fx.setHeads("aa", "bb")
				fx.spaceChanged(testSpace)
				change(fx)
				fx.sleep(time.Hour)
				assert.Zero(t, fx.peer.compared)
				assert.Empty(t, fx.peers)
			})
		})
	}
}

func TestReconciler_SlowSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		release := make(chan struct{})
		var active, maxActive int
		fx.onSync = func(context.Context, string) error {
			active++
			maxActive = max(maxActive, active)
			<-release
			active--
			return nil
		}
		fx.spaceChanged(testSpace)
		fx.sleep(compareDelay)
		require.Equal(t, 1, fx.synced)

		// a change of the same space waits for the sync, another space doesn't
		fx.spaceChanged(testSpace)
		fx.sleep(2 * time.Minute)
		assert.Equal(t, 1, fx.synced)
		fx.setHeads("aa", "aa")
		compared := fx.peer.compared
		fx.spaceChanged("another")
		fx.sleep(compareDelay + checkPeriod)
		assert.Equal(t, compared+1, fx.peer.compared)

		close(release)
		fx.sleep(checkPeriod)
		assert.Equal(t, compared+2, fx.peer.compared, "the change was lost")
		assert.Equal(t, 1, maxActive)
	})
}

func TestReconciler_NewChangesDontStopRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "aa")
		fx.setHead(testSpace, "bb")
		fx.spaceChanged(testSpace)
		// more changes than the workers can compare
		fx.peer.onCompare = func(string) { time.Sleep(time.Second) }
		for i := range 2 * workersPerPeer * 600 {
			if i%(2*workersPerPeer) == 0 {
				fx.sleep(time.Second)
			}
			fx.spaceChanged(testSpace + strconv.Itoa(i))
		}
		assert.GreaterOrEqual(t, fx.synced, 3)
	})
}

func TestReconciler_OpenMeanwhileTakesNoTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		// it is open when the worker for loads takes it
		fx.isOpen = func(string) bool { return fx.peer.compared > 1 }
		var compared, synced time.Time
		fx.peer.onCompare = func(string) {
			// other loads take all turns
			fx.loads.Allow()
			compared = time.Now()
		}
		fx.onSync = func(context.Context, string) error {
			synced = time.Now()
			return nil
		}
		fx.spaceChanged(testSpace)
		fx.sleep(compareDelay + checkPeriod)
		require.Equal(t, 1, fx.synced)
		assert.Equal(t, compared, synced, "it has waited for a turn")
	})
}

func TestReconciler_OwnerChangesDuringLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		fx.isOpen = func(string) bool { return false }
		fx.onLoad = func(context.Context, string) error {
			fx.owners = nil
			return nil
		}
		fx.spaceChanged(testSpace)
		fx.sleep(time.Hour)
		assert.Equal(t, 2, fx.peer.compared)
		assert.Equal(t, 1, fx.loadCount())
		assert.Zero(t, fx.synced)
		assert.Zero(t, fx.stat.syncs.Load())
	})
}

func TestReconciler_OwnerChangesBeforeLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		fx.isOpen = func(string) bool { return false }
		fx.peer.onCompare = func(string) {
			if fx.peer.compared == 2 {
				// another load takes the turn, so this one waits for a second
				fx.loads.Allow()
				time.AfterFunc(time.Millisecond, func() { fx.notResponsible.Store(true) })
			}
		}
		fx.spaceChanged(testSpace)
		fx.sleep(time.Hour)
		assert.Equal(t, 2, fx.peer.compared)
		assert.Empty(t, fx.loaded)
	})
}

func TestReconciler_CloseEndsSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fx := newReconcilerFixture(t)
		fx.setHeads("aa", "bb")
		ended := false
		fx.onSync = func(ctx context.Context, _ string) error {
			<-ctx.Done()
			time.Sleep(time.Second)
			ended = true
			return ctx.Err()
		}
		fx.spaceChanged(testSpace)
		fx.sleep(compareDelay + checkPeriod + time.Second)
		require.Equal(t, 1, fx.synced)
		started := time.Now()
		require.NoError(t, fx.close(ctx))
		assert.True(t, ended, "close doesn't wait for the worker")
		assert.Equal(t, time.Second, time.Since(started))
	})
}

// reconcilerFixture is the reconciler of a node with one space and everything around it
type reconcilerFixture struct {
	*reconciler
	peer          *fakePeer
	failedLookups int

	local          string
	removed        bool
	owners         []string
	notResponsible atomic.Bool
	// loaded counts the loads by space id
	loaded map[string]int
	synced int
	isOpen func(spaceId string) bool
	onPick func(ctx context.Context, spaceId string) error
	onLoad func(ctx context.Context, spaceId string) error
	onSync func(ctx context.Context, spaceId string) error
	// onLookup is called for testPeer only
	onLookup func(ctx context.Context) error
}

func newReconcilerFixture(t *testing.T) *reconcilerFixture {
	fx := &reconcilerFixture{
		peer:   &fakePeer{},
		loaded: make(map[string]int),
		owners: []string{testPeer},
		isOpen: func(string) bool { return true },
		onPick: func(context.Context, string) error { return nil },
		onLoad: func(context.Context, string) error { return nil },
		onSync: func(context.Context, string) error { return nil },

		onLookup: func(context.Context) error { return nil },
	}
	fx.reconciler = &reconciler{
		nodeConf: fakeConf{fx: fx},
		pool:     fakePool{fx: fx},
		nodeHead: fakeHeads{fx: fx},
		spaces:   fakeSpaces{fx: fx},
		loads:    rate.NewLimiter(loadsPerSecond, 1),
		peers:    make(map[string]*peerMarks),
	}
	fx.loop = periodicsync.NewPeriodicSyncDuration(checkPeriod, 0, fx.check, reconcilerLog)
	fx.run()
	t.Cleanup(func() { require.NoError(t, fx.close(ctx)) })
	return fx
}

// sleep returns when everything that happens in the time is done
func (fx *reconcilerFixture) sleep(d time.Duration) {
	// the reconciler takes the lock before it uses the fixture: this orders its accesses after those of the test
	fx.mu.Lock()
	//lint:ignore SA2001 see above
	fx.mu.Unlock()
	time.Sleep(d)
	synctest.Wait()
}

func (fx *reconcilerFixture) loadCount() (sum int) {
	for _, n := range fx.loaded {
		sum += n
	}
	return
}

func (fx *reconcilerFixture) setHeads(local, remote string) {
	fx.peer.mu.Lock()
	defer fx.peer.mu.Unlock()
	fx.local, fx.peer.head = local, remote
}

// setHead sets what the peer has of one space
func (fx *reconcilerFixture) setHead(spaceId, remote string) {
	fx.peer.mu.Lock()
	defer fx.peer.mu.Unlock()
	fx.peer.heads = map[string]string{spaceId: remote}
}

type fakeConf struct {
	nodeconf.Service
	fx *reconcilerFixture
}

func (f fakeConf) NodeIds(string) []string   { return slices.Clone(f.fx.owners) }
func (f fakeConf) IsResponsible(string) bool { return !f.fx.notResponsible.Load() }

type fakePool struct {
	pool.Pool
	fx *reconcilerFixture
}

func (f fakePool) Get(ctx context.Context, id string) (peer.Peer, error) {
	if id == secondPeer {
		return secondFakePeer{fakePeer: f.fx.peer}, nil
	}
	if id != testPeer {
		f.fx.failedLookups++
		return nil, net.ErrUnableToConnect
	}
	if err := f.fx.onLookup(ctx); err != nil {
		return nil, err
	}
	return f.fx.peer, nil
}

type fakeHeads struct {
	nodehead.NodeHead
	fx *reconcilerFixture
}

func (f fakeHeads) GetHead(string) (string, error) {
	f.fx.peer.mu.Lock()
	defer f.fx.peer.mu.Unlock()
	if f.fx.removed {
		return "", nodehead.ErrSpaceNotFound
	}
	return f.fx.local, nil
}

type fakeSpaces struct {
	nodespace.Service
	fx *reconcilerFixture
}

func (f fakeSpaces) PickSpace(ctx context.Context, id string) (nodespace.NodeSpace, error) {
	if err := f.fx.onPick(ctx, id); err != nil {
		return nil, err
	}
	if !f.fx.isOpen(id) {
		return nil, ocache.ErrNotExists
	}
	return fakeSpace{fx: f.fx, id: id}, nil
}

func (f fakeSpaces) GetSpace(ctx context.Context, id string) (nodespace.NodeSpace, error) {
	if !f.fx.isOpen(id) {
		f.fx.mu.Lock()
		f.fx.loaded[id]++
		f.fx.mu.Unlock()
	}
	if err := f.fx.onLoad(ctx, id); err != nil {
		return nil, err
	}
	return fakeSpace{fx: f.fx, id: id}, nil
}

type fakeSpace struct {
	nodespace.NodeSpace
	fx *reconcilerFixture
	id string
}

func (f fakeSpace) SyncHeads(ctx context.Context) error {
	f.fx.mu.Lock()
	f.fx.synced++
	f.fx.mu.Unlock()
	return f.fx.onSync(ctx, f.id)
}

// fakePeer answers head sync requests for the whole space
type fakePeer struct {
	peer.Peer
	closed atomic.Bool
	mu     sync.Mutex
	// head is that of the spaces that have none in heads
	head      string
	heads     map[string]string
	err       error
	compared  int
	onCompare func(spaceId string)
}

func (p *fakePeer) Id() string     { return testPeer }
func (p *fakePeer) IsClosed() bool { return p.closed.Load() }

func (p *fakePeer) DoDrpc(_ context.Context, do func(conn drpc.Conn) error) error {
	return do(fakeConn{fakePeer: p})
}

type secondFakePeer struct{ *fakePeer }

func (p secondFakePeer) Id() string { return secondPeer }

type fakeConn struct {
	drpc.Conn
	*fakePeer
}

func (p fakeConn) Close() error { return nil }

func (p fakeConn) Invoke(_ context.Context, _ string, _ drpc.Encoding, in, out drpc.Message) error {
	req := in.(*spacesyncproto.HeadSyncRequest)
	// a real peer answers only the whole range without elements from memory
	if len(req.Ranges) != 1 || req.Ranges[0].From != 0 || req.Ranges[0].To != math.MaxUint64 || req.Ranges[0].Elements ||
		req.DiffType != spacesyncproto.DiffType_V3 {
		return spacesyncproto.ErrUnexpected
	}
	p.mu.Lock()
	p.compared++
	p.mu.Unlock()
	if p.onCompare != nil {
		p.onCompare(req.SpaceId)
	}
	if p.err != nil {
		return p.err
	}
	p.mu.Lock()
	head, ok := p.heads[req.SpaceId]
	if !ok {
		head = p.head
	}
	p.mu.Unlock()
	if head == "" {
		return spacesyncproto.ErrSpaceMissing
	}
	hash, err := hex.DecodeString(head)
	if err != nil {
		return err
	}
	out.(*spacesyncproto.HeadSyncResponse).Results = []*spacesyncproto.HeadSyncResult{{Hash: hash}}
	return nil
}
