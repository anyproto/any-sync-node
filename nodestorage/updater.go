package nodestorage

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cheggaaa/mb/v3"
)

// maxWaitingSynced is how many synced updates wait for the next change.
const maxWaitingSynced = 1000

type SpaceUpdate struct {
	SpaceId string
	NewHash string
	Updated time.Time
	// Synced means that a power loss can't take NewHash from the store anymore. Such an
	// update writes no hash: it only tells the index that the one it has is synced, if
	// it is still the same.
	Synced bool
}

type spaceUpdater struct {
	updateFunc func(update []SpaceUpdate)
	batcher    *mb.MB[SpaceUpdate]
	done       chan struct{}
	mu         sync.Mutex
	synced     []SpaceUpdate
}

func newSpaceUpdater(update func(updates []SpaceUpdate)) *spaceUpdater {
	return &spaceUpdater{
		batcher:    mb.New[SpaceUpdate](0),
		updateFunc: update,
		done:       make(chan struct{}),
	}
}

func (hu *spaceUpdater) Add(update SpaceUpdate) error {
	return hu.batcher.Add(context.Background(), update)
}

// AddSynced adds an update that goes with the next batch or with Close, so that it
// needs no commit of its own, unless many wait. If it gets lost, the next start checks
// one store more.
func (hu *spaceUpdater) AddSynced(update SpaceUpdate) {
	hu.mu.Lock()
	defer hu.mu.Unlock()
	if len(hu.synced) < maxWaitingSynced {
		hu.synced = append(hu.synced, update)
		return
	}
	// this wakes the updater, which takes the waiting ones too. They can't go this way:
	// one of them could come after a later hash of its space
	_ = hu.batcher.Add(context.Background(), update)
}

func (hu *spaceUpdater) takeSynced() (updates []SpaceUpdate) {
	hu.mu.Lock()
	defer hu.mu.Unlock()
	updates, hu.synced = hu.synced, nil
	return updates
}

func (hu *spaceUpdater) Run() {
	go hu.process()
}

func (hu *spaceUpdater) process() {
	defer close(hu.done)
	for {
		msgs, err := hu.batcher.Wait(context.Background())
		msgs = append(msgs, hu.takeSynced()...)
		if len(msgs) > 0 {
			hu.updateFunc(removeDuplicatedUpdates(msgs))
		}
		if err != nil {
			return
		}
	}
}

func (hu *spaceUpdater) Close() error {
	_ = hu.batcher.Close()
	<-hu.done
	return nil
}

func removeDuplicatedUpdates(updates []SpaceUpdate) []SpaceUpdate {
	if len(updates) == 1 {
		return updates
	}
	slices.SortFunc(updates, func(a, b SpaceUpdate) int {
		cmp := strings.Compare(a.SpaceId, b.SpaceId)
		if cmp != 0 {
			return cmp
		}
		return a.Updated.Compare(b.Updated)
	})
	result := updates[:0]
	for _, update := range updates {
		// a synced update writes no hash, so it replaces only another synced one
		for n := len(result) - 1; n >= 0 && result[n].SpaceId == update.SpaceId && (!update.Synced || result[n].Synced); n-- {
			result = result[:n]
		}
		result = append(result, update)
	}
	return result
}
