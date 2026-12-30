package nodestorage

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSpaceUpdater(t *testing.T) {
	var processedUpdates []SpaceUpdate
	var mu sync.Mutex
	updateFunc := func(updates []SpaceUpdate) {
		mu.Lock()
		defer mu.Unlock()
		processedUpdates = append(processedUpdates, updates...)
	}
	updater := newSpaceUpdater(updateFunc)
	now := time.Now()
	updates := []SpaceUpdate{
		{SpaceId: "space1", NewHash: "new1", Updated: now.Add(-2 * time.Hour)},
		{SpaceId: "space1", NewHash: "new2", Updated: now.Add(-1 * time.Hour)},
		{SpaceId: "space1", NewHash: "new3", Updated: now},

		{SpaceId: "space2", NewHash: "new1", Updated: now.Add(-1 * time.Hour)},
		{SpaceId: "space2", NewHash: "new2", Updated: now},

		{SpaceId: "space3", NewHash: "new1", Updated: now},
	}
	for _, update := range updates {
		err := updater.Add(update)
		require.NoError(t, err, "Failed to add update")
	}
	updater.Run()
	err := updater.Close()
	require.NoError(t, err, "Failed to close updater")
	mu.Lock()
	defer mu.Unlock()
	assert.Len(t, processedUpdates, 3, "Should have exactly 3 updates")
	spaceUpdates := make(map[string]SpaceUpdate)
	for _, update := range processedUpdates {
		spaceUpdates[update.SpaceId] = update
	}
	update, exists := spaceUpdates["space1"]
	require.True(t, exists, "Missing update for space1")
	require.Equal(t, "new3", update.NewHash, "For space1, should have the latest update")

	update, exists = spaceUpdates["space2"]
	require.True(t, exists, "Missing update for space2")
	require.Equal(t, "new2", update.NewHash, "For space2, should have the latest update")

	update, exists = spaceUpdates["space3"]
	require.True(t, exists, "Missing update for space3")
	require.Equal(t, "new1", update.NewHash, "For space3, should have the latest update")
}

func TestSpaceUpdater_synced(t *testing.T) {
	t.Run("order", func(t *testing.T) {
		now := time.Now()
		hash := func(spaceId, hash string, after time.Duration) SpaceUpdate {
			return SpaceUpdate{SpaceId: spaceId, NewHash: hash, Updated: now.Add(after)}
		}
		synced := func(spaceId, hash string, after time.Duration) SpaceUpdate {
			return SpaceUpdate{SpaceId: spaceId, NewHash: hash, Updated: now.Add(after), Synced: true}
		}
		assert.Equal(t, []SpaceUpdate{
			hash("a", "A2", 1), synced("a", "A2", 2),
			// the last hash replaces the first, and the synced one is out of date
			hash("b", "B2", 2),
			synced("c", "C1", 1),
		}, removeDuplicatedUpdates([]SpaceUpdate{
			synced("a", "A2", 2), hash("a", "A2", 1), hash("a", "A1", 0),
			hash("b", "B2", 2), synced("b", "B1", 1), hash("b", "B1", 0),
			synced("c", "C1", 0), synced("c", "C1", 1),
		}))
	})
	t.Run("many don't wait for a change", func(t *testing.T) {
		batches := make(chan []SpaceUpdate, 10)
		updater := newSpaceUpdater(func(updates []SpaceUpdate) { batches <- updates })
		updater.Run()
		for i := range maxWaitingSynced + 1 {
			require.Empty(t, batches)
			updater.AddSynced(SpaceUpdate{SpaceId: strconv.Itoa(i), Synced: true})
		}
		require.Eventually(t, func() bool { return len(batches) == 1 }, 5*time.Second, time.Millisecond)
		assert.Len(t, <-batches, maxWaitingSynced+1)
		require.NoError(t, updater.Close())
		// nobody takes them anymore
		for range 2*maxWaitingSynced + 1 {
			updater.AddSynced(SpaceUpdate{SpaceId: "a", Synced: true})
		}
		assert.Len(t, updater.synced, maxWaitingSynced)
		assert.Empty(t, batches)
	})
	t.Run("needs no batch of its own", func(t *testing.T) {
		batches := make(chan []SpaceUpdate, 10)
		updater := newSpaceUpdater(func(updates []SpaceUpdate) { batches <- updates })
		updater.Run()
		synced := SpaceUpdate{SpaceId: "a", NewHash: "A", Synced: true}
		updater.AddSynced(synced)
		select {
		case batch := <-batches:
			t.Fatal("a batch for", batch)
		case <-time.After(50 * time.Millisecond):
		}
		change := SpaceUpdate{SpaceId: "b", NewHash: "B"}
		require.NoError(t, updater.Add(change))
		require.Eventually(t, func() bool { return len(batches) == 1 }, 5*time.Second, time.Millisecond)
		assert.Equal(t, []SpaceUpdate{synced, change}, <-batches)
		updater.AddSynced(synced)
		require.NoError(t, updater.Close())
		require.Len(t, batches, 1)
		assert.Equal(t, []SpaceUpdate{synced}, <-batches)
	})
}
