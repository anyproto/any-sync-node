package nodestorage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store"
	"github.com/anyproto/any-store/anyenc"
	"github.com/anyproto/any-store/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIndexStorage_UpdateLastAccess(t *testing.T) {
	tempDir := t.TempDir()
	fx, err := createTestIndexStorage(ctx, tempDir)
	require.NoError(t, err)
	defer fx.Close()

	require.NoError(t, fx.UpdateLastAccess(ctx, "space1"))
	require.NoError(t, fx.UpdateLastAccess(ctx, "space1"))

	require.NoError(t, fx.UpdateHash(ctx, SpaceUpdate{
		SpaceId: "space2",
		NewHash: "new",
		Updated: time.Now(),
	}))
	require.NoError(t, fx.UpdateLastAccess(ctx, "space2"))
	time.Sleep(time.Second)
	require.NoError(t, fx.ReadHashes(ctx, func(update SpaceUpdate) (bool, error) {
		assert.True(t, update.Updated.Before(time.Now()))
		assert.True(t, update.SpaceId == "space1" || update.SpaceId == "space2")
		if update.SpaceId == "space2" {
			assert.Equal(t, "new", update.NewHash)
		}
		return true, nil
	}))
}

func TestIndexStorage_FindOldestInactiveSpace(t *testing.T) {
	t.Parallel()

	t.Run("returns oldest Ok space before cutoff", func(t *testing.T) {
		tempDir := t.TempDir()
		fx, err := createTestIndexStorage(ctx, tempDir)
		require.NoError(t, err)
		defer fx.Close()

		now := time.Now()

		// candidates (all default to status=Ok)
		require.NoError(t, fx.UpdateHash(ctx, SpaceUpdate{SpaceId: "s_new", Updated: now.Add(-2 * time.Hour)}))    // too new
		require.NoError(t, fx.UpdateHash(ctx, SpaceUpdate{SpaceId: "s_old", Updated: now.Add(-48 * time.Hour)}))   // valid candidate
		require.NoError(t, fx.UpdateHash(ctx, SpaceUpdate{SpaceId: "s_older", Updated: now.Add(-72 * time.Hour)})) // oldest candidate

		// this one is old but not Ok — should be ignored
		require.NoError(t, fx.UpdateHash(ctx, SpaceUpdate{SpaceId: "s_arch", Updated: now.Add(-96 * time.Hour)}))
		require.NoError(t, fx.SetSpaceStatus(ctx, "s_arch", SpaceStatusArchived, ""))

		spaceId, err := fx.FindOldestInactiveSpace(ctx, 24*time.Hour, 0)
		require.NoError(t, err)
		assert.Equal(t, "s_older", spaceId)
	})

	t.Run("no matches -> ErrDocNotFound", func(t *testing.T) {
		tempDir := t.TempDir()
		fx, err := createTestIndexStorage(ctx, tempDir)
		require.NoError(t, err)
		defer fx.Close()

		now := time.Now()
		// all spaces are too recent
		require.NoError(t, fx.UpdateHash(ctx, SpaceUpdate{SpaceId: "s1", Updated: now.Add(-30 * time.Minute)}))
		require.NoError(t, fx.UpdateHash(ctx, SpaceUpdate{SpaceId: "s2", Updated: now.Add(-45 * time.Minute)}))

		_, err = fx.FindOldestInactiveSpace(ctx, time.Hour, 0)
		require.Error(t, err)
		assert.ErrorIs(t, err, anystore.ErrDocNotFound)
	})
}

func Test_migrateToSingleCollection(t *testing.T) {
	tempDir := t.TempDir()
	data, err := os.ReadFile("./testdata/index_store_v1.db")
	require.NoError(t, err)
	anyStorePath := filepath.Join(tempDir, "index_store_v1.db")
	require.NoError(t, os.WriteFile(anyStorePath, data, 0644))
	db, err := anystore.Open(ctx, anyStorePath, anyStoreConfig(defaultAnyStoreSynchronous))
	require.NoError(t, err)
	defer db.Close()

	require.NoError(t, migrateToSingleCollection(ctx, db))

	collNames, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	assert.NotContains(t, collNames, "hashesIndex")
	assert.NotContains(t, collNames, "deletionIndex")
	assert.Contains(t, collNames, spaceCollName)
	assert.Contains(t, collNames, settingsCollName)
}

func TestIndexStorage_NoLegacyOldHash(t *testing.T) {
	tempDir := t.TempDir()
	fx, err := createTestIndexStorage(ctx, tempDir)
	require.NoError(t, err)
	defer fx.Close()
	coll := fx.(*indexStorage).spaceColl

	// legacy doc carries "oh" written by an older version
	_, err = coll.UpsertId(ctx, "legacy", query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (*anyenc.Value, bool, error) {
		v.Set(oldHashKey, a.NewString("old"))
		return v, true, nil
	}))
	require.NoError(t, err)

	require.NoError(t, fx.UpdateHash(ctx, SpaceUpdate{SpaceId: "legacy", NewHash: "new"}))
	require.NoError(t, fx.UpdateHash(ctx, SpaceUpdate{SpaceId: "fresh", NewHash: "new"}))
	require.NoError(t, fx.SetSpaceStatus(ctx, "removed", SpaceStatusRemove, ""))

	for _, id := range []string{"legacy", "fresh", "removed"} {
		doc, err := coll.FindId(ctx, id)
		require.NoError(t, err)
		assert.Nil(t, doc.Value().Get(oldHashKey), id)
	}
}

func TestIndexStorage_MarkArchived(t *testing.T) {
	tempDir := t.TempDir()
	fx, err := createTestIndexStorage(ctx, tempDir)
	require.NoError(t, err)
	defer fx.Close()

	require.NoError(t, fx.SetSpaceStatus(ctx, "space1", SpaceStatusOk, ""))
	require.NoError(t, fx.MarkArchived(ctx, "space1", 1, 2))
	status, err := fx.SpaceStatus(ctx, "space1")
	require.NoError(t, err)
	assert.Equal(t, SpaceStatusArchived, status)
}

func TestIndexStorage_SpaceStatusEntry(t *testing.T) {
	t.Run("not found", func(t *testing.T) {
		tempDir := t.TempDir()
		fx, err := createTestIndexStorage(ctx, tempDir)
		require.NoError(t, err)
		defer fx.Close()

		_, err = fx.(*indexStorage).SpaceStatusEntry(ctx, "nonexistent")
		require.ErrorIs(t, err, anystore.ErrDocNotFound)
	})

	t.Run("existing entry", func(t *testing.T) {
		tempDir := t.TempDir()
		fx, err := createTestIndexStorage(ctx, tempDir)
		require.NoError(t, err)
		defer fx.Close()

		require.NoError(t, fx.SetSpaceStatus(ctx, "space1", SpaceStatusOk, ""))
		require.NoError(t, fx.UpdateHash(ctx, SpaceUpdate{
			SpaceId: "space1",
			NewHash: "new",
		}))
		require.NoError(t, fx.MarkArchived(ctx, "space1", 100, 200))

		entry, err := fx.(*indexStorage).SpaceStatusEntry(ctx, "space1")
		require.NoError(t, err)
		assert.Equal(t, "space1", entry.SpaceId)
		assert.Equal(t, SpaceStatusArchived, entry.Status)
		assert.Equal(t, "new", entry.NewHash)
		assert.Equal(t, int64(100), entry.ArchiveSizeCompressed)
		assert.Equal(t, int64(200), entry.ArchiveSizeUncompressed)
		assert.False(t, entry.LastAccess.IsZero())
	})

	t.Run("error status", func(t *testing.T) {
		tempDir := t.TempDir()
		fx, err := createTestIndexStorage(ctx, tempDir)
		require.NoError(t, err)
		defer fx.Close()

		require.NoError(t, fx.SetSpaceStatus(ctx, "space1", SpaceStatusOk, ""))
		require.NoError(t, fx.MarkError(ctx, "space1", "some error"))

		entry, err := fx.(*indexStorage).SpaceStatusEntry(ctx, "space1")
		require.NoError(t, err)
		assert.Equal(t, SpaceStatusError, entry.Status)
		assert.Equal(t, "some error", entry.Error)
	})
}

func TestIndexStorage_MarkError(t *testing.T) {
	tempDir := t.TempDir()
	fx, err := createTestIndexStorage(ctx, tempDir)
	require.NoError(t, err)
	defer fx.Close()

	require.NoError(t, fx.SetSpaceStatus(ctx, "space1", SpaceStatusOk, ""))
	require.NoError(t, fx.MarkError(ctx, "space1", "error"))
	status, err := fx.SpaceStatus(ctx, "space1")
	require.NoError(t, err)
	assert.Equal(t, SpaceStatusError, status)
}

func TestIndexStorage_Unindex(t *testing.T) {
	fx, err := createTestIndexStorage(ctx, t.TempDir())
	require.NoError(t, err)
	defer fx.Close()
	hashes := func() (res map[string]string) {
		res = map[string]string{}
		require.NoError(t, fx.ReadHashes(ctx, func(update SpaceUpdate) (bool, error) {
			res[update.SpaceId] = update.NewHash
			return true, nil
		}))
		return
	}

	require.NoError(t, fx.Unindex(ctx, "unknown"))
	require.NoError(t, fx.UpdateHash(ctx, SpaceUpdate{SpaceId: "space1", NewHash: "hash"}))
	require.NoError(t, fx.Unindex(ctx, "space1"))
	assert.Empty(t, hashes())
	// a new copy must not be refused, nor taken for the lost store
	entry, err := fx.SpaceStatusEntry(ctx, "space1")
	require.NoError(t, err)
	assert.Equal(t, SpaceStatusOk, entry.Status)
	assert.True(t, entry.Unindexed)
	assert.Empty(t, entry.NewHash)

	require.NoError(t, fx.UpdateHash(ctx, SpaceUpdate{SpaceId: "space1", NewHash: "newHash"}))
	assert.Equal(t, map[string]string{"space1": "newHash"}, hashes())
	entry, err = fx.SpaceStatusEntry(ctx, "space1")
	require.NoError(t, err)
	assert.False(t, entry.Unindexed)

	for _, other := range []SpaceStatus{SpaceStatusRemove, SpaceStatusRemovePrepare, SpaceStatusArchived, SpaceStatusError} {
		require.NoError(t, fx.SetSpaceStatus(ctx, "space1", other, ""))
		require.Error(t, fx.Unindex(ctx, "space1"))
		require.Error(t, fx.DeleteSpaceEntry(ctx, "space1"))
		status, err := fx.SpaceStatus(ctx, "space1")
		require.NoError(t, err)
		assert.Equal(t, other, status)
	}
	require.NoError(t, fx.SetSpaceStatus(ctx, "space1", SpaceStatusOk, ""))
	require.NoError(t, fx.DeleteSpaceEntry(ctx, "space1"))
	_, err = fx.SpaceStatusEntry(ctx, "space1")
	require.ErrorIs(t, err, anystore.ErrDocNotFound)
	require.NoError(t, fx.DeleteSpaceEntry(ctx, "space1"))
}

func createTestIndexStorage(ctx context.Context, tempDir string) (IndexStorage, error) {
	dbPath := filepath.Join(tempDir, "test_index")
	err := os.MkdirAll(dbPath, 0755)
	if err != nil {
		return nil, err
	}
	return OpenIndexStorage(ctx, dbPath)
}

func TestIndexStorage_ReplaceStatus(t *testing.T) {
	index, err := createTestIndexStorage(ctx, t.TempDir())
	require.NoError(t, err)
	defer index.Close()
	for _, current := range []SpaceStatus{SpaceStatusOk, SpaceStatusArchived, SpaceStatusRemove, SpaceStatusRemovePrepare} {
		for _, from := range []SpaceStatus{SpaceStatusOk, SpaceStatusArchived} {
			spaceId := fmt.Sprintf("space%d%d", current, from)
			require.NoError(t, index.SetSpaceStatus(ctx, spaceId, current, ""))
			ok, err := index.ReplaceStatus(ctx, spaceId, SpaceStatusMoved, from)
			require.NoError(t, err)
			require.Equal(t, current == from, ok)
			want := current
			if ok {
				want = SpaceStatusMoved
			}
			status, err := index.SpaceStatus(ctx, spaceId)
			require.NoError(t, err)
			require.Equal(t, want, status)
		}
	}
	// neither an entry without a status nor a missing one counts as Ok
	require.NoError(t, index.UpdateHash(ctx, SpaceUpdate{SpaceId: "unindexed", NewHash: "hash"}))
	require.NoError(t, index.Unindex(ctx, "unindexed"))
	for _, spaceId := range []string{"unindexed", "unknown"} {
		_, before := index.SpaceStatusEntry(ctx, spaceId)
		ok, err := index.ReplaceStatus(ctx, spaceId, SpaceStatusMoved, SpaceStatusOk)
		require.NoError(t, err)
		require.False(t, ok)
		_, after := index.SpaceStatusEntry(ctx, spaceId)
		require.Equal(t, before, after, "no entry is added")
		ok, err = index.ReplaceStatus(ctx, spaceId, SpaceStatusMoved, SpaceStatusOk, SpaceStatusUnindexed)
		require.NoError(t, err)
		require.True(t, ok)
		status, err := index.SpaceStatus(ctx, spaceId)
		require.NoError(t, err)
		require.Equal(t, SpaceStatusMoved, status)
	}
	// one of several
	require.NoError(t, index.SetSpaceStatus(ctx, "failed", SpaceStatusError, ""))
	ok, err := index.ReplaceStatus(ctx, "failed", SpaceStatusMoved, SpaceStatusOk, SpaceStatusError)
	require.NoError(t, err)
	require.True(t, ok)
	status, err := index.SpaceStatus(ctx, "failed")
	require.NoError(t, err)
	require.Equal(t, SpaceStatusMoved, status)
}

func TestIndexStorage_RecentSpaces(t *testing.T) {
	fx, err := createTestIndexStorage(ctx, t.TempDir())
	require.NoError(t, err)
	defer fx.Close()
	ids, err := fx.RecentSpaces(ctx, time.Minute, 10)
	require.NoError(t, err)
	assert.Empty(t, ids)

	lastUse := time.Now().Add(-time.Hour)
	for id, before := range map[string]time.Duration{
		"last":          0,
		"in window":     time.Minute,
		"before window": time.Minute + time.Second,
		"archived":      0,
	} {
		require.NoError(t, fx.UpdateHash(ctx, SpaceUpdate{SpaceId: id, NewHash: "hash", Updated: lastUse.Add(-before)}))
	}
	require.NoError(t, fx.MarkArchived(ctx, "archived", 1, 1))
	ids, err = fx.RecentSpaces(ctx, time.Minute, 10)
	require.NoError(t, err)
	assert.Equal(t, []string{"last", "in window"}, ids)
	ids, err = fx.RecentSpaces(ctx, time.Minute, 1)
	require.NoError(t, err)
	assert.Equal(t, []string{"last"}, ids)

	// a node can hold millions of spaces: the query must neither read nor sort all of them
	explain, err := fx.(*indexStorage).latestSpaces(10).Explain(ctx)
	require.NoError(t, err)
	plan := strings.Join(explain.SqliteExplain, "\n")
	assert.Contains(t, plan, "SEARCH")
	assert.Contains(t, plan, "USING INDEX")
	assert.NotContains(t, plan, "SCAN")
	assert.NotContains(t, plan, "TEMP B-TREE")
	t.Log(plan)
}
