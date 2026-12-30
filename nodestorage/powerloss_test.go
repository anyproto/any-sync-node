package nodestorage

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store"
	"github.com/anyproto/any-store/anyenc"
	"github.com/anyproto/go-sqlite"
	"github.com/anyproto/go-sqlite/sqlitex"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type storeFiles map[string][]byte

// copyStore returns the files of a store as they are now, open or not.
func copyStore(t *testing.T, ss *storageService, spaceId string) (files storeFiles) {
	t.Helper()
	files = storeFiles{}
	for _, name := range []string{"store.db", "store.db-wal"} {
		data, err := os.ReadFile(filepath.Join(ss.StoreDir(spaceId), name))
		if err == nil {
			files[name] = data
		}
	}
	require.NotEmpty(t, files["store.db"])
	return files
}

// losePower puts back the files that a store had at an earlier moment. The index
// keeps all it has.
func losePower(t *testing.T, ss *storageService, spaceId string, files storeFiles) {
	t.Helper()
	require.NoError(t, os.RemoveAll(ss.StoreDir(spaceId)))
	require.NoError(t, os.MkdirAll(ss.StoreDir(spaceId), 0o755))
	for name, data := range files {
		require.NoError(t, os.WriteFile(filepath.Join(ss.StoreDir(spaceId), name), data, 0o644))
	}
}

// setHash changes the hash of a space as any-sync does; the updater writes it into the index.
func setHash(t *testing.T, ss *storageService, spaceId, hash string) {
	t.Helper()
	store, err := ss.SpaceStorage(ctx, spaceId)
	require.NoError(t, err)
	require.NoError(t, store.StateStorage().SetHash(ctx, hash))
	require.NoError(t, store.Close(ctx))
	require.Eventually(t, func() bool {
		hashes := indexedHashes(t, ss, spaceId)
		return len(hashes) == 1 && hashes[0] == hash
	}, 10*time.Second, time.Millisecond)
}

func TestStorageService_Run_powerLoss(t *testing.T) {
	for _, tc := range []struct {
		name string
		// closed: the store is closed after the change, so it has no log
		closed bool
		// hash that the disk has in the end, "" for a store that never got one
		onDisk string
	}{
		{name: "an open store lost its last commits", onDisk: "A"},
		{name: "a new store lost its first hash", onDisk: ""},
		{name: "nothing is lost", onDisk: "B"},
		{name: "nothing is lost from a closed store", closed: true, onDisk: "B"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ss := newStorageServiceWithDir(t, dir)
			store, err := ss.CreateSpaceStorage(ctx, NewStorageCreatePayload(t))
			require.NoError(t, err)
			spaceId := store.Id()
			require.NoError(t, store.Close(ctx))
			files := map[string]storeFiles{"": copyStore(t, ss, spaceId)}
			for _, hash := range []string{"A", "B"} {
				setHash(t, ss, spaceId, hash)
				if tc.closed {
					require.NoError(t, ss.ForceRemove(spaceId))
				}
				files[hash] = copyStore(t, ss, spaceId)
			}
			require.NoError(t, ss.Close(ctx))
			losePower(t, ss, spaceId, files[tc.onDisk])

			ss = newStorageServiceWithDir(t, dir)
			assert.Equal(t, []string{tc.onDisk}, indexedHashes(t, ss, spaceId))
			require.NoError(t, ss.Close(ctx))
		})
	}
}

// The first start after a crash or an ordinary stop reads data that may only be in
// the page cache. The power loss after it is the one that takes the data.
func TestStorageService_Run_powerLossAfterRestart(t *testing.T) {
	dir := t.TempDir()
	ss := newStorageServiceWithDir(t, dir)
	spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "A")
	files := copyStore(t, ss, spaceId)
	setHash(t, ss, spaceId, "B")
	require.NoError(t, ss.Close(ctx))
	// new files, because the stopped service still has the old ones open
	losePower(t, ss, spaceId, copyStore(t, ss, spaceId))
	for range 3 {
		ss = newStorageServiceWithDir(t, dir)
		require.Equal(t, []string{"B"}, indexedHashes(t, ss, spaceId))
		require.NoError(t, ss.Close(ctx))
	}
	losePower(t, ss, spaceId, files)
	ss = newStorageServiceWithDir(t, dir)
	assert.Equal(t, []string{"A"}, indexedHashes(t, ss, spaceId))
	require.NoError(t, ss.Close(ctx))
}

// moment is what the disk could have of a store and of the index at some point.
type moment struct {
	name         string
	index, store storeFiles
	version      int
	// synced is the last moment before this one at which all of the store was synced
	synced int
}

// A disk may report that data is written and lose it, but it keeps the order of the
// syncs: with an index commit it also has each store sync before it. A store can have
// any of its later commits too, because the kernel writes them back on its own.
func TestStorageService_Run_everyPowerLoss(t *testing.T) {
	dir := t.TempDir()
	ss := newStorageServiceWithDir(t, dir)
	spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "0")
	var (
		moments         []moment
		version, synced int
	)
	for _, step := range []string{
		"create", "change", "close", "change", "change", "restart", "change", "restart", "restart", "close",
		"restart", "open", "restart", "open", "close", "change", "close", "change",
	} {
		switch step {
		case "change":
			version++
			setHash(t, ss, spaceId, strconv.Itoa(version))
		case "open":
			store, err := ss.SpaceStorage(ctx, spaceId)
			require.NoError(t, err)
			require.NoError(t, store.Close(ctx))
		case "close":
			_, err := ss.SpaceStorage(ctx, spaceId)
			require.NoError(t, err)
			require.NoError(t, ss.ForceRemove(spaceId))
			synced = len(moments)
		case "restart":
			require.NoError(t, ss.Close(ctx))
			// new files, because the stopped service still has the old ones open
			losePower(t, ss, spaceId, copyStore(t, ss, spaceId))
			ss = newStorageServiceWithDir(t, dir)
			require.Equal(t, []string{strconv.Itoa(version)}, indexedHashes(t, ss, spaceId))
		}
		moments = append(moments, moment{step, copyStore(t, ss, IndexStorageName), copyStore(t, ss, spaceId), version, synced})
	}
	require.NoError(t, ss.Close(ctx))

	start := func(index, store storeFiles) (hash int, indexAfter storeFiles) {
		dir := t.TempDir()
		ss := &storageService{rootPath: filepath.Join(dir, "new")}
		losePower(t, ss, spaceId, store)
		losePower(t, ss, IndexStorageName, index)
		ss = newStorageServiceWithDir(t, dir)
		hashes := indexedHashes(t, ss, spaceId)
		require.Len(t, hashes, 1)
		hash, err := strconv.Atoi(hashes[0])
		require.NoError(t, err)
		require.NoError(t, ss.Close(ctx))
		require.NoError(t, ss.cache.Close())
		return hash, copyStore(t, ss, IndexStorageName)
	}
	for i, index := range moments {
		for j := index.synced; j < len(moments); j++ {
			store := moments[j]
			hash, indexAfter := start(index.index, store.store)
			what := fmt.Sprintf("index of %d %s, store of %d %s", i, index.name, j, store.name)
			if j <= i {
				require.Equal(t, store.version, hash, what)
			} else {
				// the index lost its last commits: it may be behind until the next change
				require.LessOrEqual(t, hash, store.version, what)
			}
			// a second power loss takes what was not synced
			for k := max(store.synced, index.synced); k < j; k++ {
				hash, _ = start(indexAfter, moments[k].store)
				require.LessOrEqual(t, hash, moments[k].version, "%s, then store of %d %s", what, k, moments[k].name)
			}
		}
	}
}

// indexEntry returns the hash of the index, and whether the next start trusts it.
func indexEntry(t *testing.T, ss *storageService, spaceId string) (hash string, synced bool) {
	t.Helper()
	require.NoError(t, ss.IndexStorage().ReadHashes(ctx, func(update SpaceUpdate) (bool, error) {
		if update.SpaceId == spaceId {
			hash, synced = update.NewHash, update.Synced
		}
		return true, nil
	}))
	return hash, synced
}

// requireEntry waits until the updater has written what it has, with the change of
// another space, as it does in a running node.
func requireEntry(t *testing.T, ss *storageService, spaceId, hash string, synced bool) {
	t.Helper()
	other := time.Now().String()
	ss.onHashChange("other", other)
	require.Eventually(t, func() bool {
		indexed, _ := indexEntry(t, ss, "other")
		return indexed == other
	}, 10*time.Second, time.Millisecond)
	indexed, isSynced := indexEntry(t, ss, spaceId)
	require.Equal(t, hash, indexed)
	require.Equal(t, synced, isSynced)
}

func TestStorageService_unsyncedHash(t *testing.T) {
	// checkStores does what a start does with the index
	checkStores := func(ss *storageService) error {
		unsynced := map[string]SpaceUpdate{}
		err := ss.IndexStorage().ReadHashes(ctx, func(update SpaceUpdate) (bool, error) {
			if !update.Synced {
				unsynced[update.SpaceId] = update
			}
			return true, nil
		})
		require.NoError(t, err)
		return ss.checkStores(ctx, unsynced)
	}
	t.Run("the cache closes the store", func(t *testing.T) {
		ss := newStorageServiceWithDir(t, t.TempDir())
		defer ss.Close(ctx)
		spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "A")
		for _, hash := range []string{"B", "C"} {
			store, err := ss.SpaceStorage(ctx, spaceId)
			require.NoError(t, err)
			require.NoError(t, store.StateStorage().SetHash(ctx, hash))
			require.NoError(t, store.Close(ctx))
			requireEntry(t, ss, spaceId, hash, false)
			closed, err := ss.cache.TryRemove(spaceId)
			require.NoError(t, err)
			require.True(t, closed)
			requireEntry(t, ss, spaceId, hash, true)
		}
		// an open without a change
		store, err := ss.SpaceStorage(ctx, spaceId)
		require.NoError(t, err)
		requireEntry(t, ss, spaceId, "C", true)
		require.NoError(t, store.Close(ctx))
	})
	t.Run("the store closes while its hash waits in the updater", func(t *testing.T) {
		ss := newStorageServiceWithDir(t, t.TempDir())
		defer ss.Close(ctx)
		spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "A")
		busy, released := make(chan struct{}, 10), make(chan struct{})
		release := sync.OnceFunc(func() { close(released) })
		// the close of the service waits for the updater
		defer release()
		ss.OnWriteHash(func(context.Context, string, string) {
			busy <- struct{}{}
			<-released
		})
		ss.onHashChange("first", "1")
		require.Eventually(t, func() bool { return len(busy) > 0 }, 10*time.Second, time.Millisecond)
		store, err := ss.SpaceStorage(ctx, spaceId)
		require.NoError(t, err)
		require.NoError(t, store.StateStorage().SetHash(ctx, "B"))
		require.NoError(t, store.Close(ctx))
		require.NoError(t, ss.ForceRemove(spaceId))
		release()
		requireEntry(t, ss, spaceId, "B", true)
	})
	t.Run("the close of a store isn't a change", func(t *testing.T) {
		ss := newStorageServiceWithDir(t, t.TempDir())
		defer ss.Close(ctx)
		spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "A")
		var changed []string
		ss.OnWriteHash(func(_ context.Context, spaceId, _ string) { changed = append(changed, spaceId) })
		ss.OnSpaceChange(func(spaceId string) { changed = append(changed, spaceId) })
		require.NoError(t, ss.ForceRemove(spaceId))
		requireEntry(t, ss, spaceId, "A", true)
		require.NoError(t, ss.Close(ctx))
		assert.Equal(t, []string{"other", "other"}, changed)
	})
	t.Run("a stop writes what the closed stores have synced", func(t *testing.T) {
		dir := t.TempDir()
		ss := newStorageServiceWithDir(t, dir)
		spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "A")
		require.NoError(t, ss.ForceRemove(spaceId))
		require.NoError(t, ss.Close(ctx))
		index, err := OpenIndexStorage(ctx, ss.rootPath)
		require.NoError(t, err)
		defer index.Close()
		_, synced := indexEntry(t, &storageService{indexStorage: index}, spaceId)
		require.True(t, synced)
	})
	t.Run("a store that keeps its log", func(t *testing.T) {
		dir := t.TempDir()
		ss := newStorageServiceWithDir(t, dir)
		spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "A")
		// SQLite doesn't delete the log while somebody else uses the db
		reader, err := sqlite.OpenConn(ss.dbPath(spaceId), sqlite.OpenReadOnly)
		require.NoError(t, err)
		require.NoError(t, sqlitex.ExecuteTransient(reader, "BEGIN", nil))
		require.NoError(t, sqlitex.ExecuteTransient(reader, "SELECT count(*) FROM sqlite_master", nil))
		require.NoError(t, ss.ForceRemove(spaceId))
		require.FileExists(t, ss.dbPath(spaceId)+"-wal")
		requireEntry(t, ss, spaceId, "A", false)
		files := copyStore(t, ss, spaceId)
		require.NoError(t, reader.Close())
		// each start reads the hash of such a store and changes nothing in it
		for range 2 {
			require.NoError(t, ss.Close(ctx))
			losePower(t, ss, spaceId, files)
			ss = newStorageServiceWithDir(t, dir)
			requireEntry(t, ss, spaceId, "A", false)
			require.Equal(t, files, copyStore(t, ss, spaceId))
		}
		// the next change and close end it
		store, err := ss.SpaceStorage(ctx, spaceId)
		require.NoError(t, err)
		require.NoError(t, store.StateStorage().SetHash(ctx, "B"))
		require.NoError(t, store.Close(ctx))
		require.NoError(t, ss.ForceRemove(spaceId))
		requireEntry(t, ss, spaceId, "B", true)
		require.NoError(t, ss.Close(ctx))
	})
	t.Run("a start syncs the mark of a store without a log and leaves no files", func(t *testing.T) {
		ss := newStorageServiceWithDir(t, t.TempDir())
		defer ss.Close(ctx)
		spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "A")
		require.NoError(t, ss.ForceRemove(spaceId))
		// the close must not be what removes the mark
		requireEntry(t, ss, spaceId, "A", true)
		lastUse := time.Unix(time.Now().Add(-time.Hour).Unix(), 0)
		require.NoError(t, ss.IndexStorage().UpdateHash(ctx, SpaceUpdate{SpaceId: spaceId, NewHash: "B", Updated: lastUse}))
		requireChecked := func() {
			require.NoError(t, checkStores(ss))
			hash, synced := indexEntry(t, ss, spaceId)
			require.Equal(t, "A", hash)
			require.True(t, synced)
			entry, err := ss.IndexStorage().SpaceStatusEntry(ctx, spaceId)
			require.NoError(t, err)
			require.Equal(t, lastUse, entry.LastAccess)
		}
		requireChecked()
		// the hash is right, only the mark is left
		require.NoError(t, ss.IndexStorage().UpdateHash(ctx, SpaceUpdate{SpaceId: spaceId, NewHash: "A", Updated: lastUse}))
		requireChecked()
		entries, err := os.ReadDir(ss.StoreDir(spaceId))
		require.NoError(t, err)
		require.Len(t, entries, 1)
	})
	t.Run("several stores that were not in use lately", func(t *testing.T) {
		dir := t.TempDir()
		ss := newStorageServiceWithDir(t, dir)
		var (
			lastUse = time.Now().Add(-2 * emptyStoreWindow)
			stores  = map[string]string{}
			create  = func(hash string) (spaceId string) {
				spaceId = CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), hash)
				update := SpaceUpdate{SpaceId: spaceId, NewHash: "lost " + hash, Updated: lastUse}
				require.NoError(t, ss.IndexStorage().UpdateHash(ctx, update))
				return spaceId
			}
		)
		for _, hash := range []string{"A", "B", "C"} {
			stores[hash] = create(hash)
			require.NoError(t, ss.ForceRemove(stores[hash]))
		}
		empty, large := create("empty"), create("large")
		CutPower(t, ss, empty)
		CutPower(t, ss, large)
		require.NoError(t, os.Truncate(ss.dbPath(large), 1<<20))
		// an open will find it
		damaged := create("damaged")
		require.NoError(t, ss.ForceRemove(damaged))
		require.NoError(t, os.WriteFile(ss.dbPath(damaged), bytes.Repeat([]byte("damaged "), 512), 0o644))
		require.NoError(t, ss.IndexStorage().UpdateHash(ctx, SpaceUpdate{SpaceId: "latest"}))
		require.NoError(t, ss.Close(ctx))

		ss = newStorageServiceWithDir(t, dir)
		defer ss.Close(ctx)
		for hash, spaceId := range stores {
			indexed, synced := indexEntry(t, ss, spaceId)
			assert.Equal(t, hash, indexed)
			assert.True(t, synced)
		}
		for _, spaceId := range []string{empty, large} {
			assert.Empty(t, indexedHashes(t, ss, spaceId))
			assert.NoDirExists(t, ss.StoreDir(spaceId))
		}
		assert.Len(t, quarantined(t, ss), 2)
		indexed, synced := indexEntry(t, ss, damaged)
		assert.Equal(t, "lost damaged", indexed)
		assert.False(t, synced)
		_, err := ss.SpaceStorage(ctx, damaged)
		assert.ErrorIs(t, err, ErrStoreDamaged)
		assert.Empty(t, indexedHashes(t, ss, damaged))
	})
	t.Run("the state of a store", func(t *testing.T) {
		const update = "UPDATE _state_docs SET data = :data"
		for name, tc := range map[string]struct {
			query, state, hash string
			synced             bool
		}{
			"of an old version": {update, `{"id":%q,"h":"old","oh":"other"}`, "old", true},
			"of a newer one":    {update, `{"id":%q,"nh":"new","h":"old"}`, "new", true},
			"without a hash":    {update, `{"id":%q}`, "", true},
			// any-sync can't open these, but nothing proves that they are damaged
			"unreadable":    {"UPDATE _state_docs SET data = x'ff'", "", "B", false},
			"no document":   {"UPDATE _state_docs SET id = x'00'", "", "B", false},
			"no such table": {"DROP TABLE _state_docs", "", "B", false},
		} {
			t.Run(name, func(t *testing.T) {
				ss := newStorageServiceWithDir(t, t.TempDir())
				defer ss.Close(ctx)
				spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "A")
				require.NoError(t, ss.ForceRemove(spaceId))
				require.NoError(t, ss.IndexStorage().UpdateHash(ctx, SpaceUpdate{SpaceId: spaceId, NewHash: "B"}))
				opts := &sqlitex.ExecOptions{}
				if tc.state != "" {
					state := anyenc.MustParseJson(fmt.Sprintf(tc.state, spaceId))
					opts.Named = map[string]any{":data": state.MarshalTo(nil)}
				}
				conn, err := sqlite.OpenConn(ss.dbPath(spaceId), sqlite.OpenReadWrite)
				require.NoError(t, err)
				require.NoError(t, sqlitex.ExecuteTransient(conn, tc.query, opts))
				require.NoError(t, conn.Close())
				require.NoError(t, checkStores(ss))
				hash, synced := indexEntry(t, ss, spaceId)
				assert.Equal(t, tc.hash, hash)
				assert.Equal(t, tc.synced, synced)
				assert.True(t, ss.SpaceExists(spaceId))
			})
		}
	})
	t.Run("a store that is moved away while it is open", func(t *testing.T) {
		ss := newStorageServiceWithDir(t, t.TempDir())
		defer ss.Close(ctx)
		spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "A")
		require.NoError(t, os.Rename(ss.StoreDir(spaceId), filepath.Join(t.TempDir(), "moved")))
		require.NoError(t, ss.ForceRemove(spaceId))
		requireEntry(t, ss, spaceId, "A", false)
	})
	t.Run("a store that can't be read is tried again", func(t *testing.T) {
		ss := newStorageServiceWithDir(t, t.TempDir())
		defer ss.Close(ctx)
		spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "A")
		require.NoError(t, ss.ForceRemove(spaceId))
		require.NoError(t, ss.IndexStorage().UpdateHash(ctx, SpaceUpdate{SpaceId: spaceId, NewHash: "B"}))
		require.NoError(t, os.Rename(ss.dbPath(spaceId), ss.dbPath(spaceId)+".away"))
		require.NoError(t, os.Mkdir(ss.dbPath(spaceId), 0o755))
		require.NoError(t, checkStores(ss))
		requireEntry(t, ss, spaceId, "B", false)
		require.NoError(t, os.Remove(ss.dbPath(spaceId)))
		require.NoError(t, os.Rename(ss.dbPath(spaceId)+".away", ss.dbPath(spaceId)))
		require.NoError(t, checkStores(ss))
		requireEntry(t, ss, spaceId, "A", true)
	})
	t.Run("a start that can't write the index fails", func(t *testing.T) {
		for name, lose := range map[string]func(ss *storageService, spaceId string){
			"older": func(*storageService, string) {},
			"empty": func(ss *storageService, spaceId string) {
				require.NoError(t, os.Truncate(ss.dbPath(spaceId), 0))
			},
			"missing": func(ss *storageService, spaceId string) {
				require.NoError(t, os.RemoveAll(ss.StoreDir(spaceId)))
			},
		} {
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				ss := newStorageServiceWithDir(t, dir)
				spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "A")
				require.NoError(t, ss.ForceRemove(spaceId))
				require.NoError(t, ss.IndexStorage().UpdateHash(ctx, SpaceUpdate{SpaceId: spaceId, NewHash: "B"}))
				lose(ss, spaceId)
				require.NoError(t, ss.Close(ctx))
				index := func(query string) {
					conn, err := sqlite.OpenConn(ss.dbPath(IndexStorageName), sqlite.OpenReadWrite)
					require.NoError(t, err)
					require.NoError(t, sqlitex.ExecuteTransient(conn, query, nil))
					require.NoError(t, conn.Close())
				}
				index("CREATE TRIGGER broken BEFORE UPDATE ON _space_docs BEGIN SELECT RAISE(ABORT, 'the index is broken'); END")
				_, err := startStorageService(t, dir, "")
				require.ErrorContains(t, err, "the index is broken")
				index("DROP TRIGGER broken")
				ss = newStorageServiceWithDir(t, dir)
				defer ss.Close(ctx)
				if name == "older" {
					require.Equal(t, []string{"A"}, indexedHashes(t, ss, spaceId))
				} else {
					require.Empty(t, indexedHashes(t, ss, spaceId))
				}
			})
		}
	})
	t.Run("a space that isn't live is checked when it is live again", func(t *testing.T) {
		ss := newStorageServiceWithDir(t, t.TempDir())
		defer ss.Close(ctx)
		for _, status := range []SpaceStatus{SpaceStatusRemovePrepare, SpaceStatusError, SpaceStatusMoved, SpaceStatusArchived} {
			spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "A")
			require.NoError(t, ss.ForceRemove(spaceId))
			require.NoError(t, ss.IndexStorage().UpdateHash(ctx, SpaceUpdate{SpaceId: spaceId, NewHash: "B"}))
			require.NoError(t, ss.IndexStorage().SetSpaceStatus(ctx, spaceId, status, ""))
			require.NoError(t, checkStores(ss))
			entry, err := ss.IndexStorage().SpaceStatusEntry(ctx, spaceId)
			require.NoError(t, err)
			assert.Equal(t, "B", entry.NewHash)
			assert.Equal(t, status, entry.Status)
			require.NoError(t, ss.IndexStorage().SetSpaceStatus(ctx, spaceId, SpaceStatusOk, ""))
			require.NoError(t, checkStores(ss))
			requireEntry(t, ss, spaceId, "A", true)
		}
	})
	t.Run("the index", func(t *testing.T) {
		ss := newStorageServiceWithDir(t, t.TempDir())
		defer ss.Close(ctx)
		index := ss.IndexStorage()
		synced := func(spaceId, hash string) SpaceUpdate {
			return SpaceUpdate{SpaceId: spaceId, NewHash: hash, Synced: true}
		}
		require.NoError(t, index.UpdateHash(ctx, SpaceUpdate{SpaceId: "space", NewHash: "A"}, synced("space", "A")))
		requireEntry(t, ss, "space", "A", true)
		// it comes late: the store has a newer hash by now
		require.NoError(t, index.UpdateHash(ctx, SpaceUpdate{SpaceId: "space", NewHash: "B"}, synced("space", "A")))
		requireEntry(t, ss, "space", "B", false)
		// it makes neither an entry nor a status
		require.NoError(t, index.UpdateHash(ctx, synced("unknown", "A")))
		_, err := index.SpaceStatusEntry(ctx, "unknown")
		assert.ErrorIs(t, err, anystore.ErrDocNotFound)
		require.NoError(t, index.Unindex(ctx, "space"))
		require.NoError(t, index.UpdateHash(ctx, synced("space", "B")))
		entry, err := index.SpaceStatusEntry(ctx, "space")
		require.NoError(t, err)
		assert.True(t, entry.Unindexed)
	})
}
