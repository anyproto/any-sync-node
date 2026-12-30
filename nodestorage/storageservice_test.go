package nodestorage

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	anystore "github.com/anyproto/any-store"
	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/commonspace/headsync/statestorage"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/testutil/anymock"
	"github.com/anyproto/go-sqlite"
	"github.com/anyproto/go-sqlite/sqlitex"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"golang.org/x/exp/rand"
	"golang.org/x/exp/slices"

	"github.com/anyproto/any-sync-node/archive/mock_archive"
)

func TestStorageService_SpaceStorage(t *testing.T) {
	t.Run("create and get", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		payload := NewStorageCreatePayload(t)
		store, err := ss.CreateSpaceStorage(ctx, payload)
		require.NoError(t, err)
		nodeStore := store.(*nodeStorage)
		require.Equal(t, 1, nodeStore.cont.handlers)
		otherStore, err := ss.WaitSpaceStorage(ctx, payload.SpaceHeaderWithId.Id)
		require.NoError(t, err)
		require.Equal(t, 2, nodeStore.cont.handlers)
		require.NoError(t, otherStore.Close(ctx))
		require.Equal(t, 1, nodeStore.cont.handlers)
		require.NoError(t, otherStore.Close(ctx))
		require.Equal(t, 0, nodeStore.cont.handlers)
	})
	t.Run("fill index storage via set hash", func(t *testing.T) {
		dir := t.TempDir()
		ss := newStorageServiceWithDir(t, dir)
		defer ss.Close(ctx)
		total := 100
		for i := 0; i < total; i++ {
			payload := NewStorageCreatePayload(t)
			storage, err := ss.CreateSpaceStorage(ctx, payload)
			require.NoError(t, err)
			err = storage.StateStorage().SetHash(ctx, fmt.Sprint(i))
			require.NoError(t, err)
		}
		ss.updater.Close()
		var allIds []string
		err := ss.IndexStorage().ReadHashes(ctx, func(update SpaceUpdate) (bool, error) {
			allIds = append(allIds, update.SpaceId)
			return true, nil
		})
		require.NoError(t, err)
		require.Len(t, allIds, total)
	})
	t.Run("fill index storage from start", func(t *testing.T) {
		dir := t.TempDir()
		ss := newStorageServiceWithDir(t, dir)
		total := 100
		for i := 0; i < total; i++ {
			payload := NewStorageCreatePayload(t)
			storage, err := ss.CreateSpaceStorage(ctx, payload)
			require.NoError(t, err)
			err = storage.StateStorage().SetHash(ctx, fmt.Sprint(i))
			require.NoError(t, err)
		}
		err := ss.indexStorage.(*indexStorage).spaceColl.Drop(ctx)
		require.NoError(t, err)
		err = ss.Close(ctx)
		require.NoError(t, err)
		ss = newStorageServiceWithDir(t, dir)
		defer ss.Close(ctx)
		var allIds []string
		err = ss.IndexStorage().ReadHashes(ctx, func(update SpaceUpdate) (bool, error) {
			allIds = append(allIds, update.SpaceId)
			return true, nil
		})
		require.NoError(t, err)
		require.Len(t, allIds, total)
	})
	t.Run("add storages, drop hashes collection, remove storages, check hashes", func(t *testing.T) {
		dir := t.TempDir()
		ss := newStorageServiceWithDir(t, dir)
		total := 100
		for i := 0; i < total; i++ {
			payload := NewStorageCreatePayload(t)
			storage, err := ss.CreateSpaceStorage(ctx, payload)
			require.NoError(t, err)
			err = storage.StateStorage().SetHash(ctx, fmt.Sprint(i))
			require.NoError(t, err)
		}
		err := ss.indexStorage.(*indexStorage).spaceColl.Drop(ctx)
		require.NoError(t, err)
		err = ss.Close(ctx)
		require.NoError(t, err)
		newDir := filepath.Join(dir, "new")
		entries, err := os.ReadDir(newDir)
		require.NoError(t, err)
		removed := 0
		i := 0
		for removed < total/2 {
			if strings.HasPrefix(entries[i].Name(), ".") {
				i++
				continue
			}
			removed++
			err = os.RemoveAll(filepath.Join(newDir, entries[i].Name()))
			require.NoError(t, err)
			i++
		}
		ss = newStorageServiceWithDir(t, dir)
		defer ss.Close(ctx)
		var allIds []string
		err = ss.IndexStorage().ReadHashes(ctx, func(update SpaceUpdate) (bool, error) {
			allIds = append(allIds, update.SpaceId)
			return true, nil
		})
		require.NoError(t, err)
		l, err := ss.AllSpaceIds()
		require.NoError(t, err)
		require.Len(t, allIds, total/2)
		require.Equal(t, len(allIds), len(l))
	})
	t.Run("add storages, add hashes, remove random hashes, check hashes", func(t *testing.T) {
		dir := t.TempDir()
		ss := newStorageServiceWithDir(t, dir)
		total := 100
		for i := 0; i < total; i++ {
			payload := NewStorageCreatePayload(t)
			storage, err := ss.CreateSpaceStorage(ctx, payload)
			require.NoError(t, err)
			err = storage.StateStorage().SetHash(ctx, fmt.Sprint(i))
			require.NoError(t, err)
		}
		newDir := filepath.Join(dir, "new")
		entries, err := os.ReadDir(newDir)
		require.NoError(t, err)
		rand.Shuffle(len(entries), func(i, j int) {
			entries[i], entries[j] = entries[j], entries[i]
		})
		removed := 0
		i := 0
		for removed < total/2 {
			if strings.HasPrefix(entries[i].Name(), ".") {
				i++
				continue
			}
			removed++
			err = ss.indexStorage.(*indexStorage).spaceColl.DeleteId(ctx, entries[i].Name())
			require.NoError(t, err)
			i++
		}
		err = ss.Close(ctx)
		require.NoError(t, err)
		ss = newStorageServiceWithDir(t, dir)
		defer ss.Close(ctx)
		var allIds []string
		err = ss.IndexStorage().ReadHashes(ctx, func(update SpaceUpdate) (bool, error) {
			allIds = append(allIds, update.SpaceId)
			return true, nil
		})
		require.NoError(t, err)
		l, err := ss.AllSpaceIds()
		require.NoError(t, err)
		require.Len(t, allIds, total)
		require.Equal(t, len(allIds), len(l))
	})
	t.Run("create and all spaces", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		var allIds []string
		for i := 0; i < 10; i++ {
			payload := NewStorageCreatePayload(t)
			store, err := ss.CreateSpaceStorage(ctx, payload)
			require.NoError(t, err)
			allIds = append(allIds, payload.SpaceHeaderWithId.Id)
			require.NoError(t, store.Close(ctx))
		}
		allSpaces, err := ss.AllSpaceIds()
		require.NoError(t, err)
		slices.Sort(allSpaces)
		slices.Sort(allIds)
		require.Equal(t, allIds, allSpaces)
	})
	t.Run("create and exists", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		payload := NewStorageCreatePayload(t)
		store, err := ss.CreateSpaceStorage(ctx, payload)
		require.NoError(t, err)
		nodeStore := store.(*nodeStorage)
		require.Equal(t, 1, nodeStore.cont.handlers)
		require.True(t, ss.SpaceExists(payload.SpaceHeaderWithId.Id))
	})
	t.Run("create and dump", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		payload := NewStorageCreatePayload(t)
		store, err := ss.CreateSpaceStorage(ctx, payload)
		require.NoError(t, err)
		var tempPath string
		err = ss.DumpStorage(ctx, store.Id(), func(path string) error {
			tempPath = path
			anyStore, err := anystore.Open(ctx, filepath.Join(path, "store.db"), nil)
			require.NoError(t, err)
			_, err = spacestorage.New(ctx, store.Id(), anyStore)
			require.NoError(t, err)
			return nil
		})
		require.NoError(t, err)
		require.NoDirExists(t, tempPath)
	})
	t.Run("try lock and do", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		payload := NewStorageCreatePayload(t)
		err := ss.TryLockAndDo(ctx, payload.SpaceHeaderWithId.Id, func() error {
			waitCh := make(chan struct{})
			go func() {
				ctx, cancel := context.WithTimeout(ctx, time.Millisecond*100)
				defer cancel()
				_, err := ss.CreateSpaceStorage(ctx, payload)
				require.Equal(t, ctx.Err(), err)
				close(waitCh)
			}()
			<-waitCh
			path := ss.StoreDir(payload.SpaceHeaderWithId.Id)
			os.MkdirAll(path, 0755)
			anyStore, err := anystore.Open(ctx, filepath.Join(ss.StoreDir(payload.SpaceHeaderWithId.Id), "store.db"), nil)
			require.NoError(t, err)
			_, err = spacestorage.Create(ctx, anyStore, payload)
			require.NoError(t, err)
			return nil
		})
		require.NoError(t, err)
		store, err := ss.WaitSpaceStorage(ctx, payload.SpaceHeaderWithId.Id)
		require.NoError(t, err)
		require.NoError(t, store.Close(ctx))
	})
	t.Run("delete", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		payload := NewStorageCreatePayload(t)
		spaceId := payload.SpaceHeaderWithId.Id
		_, err := ss.CreateSpaceStorage(ctx, payload)
		require.NoError(t, err)
		closed, err := ss.DeleteSpaceStorage(ctx, spaceId, SpaceStatusMoved)
		require.NoError(t, err)
		require.True(t, closed)
		require.NoDirExists(t, ss.StoreDir(spaceId))
		status, err := ss.IndexStorage().SpaceStatus(ctx, spaceId)
		require.NoError(t, err)
		require.Equal(t, SpaceStatusMoved, status)

		// no container with a closed db stays: the space can be stored again
		require.NoError(t, ss.IndexStorage().SetSpaceStatus(ctx, spaceId, SpaceStatusOk, ""))
		st, err := ss.CreateSpaceStorage(ctx, payload)
		require.NoError(t, err)
		_, err = st.StateStorage().GetState(ctx)
		require.NoError(t, err)
		require.NoError(t, st.Close(ctx))
		require.NoError(t, ss.ForceRemove(spaceId))
	})
	t.Run("delete missing", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		var deletedHeads []string
		ss.OnDeleteStorage(func(_ context.Context, spaceId string) { deletedHeads = append(deletedHeads, spaceId) })
		_, err := ss.DeleteSpaceStorage(ctx, "1", SpaceStatusRemove)
		require.NoError(t, err)
		require.Equal(t, []string{"1"}, deletedHeads)
	})
	t.Run("delete stops with its context", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		spaceId := "space.1"
		require.NoError(t, os.MkdirAll(ss.StoreDir(spaceId), 0o755))
		require.ErrorIs(t, ss.TryLockAndDo(ctx, spaceId, func() error {
			waitCtx, cancel := context.WithTimeout(ctx, time.Millisecond*20)
			defer cancel()
			// the second entry is free, but the context has ended by then
			for _, id := range []string{spaceId, "space.2"} {
				closed, err := ss.DeleteSpaceStorage(waitCtx, id, SpaceStatusMoved)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.False(t, closed)
			}
			return errNotDone
		}), errNotDone)
		require.DirExists(t, ss.StoreDir(spaceId))
	})
	t.Run("get stats", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		st := GenStorage(t, ss, 1000, 1000)
		stats, err := ss.GetStats(ctx, st.Id(), 0)
		require.NoError(t, err)
		require.Equal(t, 1001, stats.Storage.ObjectsCount)
		require.Equal(t, 0, stats.Storage.DeletedObjectsCount)
		require.Equal(t, 1000, stats.Storage.ChangeSize.MaxLen)
		require.Equal(t, 1000, int(stats.Storage.ChangeSize.Median))
		// settings tree change has size like 285, that's why we round down to 999 :-)
		require.Equal(t, 999, int(stats.Storage.ChangeSize.Avg))
		require.Equal(t, 1000285, stats.Storage.ChangeSize.Total)
	})
	t.Run("restore", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)

		payload := NewStorageCreatePayload(t)
		_, err := ss.CreateSpaceStorage(ctx, payload)
		require.NoError(t, err)

		spaceId := payload.SpaceHeaderWithId.Id
		require.NoError(t, ss.ForceRemove(spaceId))

		tmpDir, err := os.MkdirTemp("", "")
		require.NoError(t, err)
		defer os.RemoveAll(tmpDir)

		spacePath := ss.StoreDir(spaceId)

		require.NoError(t, os.Rename(filepath.Join(spacePath, "store.db"), filepath.Join(tmpDir, "store.db")))
		require.NoError(t, os.RemoveAll(spacePath))

		require.NoError(t, ss.IndexStorage().SetSpaceStatus(ctx, spaceId, SpaceStatusOk, ""))
		require.NoError(t, ss.IndexStorage().MarkArchived(ctx, spaceId, 1, 2))

		ss.archive.(*mock_archive.MockArchive).EXPECT().Restore(gomock.Any(), spaceId).Do(func(_ context.Context, _ string) error {
			require.NoError(t, os.MkdirAll(spacePath, 0755))
			require.NoError(t, os.Rename(filepath.Join(tmpDir, "store.db"), filepath.Join(spacePath, "store.db")))
			return nil
		})

		store, err := ss.WaitSpaceStorage(ctx, spaceId)
		require.NoError(t, err)
		require.NoError(t, store.Close(ctx))
	})
}

func TestStorageService_TryLockAndDo(t *testing.T) {
	t.Run("doesn't run for a deleted space", func(t *testing.T) {
		const spaceId = "space.1"
		ss := newStorageService(t)
		defer ss.Close(ctx)
		for _, status := range []SpaceStatus{SpaceStatusRemovePrepare, SpaceStatusRemove} {
			require.NoError(t, ss.IndexStorage().SetSpaceStatus(ctx, spaceId, status, ""))
			err := ss.TryLockAndDo(ctx, spaceId, func() error { return errors.New("called") })
			require.ErrorIs(t, err, ErrStatusDeleted)
		}
	})
}

func TestStorageService_TryLockAndOpenDb(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		payload := NewStorageCreatePayload(t)
		store, err := ss.CreateSpaceStorage(ctx, payload)
		require.NoError(t, err)
		spaceId := store.Id()

		err = ss.TryLockAndOpenDb(ctx, spaceId, func(db anystore.DB) error { return nil })
		require.ErrorIs(t, err, ErrLocked)

		_ = ss.ForceRemove(spaceId)

		var called bool
		err = ss.TryLockAndOpenDb(ctx, spaceId, func(db anystore.DB) error {
			called = true
			names, _ := db.GetCollectionNames(ctx)
			assert.NotEmpty(t, names)
			return nil
		})
		require.NoError(t, err)
		require.True(t, called)
	})
	t.Run("parallel", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		payload := NewStorageCreatePayload(t)
		store, err := ss.CreateSpaceStorage(ctx, payload)
		require.NoError(t, err)
		spaceId := store.Id()
		_ = ss.ForceRemove(spaceId)

		var loadStarted = make(chan struct{})
		var release = make(chan struct{})
		var wg = sync.WaitGroup{}
		wg.Add(2)
		var testErr = errors.New("test error")
		// start loading
		go func() {
			defer wg.Done()
			var called bool
			err = ss.TryLockAndOpenDb(ctx, spaceId, func(db anystore.DB) error {
				close(loadStarted)
				called = true
				<-release
				time.Sleep(time.Millisecond)
				return testErr
			})
			require.ErrorIs(t, err, testErr)
			require.True(t, called)
		}()

		go func() {
			defer wg.Done()
			// wait for loading to start
			<-loadStarted
			_, getErr := ss.SpaceStorage(ctx, spaceId)
			// expect testErr for other waiters
			assert.ErrorIs(t, getErr, testErr)
		}()

		<-loadStarted
		runtime.Gosched()
		close(release)
		wg.Wait()
	})
}

// stepCtx cancels itself on the cancelAt-th call of Done, so a call can be
// cancelled at each of its looks at the ctx, without timing. With cancelAt 0 it
// only counts them.
type stepCtx struct {
	context.Context
	cancel   context.CancelFunc
	cancelAt int
	steps    int
}

func newStepCtx(cancelAt int) *stepCtx {
	c := &stepCtx{cancelAt: cancelAt}
	c.Context, c.cancel = context.WithCancel(ctx)
	return c
}

func (c *stepCtx) Done() <-chan struct{} {
	if c.steps++; c.steps == c.cancelAt {
		c.cancel()
	}
	return c.Context.Done()
}

// breakCollectionList zeroes everything but the first page: the db still opens,
// but any-store can't read its list of collections.
func breakCollectionList(t *testing.T, dbPath string) {
	t.Helper()
	file, err := os.Stat(dbPath)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(dbPath, 4096))
	require.NoError(t, os.Truncate(dbPath, file.Size()))
}

// isOpen reports whether the process has the file open, even if it is removed.
func isOpen(t *testing.T, file os.FileInfo) bool {
	t.Helper()
	want := file.Sys().(*syscall.Stat_t)
	dir, err := os.Open("/dev/fd")
	require.NoError(t, err)
	defer dir.Close()
	// names only: os.ReadDir also stats the entries and can fail on macOS (go.dev/issue/80143)
	fds, err := dir.Readdirnames(-1)
	require.NoError(t, err)
	return slices.ContainsFunc(fds, func(name string) bool {
		fd, err := strconv.Atoi(name)
		require.NoError(t, err)
		var got syscall.Stat_t
		return syscall.Fstat(fd, &got) == nil && got.Dev == want.Dev && got.Ino == want.Ino
	})
}

func TestStorageService_loadFunc(t *testing.T) {
	newClosedStore := func(t *testing.T, ss *storageService) (spaceId string, file os.FileInfo) {
		store, err := ss.CreateSpaceStorage(ctx, NewStorageCreatePayload(t))
		require.NoError(t, err)
		require.NoError(t, ss.ForceRemove(store.Id()))
		file, err = os.Stat(filepath.Join(ss.StoreDir(store.Id()), "store.db"))
		require.NoError(t, err)
		return store.Id(), file
	}

	t.Run("a cancelled load keeps the store", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		spaceId, file := newClosedStore(t, ss)
		// Unindex would fail with the cancelled ctx and hide a wrong verdict
		require.NoError(t, ss.indexStorage.UpdateHash(ctx, SpaceUpdate{SpaceId: spaceId, NewHash: "hash"}))
		index := &indexSpy{IndexStorage: ss.indexStorage}
		ss.indexStorage = index

		// loadFunc is called directly: ocache derives its own ctx from the caller's
		uncancelled := newStepCtx(0)
		defer uncancelled.cancel()
		cont, err := ss.loadFunc(uncancelled, spaceId)
		require.NoError(t, err)
		require.True(t, isOpen(t, file))
		require.NoError(t, cont.Close())
		require.NotZero(t, uncancelled.steps)

		for step := 1; step <= uncancelled.steps; step++ {
			_, err = ss.loadFunc(newStepCtx(step), spaceId)
			require.Error(t, err, "step %d", step)
			assert.NotErrorIs(t, err, spacestorage.ErrSpaceStorageMissing, "step %d", step)
			assert.False(t, isOpen(t, file), "step %d: the db is left open", step)
			require.True(t, ss.SpaceExists(spaceId), "step %d of %d: the store is gone", step, uncancelled.steps)
			require.Zero(t, index.unindexCalls, "step %d: taken for a damaged store: %v", step, err)
		}
		entry, err := ss.indexStorage.SpaceStatusEntry(ctx, spaceId)
		require.NoError(t, err)
		assert.Equal(t, SpaceStatusOk, entry.Status)
		assert.Equal(t, "hash", entry.NewHash)

		reopened, err := ss.WaitSpaceStorage(ctx, spaceId)
		require.NoError(t, err)
		require.NoError(t, reopened.Close(ctx))
	})
	damages := map[string]func(t *testing.T, dbPath string){
		"unreadable list of collections": breakCollectionList,
		"not a database": func(t *testing.T, dbPath string) {
			require.NoError(t, os.WriteFile(dbPath, []byte("this is not a sqlite database"), 0o644))
		},
		"no collections": func(t *testing.T, dbPath string) {
			require.NoError(t, os.Remove(dbPath))
			db, err := anystore.Open(ctx, dbPath, nil)
			require.NoError(t, err)
			require.NoError(t, db.Close())
		},
	}
	for name, damage := range damages {
		t.Run("a damaged store is quarantined and the space is missing: "+name, func(t *testing.T) {
			ss := newStorageService(t)
			defer ss.Close(ctx)
			spaceId, _ := newClosedStore(t, ss)
			require.NoError(t, ss.IndexStorage().UpdateHash(ctx, SpaceUpdate{SpaceId: spaceId, NewHash: "hash"}))
			var forgotten []string
			ss.OnDeleteStorage(func(_ context.Context, id string) { forgotten = append(forgotten, id) })
			dbPath := filepath.Join(ss.StoreDir(spaceId), "store.db")
			damage(t, dbPath)
			file, err := os.Stat(dbPath)
			require.NoError(t, err)

			_, err = ss.WaitSpaceStorage(ctx, spaceId)
			require.ErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
			assert.NoDirExists(t, ss.StoreDir(spaceId))
			assert.False(t, isOpen(t, file))
			assert.Equal(t, []string{spaceId}, forgotten)
			require.NoError(t, ss.IndexStorage().ReadHashes(ctx, func(update SpaceUpdate) (bool, error) {
				t.Errorf("%s is still indexed", update.SpaceId)
				return true, nil
			}))
			quarantined, err := filepath.Glob(filepath.Join(ss.rootPath, ".quarantine", spaceId+"-*", "store.db"))
			require.NoError(t, err)
			require.Len(t, quarantined, 1)
			kept, err := os.Stat(quarantined[0])
			require.NoError(t, err)
			assert.True(t, os.SameFile(file, kept))
		})
	}
	for name, damage := range damages {
		t.Run("a damaged fetched copy is removed and the next one is taken: "+name, func(t *testing.T) {
			ss := newStorageService(t)
			defer ss.Close(ctx)
			spaceId, _ := newClosedStore(t, ss)
			healthy := filepath.Join(t.TempDir(), "healthy")
			require.NoError(t, os.Rename(ss.StoreDir(spaceId), healthy))
			fetch := func() error { return os.CopyFS(ss.StoreDir(spaceId), os.DirFS(healthy)) }

			err := ss.TryLockAndDo(ctx, spaceId, func() error {
				if err := fetch(); err != nil {
					return err
				}
				damage(t, filepath.Join(ss.StoreDir(spaceId), "store.db"))
				return nil
			})
			require.Error(t, err)
			assert.NoDirExists(t, ss.StoreDir(spaceId))
			// it isn't the node's own data, and its owner still has it
			assert.NoDirExists(t, filepath.Join(ss.rootPath, ".quarantine"))

			require.NoError(t, ss.TryLockAndDo(ctx, spaceId, fetch))
			assert.True(t, ss.SpaceExists(spaceId))
		})
	}
	t.Run("a fetched copy is removed when its first open is cancelled", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		spaceId, _ := newClosedStore(t, ss)
		fetched := filepath.Join(t.TempDir(), "fetched")
		require.NoError(t, os.Rename(ss.StoreDir(spaceId), fetched))
		loadCtx, cancel := context.WithCancel(ctx)

		_, err := ss.loadFunc(context.WithValue(loadCtx, doKeyVal, func() error {
			defer cancel()
			return os.Rename(fetched, ss.StoreDir(spaceId))
		}), spaceId)
		require.Error(t, err)
		assert.NoDirExists(t, ss.StoreDir(spaceId))
	})
	t.Run("a damaged store from the archive is quarantined", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		spaceId, _ := newClosedStore(t, ss)
		require.NoError(t, ss.IndexStorage().SetSpaceStatus(ctx, spaceId, SpaceStatusArchived, ""))
		ss.archive.(*mock_archive.MockArchive).EXPECT().Restore(gomock.Any(), spaceId).DoAndReturn(func(ctx context.Context, _ string) error {
			breakCollectionList(t, filepath.Join(ss.StoreDir(spaceId), "store.db"))
			return ss.IndexStorage().SetSpaceStatus(ctx, spaceId, SpaceStatusOk, "")
		})

		// the second open must not restore it again
		for range 2 {
			_, err := ss.WaitSpaceStorage(ctx, spaceId)
			require.ErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
			assert.NoDirExists(t, ss.StoreDir(spaceId))
		}
		quarantined, err := os.ReadDir(filepath.Join(ss.rootPath, ".quarantine"))
		require.NoError(t, err)
		assert.Len(t, quarantined, 1)
	})
	t.Run("a damaged store stays while it can't be unindexed", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		spaceId, _ := newClosedStore(t, ss)
		breakCollectionList(t, filepath.Join(ss.StoreDir(spaceId), "store.db"))
		// a deletion that comes in after the load looked at the status
		index := ss.indexStorage
		ss.indexStorage = &indexSpy{IndexStorage: index, beforeUnindex: func() {
			require.NoError(t, index.SetSpaceStatus(ctx, spaceId, SpaceStatusRemovePrepare, ""))
		}}
		ss.OnDeleteStorage(func(context.Context, string) { t.Error("the head is deleted") })

		_, err := ss.WaitSpaceStorage(ctx, spaceId)
		require.Error(t, err)
		assert.NotErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
		assert.True(t, ss.SpaceExists(spaceId))
		status, err := index.SpaceStatus(ctx, spaceId)
		require.NoError(t, err)
		assert.Equal(t, SpaceStatusRemovePrepare, status)
	})
	t.Run("a damaged store that can't be moved is not missing", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		spaceId, _ := newClosedStore(t, ss)
		breakCollectionList(t, filepath.Join(ss.StoreDir(spaceId), "store.db"))
		quarantine := filepath.Join(ss.rootPath, ".quarantine")
		require.NoError(t, os.WriteFile(quarantine, nil, 0o644))

		_, err := ss.WaitSpaceStorage(ctx, spaceId)
		require.Error(t, err)
		assert.NotErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
		assert.True(t, ss.SpaceExists(spaceId))

		// the next open tries again
		require.NoError(t, os.Remove(quarantine))
		_, err = ss.WaitSpaceStorage(ctx, spaceId)
		require.ErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
	})
}

func TestStorageService_DeleteQuarantined(t *testing.T) {
	ss := newStorageService(t)
	defer ss.Close(ctx)
	require.NoError(t, ss.DeleteQuarantined("no.quarantine"))
	for _, id := range []string{"space.a", "space.a", "space.ab"} {
		require.NoError(t, os.MkdirAll(ss.StoreDir(id), 0o755))
		_, err := ss.QuarantineSpace(ctx, id)
		require.NoError(t, err)
	}
	quarantined := func(id string) int {
		stores, err := filepath.Glob(filepath.Join(ss.rootPath, ".quarantine", id+"-*"))
		require.NoError(t, err)
		return len(stores)
	}

	// also called after a hand-off
	_, err := ss.DeleteSpaceStorage(ctx, "space.a", SpaceStatusMoved)
	require.NoError(t, err)
	require.Equal(t, 2, quarantined("space.a"))

	require.NoError(t, ss.DeleteQuarantined("space.a"))
	assert.Zero(t, quarantined("space.a"))
	assert.Equal(t, 1, quarantined("space.ab"))
}

func TestIsDamaged(t *testing.T) {
	for _, code := range []sqlite.ResultCode{sqlite.ResultCorrupt, sqlite.ResultCorrupt | 3<<8 /* SQLITE_CORRUPT_INDEX */, sqlite.ResultNotADB} {
		assert.True(t, IsDamaged(fmt.Errorf("open: %w", code.ToError())), "%s", code)
	}
	for _, code := range []sqlite.ResultCode{sqlite.ResultInterrupt, sqlite.ResultBusy, sqlite.ResultIOErr, sqlite.ResultFull, sqlite.ResultCantOpen} {
		assert.False(t, IsDamaged(fmt.Errorf("open: %w", code.ToError())), "%s", code)
	}
	assert.True(t, IsDamaged(ErrStoreDamaged))
	assert.False(t, IsDamaged(ErrStoreEmpty))
	assert.False(t, IsDamaged(spacestorage.ErrSpaceStorageMissing))
	assert.False(t, IsDamaged(context.Canceled))
}

type indexSpy struct {
	IndexStorage
	beforeUnindex func()
	unindexCalls  int
}

func (i *indexSpy) Unindex(ctx context.Context, spaceId string) (err error) {
	i.unindexCalls++
	if i.beforeUnindex != nil {
		i.beforeUnindex()
	}
	return i.IndexStorage.Unindex(ctx, spaceId)
}

// replaceWithNewDb leaves a checkpointed db with only any-store's own tables.
func replaceWithNewDb(t *testing.T, ss *storageService, spaceId string) {
	t.Helper()
	require.NoError(t, ss.ForceRemove(spaceId))
	require.NoError(t, os.RemoveAll(ss.StoreDir(spaceId)))
	db, err := ss.createDb(ctx, spaceId)
	require.NoError(t, err)
	require.NoError(t, db.Close())
}

func indexedHashes(t *testing.T, ss *storageService, spaceId string) (hashes []string) {
	t.Helper()
	require.NoError(t, ss.IndexStorage().ReadHashes(ctx, func(update SpaceUpdate) (bool, error) {
		if update.SpaceId == spaceId {
			hashes = append(hashes, update.NewHash)
		}
		return true, nil
	}))
	return hashes
}

func quarantined(t *testing.T, ss *storageService) (names []string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(ss.rootPath, ".quarantine"))
	if !errors.Is(err, os.ErrNotExist) {
		require.NoError(t, err)
	}
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func TestStorageService_emptyStore(t *testing.T) {
	for _, tc := range []struct {
		name string
		lose func(t *testing.T, ss *storageService, spaceId string)
	}{
		{name: "first page only", lose: func(t *testing.T, ss *storageService, spaceId string) {
			CutPower(t, ss, spaceId)
		}},
		{name: "empty file", lose: func(t *testing.T, ss *storageService, spaceId string) {
			CutPower(t, ss, spaceId)
			require.NoError(t, os.Truncate(ss.dbPath(spaceId), 0))
		}},
		{name: "first page and an unusable log", lose: func(t *testing.T, ss *storageService, spaceId string) {
			CutPower(t, ss, spaceId)
			require.NoError(t, os.WriteFile(ss.dbPath(spaceId)+"-wal", make([]byte, 8192), 0o644))
		}},
		{name: "only any-store's own tables", lose: func(t *testing.T, ss *storageService, spaceId string) {
			replaceWithNewDb(t, ss, spaceId)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ss := newStorageService(t)
			defer ss.Close(ctx)
			payload := NewStorageCreatePayload(t)
			spaceId := CreateIndexedStorage(t, ss, payload, "hash")
			require.Equal(t, []string{"hash"}, indexedHashes(t, ss, spaceId))
			tc.lose(t, ss, spaceId)
			var deleted []string
			ss.OnDeleteStorage(func(_ context.Context, id string) { deleted = append(deleted, id) })

			_, err := ss.WaitSpaceStorage(ctx, spaceId)
			require.Equal(t, spacestorage.ErrSpaceStorageMissing, err)
			assert.NoDirExists(t, ss.StoreDir(spaceId))
			assert.Len(t, quarantined(t, ss), 1)
			assert.Equal(t, []string{spaceId}, deleted)
			assert.Empty(t, indexedHashes(t, ss, spaceId))

			// a client can push the space again
			store, err := ss.CreateSpaceStorage(ctx, payload)
			require.NoError(t, err)
			require.NoError(t, store.Close(ctx))
		})
	}
	for _, version := range []int{0, 1} {
		t.Run(fmt.Sprintf("a store with data and version %d is kept", version), func(t *testing.T) {
			ss := newStorageService(t)
			defer ss.Close(ctx)
			const spaceId = "spaceId"
			require.NoError(t, os.MkdirAll(ss.StoreDir(spaceId), 0o755))
			conn, err := sqlite.OpenConn(ss.dbPath(spaceId))
			require.NoError(t, err)
			require.NoError(t, sqlitex.ExecuteScript(conn, fmt.Sprintf("CREATE TABLE data (id); PRAGMA user_version = %d;", version), nil))
			require.NoError(t, conn.Close())
			update := SpaceUpdate{SpaceId: spaceId, NewHash: "hash"}
			require.NoError(t, ss.IndexStorage().UpdateHash(ctx, update))

			require.NoError(t, ss.checkStores(ctx, map[string]SpaceUpdate{spaceId: update}))
			_, err = ss.WaitSpaceStorage(ctx, spaceId)
			require.ErrorIs(t, err, anystore.ErrIncompatibleVersion)
			assert.True(t, ss.SpaceExists(spaceId))
			assert.Equal(t, []string{"hash"}, indexedHashes(t, ss, spaceId))
		})
	}
	t.Run("a store of any-store v2 is kept", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		const spaceId = "spaceId"
		require.NoError(t, os.MkdirAll(ss.StoreDir(spaceId), 0o755))
		data := append([]byte("any-store v2 fmt"), make([]byte, 100_000)...)
		require.NoError(t, os.WriteFile(ss.dbPath(spaceId), data, 0o644))
		update := SpaceUpdate{SpaceId: spaceId, NewHash: "hash"}
		require.NoError(t, ss.IndexStorage().UpdateHash(ctx, update))

		require.NoError(t, ss.checkStores(ctx, map[string]SpaceUpdate{spaceId: update}))
		_, err := ss.WaitSpaceStorage(ctx, spaceId)
		require.ErrorIs(t, err, anystore.ErrV2Database)
		assert.True(t, ss.SpaceExists(spaceId))
		assert.Equal(t, []string{"hash"}, indexedHashes(t, ss, spaceId))
	})
	t.Run("a request that ends meanwhile leaves the space missing", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "hash")
		CutPower(t, ss, spaceId)
		reqCtx, cancel := context.WithCancel(ctx)
		// the hash is gone and the store is still there
		ss.OnDeleteStorage(func(context.Context, string) { cancel() })

		// loadFunc is called directly: ocache derives its own ctx from the caller's
		_, err := ss.loadFunc(reqCtx, spaceId)
		require.Error(t, reqCtx.Err())
		require.Equal(t, spacestorage.ErrSpaceStorageMissing, err)
		assert.False(t, ss.SpaceExists(spaceId))
		assert.Empty(t, indexedHashes(t, ss, spaceId))
	})
	t.Run("a store that can't be moved is tried again at the next start", func(t *testing.T) {
		dir := t.TempDir()
		ss := newStorageServiceWithDir(t, dir)
		spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "hash")
		CutPower(t, ss, spaceId)
		quarantine := filepath.Join(ss.rootPath, ".quarantine")
		require.NoError(t, os.WriteFile(quarantine, nil, 0o644))
		_, err := ss.WaitSpaceStorage(ctx, spaceId)
		require.Error(t, err)
		require.NotErrorIs(t, err, spacestorage.ErrSpaceStorageMissing)
		assert.Empty(t, indexedHashes(t, ss, spaceId))
		require.NoError(t, ss.Close(ctx))

		require.NoError(t, os.Remove(quarantine))
		ss = newStorageServiceWithDir(t, dir)
		defer ss.Close(ctx)
		assert.False(t, ss.SpaceExists(spaceId))
		assert.Len(t, quarantined(t, ss), 1)
	})
	t.Run("not indexed: gone after a restart", func(t *testing.T) {
		dir := t.TempDir()
		ss := newStorageServiceWithDir(t, dir)
		spaceId := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "hash")
		CutPower(t, ss, spaceId)
		require.NoError(t, ss.IndexStorage().DeleteSpaceEntry(ctx, spaceId))
		require.NoError(t, ss.Close(ctx))

		ss, err := startStorageService(t, dir, "")
		require.NoError(t, err)
		defer ss.Close(ctx)
		assert.False(t, ss.SpaceExists(spaceId))
	})
}

// any-store waits without a limit for a db that another process writes to, so no
// start may open an empty store that it can't move away
func TestStorageService_Run_emptyStoreNotMoved(t *testing.T) {
	const id = "writer"
	dir := t.TempDir()
	ss := newStorageServiceWithDir(t, dir)
	replaceWithNewDb(t, ss, id)
	require.NoError(t, ss.IndexStorage().UpdateHash(ctx, SpaceUpdate{SpaceId: id, NewHash: "hash"}))
	require.NoError(t, ss.Close(ctx))
	quarantine := filepath.Join(ss.rootPath, quarantineDirName)
	require.NoError(t, os.WriteFile(quarantine, nil, 0o644))
	conn, err := sqlite.OpenConn(ss.dbPath(id))
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, sqlitex.ExecuteTransient(conn, "BEGIN IMMEDIATE", nil))

	restart := func() {
		started := make(chan struct{})
		go func() {
			defer close(started)
			ss, err = startStorageService(t, dir, "")
		}()
		select {
		case <-started:
		case <-time.After(20 * time.Second):
			t.Fatal("the start hangs")
		}
		require.NoError(t, err)
	}
	for range 2 {
		restart()
		assert.Equal(t, []string{"hash"}, indexedHashes(t, ss, id))
		assert.True(t, ss.SpaceExists(id))
		require.NoError(t, ss.Close(ctx))
	}
	require.NoError(t, os.Remove(quarantine))
	restart()
	defer ss.Close(ctx)
	assert.Empty(t, indexedHashes(t, ss, id))
	assert.False(t, ss.SpaceExists(id))
}

func TestStorageService_dropIfEmpty(t *testing.T) {
	ss := newStorageService(t)
	defer ss.Close(ctx)
	t.Run("not a database", func(t *testing.T) {
		const id = "broken"
		require.NoError(t, os.MkdirAll(ss.StoreDir(id), 0o755))
		require.NoError(t, os.WriteFile(ss.dbPath(id), []byte("this is not a sqlite database"), 0o644))
		dropped, err := ss.dropIfEmpty(ctx, id)
		assert.Error(t, err)
		assert.False(t, dropped)
		assert.True(t, ss.SpaceExists(id))
	})
	t.Run("locked by another process", func(t *testing.T) {
		const id = "locked"
		require.NoError(t, os.MkdirAll(ss.StoreDir(id), 0o755))
		conn, err := sqlite.OpenConn(ss.dbPath(id))
		require.NoError(t, err)
		defer conn.Close()
		require.NoError(t, sqlitex.ExecuteScript(conn, "PRAGMA locking_mode = EXCLUSIVE; CREATE TABLE data (id);", nil))
		checked := make(chan error, 1)
		go func() {
			_, err := ss.dropIfEmpty(ctx, id)
			checked <- err
		}()
		select {
		case err = <-checked:
			assert.Equal(t, sqlite.ResultBusy, sqlite.ErrCode(err).ToPrimary())
		case <-time.After(20 * time.Second):
			t.Fatal("the start would hang")
		}
	})
	// readers of a db in WAL mode don't wait for a writer, but any-store writes when it opens one
	t.Run("another process writes", func(t *testing.T) {
		const id = "writer"
		replaceWithNewDb(t, ss, id)
		conn, err := sqlite.OpenConn(ss.dbPath(id))
		require.NoError(t, err)
		defer conn.Close()
		require.NoError(t, sqlitex.ExecuteTransient(conn, "BEGIN IMMEDIATE", nil))
		checked := make(chan error, 1)
		go func() {
			_, err := ss.dropIfEmpty(ctx, id)
			checked <- err
		}()
		select {
		case err = <-checked:
			require.NoError(t, err)
			assert.False(t, ss.SpaceExists(id))
		case <-time.After(20 * time.Second):
			t.Fatal("the start would hang")
		}
	})
	// no open would find that the index has a wrong hash without the store
	t.Run("the index can't be written: the store is put back", func(t *testing.T) {
		const id = "noIndex"
		replaceWithNewDb(t, ss, id)
		require.NoError(t, ss.IndexStorage().UpdateHash(ctx, SpaceUpdate{SpaceId: id, NewHash: "hash"}))
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		dropped, err := ss.dropIfEmpty(cancelled, id)
		require.Error(t, err)
		assert.False(t, dropped)
		assert.Equal(t, []string{"hash"}, indexedHashes(t, ss, id))
		require.True(t, ss.SpaceExists(id))
		dropped, err = ss.dropIfEmpty(ctx, id)
		require.NoError(t, err)
		assert.True(t, dropped)
	})
	t.Run("no directory, the index can't be written: not dropped", func(t *testing.T) {
		const id = "noIndexNoDir"
		require.NoError(t, ss.IndexStorage().UpdateHash(ctx, SpaceUpdate{SpaceId: id, NewHash: "hash"}))
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		dropped, err := ss.dropIfEmpty(cancelled, id)
		require.Error(t, err)
		assert.False(t, dropped)
	})
	t.Run("no store.db, the quarantine fails: the next start tries again", func(t *testing.T) {
		const id = "notMoved"
		ss := newStorageService(t)
		defer ss.Close(ctx)
		quarantine := filepath.Join(ss.rootPath, ".quarantine")
		require.NoError(t, os.WriteFile(quarantine, nil, 0o644))
		require.NoError(t, os.MkdirAll(ss.StoreDir(id), 0o755))
		require.NoError(t, ss.IndexStorage().UpdateHash(ctx, SpaceUpdate{SpaceId: id, NewHash: "hash"}))
		dropped, err := ss.dropIfEmpty(ctx, id)
		require.Error(t, err)
		assert.False(t, dropped)
		assert.Equal(t, []string{"hash"}, indexedHashes(t, ss, id))

		require.NoError(t, os.Remove(quarantine))
		dropped, err = ss.dropIfEmpty(ctx, id)
		require.NoError(t, err)
		assert.True(t, dropped)
	})
	// the drain would try to index a directory that stays in every cycle
	t.Run("no store.db", func(t *testing.T) {
		const id = "noFile"
		require.NoError(t, os.MkdirAll(ss.StoreDir(id), 0o755))
		require.NoError(t, ss.IndexStorage().UpdateHash(ctx, SpaceUpdate{SpaceId: id, NewHash: "hash"}))
		dropped, err := ss.dropIfEmpty(ctx, id)
		require.NoError(t, err)
		assert.True(t, dropped)
		assert.NoDirExists(t, ss.StoreDir(id))
		assert.Empty(t, indexedHashes(t, ss, id))
	})
	t.Run("no directory", func(t *testing.T) {
		const id = "noDir"
		require.NoError(t, ss.IndexStorage().UpdateHash(ctx, SpaceUpdate{SpaceId: id, NewHash: "hash"}))
		dropped, err := ss.dropIfEmpty(ctx, id)
		require.NoError(t, err)
		assert.True(t, dropped)
		assert.Empty(t, indexedHashes(t, ss, id))
	})
}

func TestStorageService_Run_dropEmptyStores(t *testing.T) {
	dir := t.TempDir()
	ss := newStorageServiceWithDir(t, dir)
	newLostStore := func() (spaceId string, log []byte) {
		spaceId = CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "hash")
		return spaceId, CutPower(t, ss, spaceId)
	}
	now := time.Now()
	setLastUse := func(spaceId string, ago time.Duration) {
		update := SpaceUpdate{SpaceId: spaceId, NewHash: "hash", Updated: now.Add(-ago)}
		require.NoError(t, ss.IndexStorage().UpdateHash(ctx, update))
	}
	// the node was down for a day
	const down = 24 * time.Hour
	lost, _ := newLostStore()
	setLastUse(lost, down)
	lostEarlier, _ := newLostStore()
	setLastUse(lostEarlier, down+emptyStoreWindow-time.Minute)
	// the log survived only up to any-store's own tables
	const noSpace = "noSpace"
	db, err := ss.createDb(ctx, noSpace)
	require.NoError(t, err)
	page, err := os.ReadFile(ss.dbPath(noSpace))
	require.NoError(t, err)
	require.Len(t, page, 4096)
	log, err := os.ReadFile(ss.dbPath(noSpace) + "-wal")
	require.NoError(t, err)
	require.NoError(t, db.Close())
	require.NoError(t, os.WriteFile(ss.dbPath(noSpace), page, 0o644))
	require.NoError(t, os.WriteFile(ss.dbPath(noSpace)+"-wal", log, 0o644))
	setLastUse(noSpace, down)
	noFile, _ := newLostStore()
	require.NoError(t, os.Remove(ss.dbPath(noFile)))
	setLastUse(noFile, down)
	// with synchronous=off a power loss can undo the write of the first page only
	large, _ := newLostStore()
	require.NoError(t, os.Truncate(ss.dbPath(large), 1<<20))
	setLastUse(large, down)
	// too long before this power loss for the start to look at it
	old, _ := newLostStore()
	setLastUse(old, down+emptyStoreWindow+time.Minute)
	logSurvived, log := newLostStore()
	require.NoError(t, os.WriteFile(ss.dbPath(logSurvived)+"-wal", log, 0o644))
	setLastUse(logSurvived, down)
	page, err = os.ReadFile(ss.dbPath(logSurvived))
	require.NoError(t, err)
	// left by a crash during a restore
	archived, _ := newLostStore()
	setLastUse(archived, down)
	require.NoError(t, ss.IndexStorage().MarkArchived(ctx, archived, 1, 1))
	// indexing it at start makes it the last used space
	notIndexed := CreateIndexedStorage(t, ss, NewStorageCreatePayload(t), "hash")
	require.NoError(t, ss.IndexStorage().DeleteSpaceEntry(ctx, notIndexed))
	require.NoError(t, ss.Close(ctx))

	ss = newStorageServiceWithDir(t, dir)
	defer ss.Close(ctx)
	ids, err := ss.AllSpaceIds()
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{old, large, logSurvived, archived, notIndexed}, ids)
	assert.Len(t, indexedHashes(t, ss, notIndexed), 1)
	assert.Empty(t, indexedHashes(t, ss, noFile))
	assert.Empty(t, indexedHashes(t, ss, lost))
	assert.Empty(t, indexedHashes(t, ss, lostEarlier))
	assert.Empty(t, indexedHashes(t, ss, noSpace))
	assert.Zero(t, ss.cache.Len())

	// a store with data keeps its files as they are
	pageAfter, err := os.ReadFile(ss.dbPath(logSurvived))
	require.NoError(t, err)
	assert.Equal(t, page, pageAfter)
	logAfter, err := os.ReadFile(ss.dbPath(logSurvived) + "-wal")
	require.NoError(t, err)
	assert.Equal(t, log, logAfter)
	store, err := ss.WaitSpaceStorage(ctx, logSurvived)
	require.NoError(t, err)
	state, err := store.StateStorage().GetState(ctx)
	require.NoError(t, err)
	assert.Equal(t, "hash", state.NewHash)
	require.NoError(t, store.Close(ctx))

	// the first open finds the ones that the start missed
	for _, id := range []string{old, large} {
		_, err = ss.WaitSpaceStorage(ctx, id)
		assert.Equal(t, spacestorage.ErrSpaceStorageMissing, err)
		assert.Empty(t, indexedHashes(t, ss, id))
	}
}

func TestStorageService_IndexSpace(t *testing.T) {
	newSpace := func(t *testing.T, ss *storageService) (spaceId, hash string) {
		store, err := ss.CreateSpaceStorage(ctx, NewStorageCreatePayload(t))
		require.NoError(t, err)
		spaceId = store.Id()
		hash = "hash-" + spaceId
		require.NoError(t, ss.ForceRemove(spaceId))
		// the hash is set on the raw db: the storage observer would index it asynchronously
		require.NoError(t, ss.TryLockAndOpenDb(ctx, spaceId, func(db anystore.DB) error {
			state, err := statestorage.New(ctx, spaceId, db)
			if err != nil {
				return err
			}
			return state.SetHash(ctx, hash)
		}))
		require.NoError(t, ss.ForceRemove(spaceId))
		// the index entry is left for IndexSpace to write
		require.NoError(t, ss.IndexStorage().DeleteSpaceEntry(ctx, spaceId))
		return spaceId, hash
	}
	// a released storage is evictable; a pinned one never is
	requireReleased := func(t *testing.T, ss *storageService, spaceId string) {
		removed, err := ss.cache.TryRemove(spaceId)
		require.NoError(t, err)
		require.True(t, removed)
	}

	t.Run("indexes and releases", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		spaceId, hash := newSpace(t, ss)
		var headSet bool
		ss.OnWriteHash(func(_ context.Context, _, _ string) { headSet = true })

		require.NoError(t, ss.IndexSpace(ctx, spaceId, false))

		requireReleased(t, ss, spaceId)
		assert.False(t, headSet)
		entry, err := ss.IndexStorage().SpaceStatusEntry(ctx, spaceId)
		require.NoError(t, err)
		assert.Equal(t, hash, entry.NewHash)
	})
	t.Run("set head", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		spaceId, hash := newSpace(t, ss)
		var gotId, gotHash string
		ss.OnWriteHash(func(_ context.Context, id, h string) { gotId, gotHash = id, h })
		ss.OnSpaceChange(func(string) { assert.Fail(t, "indexing is no change") })

		require.NoError(t, ss.IndexSpace(ctx, spaceId, true))

		assert.Equal(t, spaceId, gotId)
		assert.Equal(t, hash, gotHash)
	})
	t.Run("held storage stays open", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		spaceId, _ := newSpace(t, ss)
		held, err := ss.SpaceStorage(ctx, spaceId)
		require.NoError(t, err)

		require.NoError(t, ss.IndexSpace(ctx, spaceId, false))

		_, err = held.StateStorage().GetState(ctx)
		require.NoError(t, err)

		require.NoError(t, held.Close(ctx))
		requireReleased(t, ss, spaceId)
	})
	t.Run("released on error", func(t *testing.T) {
		ss := newStorageService(t)
		defer ss.Close(ctx)
		spaceId, _ := newSpace(t, ss)
		// a cached storage skips the index status check, so the failure is UpdateHash
		held, err := ss.SpaceStorage(ctx, spaceId)
		require.NoError(t, err)
		require.NoError(t, ss.indexStorage.Close())

		require.Error(t, ss.IndexSpace(ctx, spaceId, false))

		require.NoError(t, held.Close(ctx))
		requireReleased(t, ss, spaceId)
	})
}

func TestStorageService_OnSpaceChange(t *testing.T) {
	ss := newStorageService(t)
	defer ss.Close(ctx)
	var calls []string
	ss.OnWriteHash(func(_ context.Context, id, hash string) { calls = append(calls, "hash "+id+" "+hash) })
	ss.OnSpaceChange(func(id string) { calls = append(calls, "change "+id) })

	store, err := ss.CreateSpaceStorage(ctx, NewStorageCreatePayload(t))
	require.NoError(t, err)
	defer store.Close(ctx)
	require.NoError(t, store.StateStorage().SetHash(ctx, "aa"))
	// it handles all updates before it returns
	require.NoError(t, ss.updater.Close())
	assert.Equal(t, []string{"hash " + store.Id() + " aa", "change " + store.Id()}, calls)
}

func TestStorageService_AnyStoreSynchronous(t *testing.T) {
	for _, tc := range []struct {
		setting string
		want    int
	}{
		{setting: "", want: 1}, // unset: normal, which a power loss doesn't corrupt
		{setting: "off", want: 0},
		{setting: "normal", want: 1},
		{setting: "full", want: 2},
		{setting: "NORMAL", want: 1},
		{setting: "Full", want: 2},
	} {
		t.Run(cmp.Or(tc.setting, "unset"), func(t *testing.T) {
			ss, err := startStorageService(t, t.TempDir(), tc.setting)
			require.NoError(t, err)
			defer ss.Close(ctx)

			store, err := ss.CreateSpaceStorage(ctx, NewStorageCreatePayload(t))
			require.NoError(t, err)
			spaceId := store.Id()
			assert.Equal(t, tc.want, storeSynchronous(t, store.(*nodeStorage).cont.db), "created store")
			require.NoError(t, store.Close(ctx))

			require.NoError(t, ss.ForceRemove(spaceId))
			require.NoError(t, ss.TryLockAndOpenDb(ctx, spaceId, func(db anystore.DB) error {
				assert.Equal(t, tc.want, storeSynchronous(t, db), "reopened store")
				return nil
			}))
		})
	}
	t.Run("invalid", func(t *testing.T) {
		// SQLite's numeric forms are refused too; extra behaves as full in
		// WAL mode, so it is refused rather than implying more durability;
		// false is what YAML 1.1 tools turn a bare off into
		for _, setting := range []string{"fast", "2", "extra", "EXTRA", "false"} {
			t.Run(setting, func(t *testing.T) {
				dir := t.TempDir()
				ss, err := startStorageService(t, dir, setting)
				require.ErrorContains(t, err, fmt.Sprintf("storage.anyStoreSynchronous: invalid value %q", setting))
				require.ErrorContains(t, err, "want off, normal or full")
				assert.Nil(t, ss.indexStorage)
				assert.NoDirExists(t, filepath.Join(dir, "new"))
			})
		}
	})
}

// storeSynchronous returns PRAGMA synchronous of the connection db's write
// transactions run on. any-store has no raw SQL, so the test takes that
// connection out of a write transaction by reflection.
func storeSynchronous(t *testing.T, db anystore.DB) int {
	t.Helper()
	tx, err := db.WriteTx(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	con := structField(t, reflect.ValueOf(tx), "con")
	conn := structField(t, con, "conn")
	require.True(t, conn.Type() == reflect.TypeFor[*sqlite.Conn]() && !conn.IsNil(), "any-store's conn field is not a *sqlite.Conn")
	level := -1
	err = sqlitex.ExecuteTransient((*sqlite.Conn)(conn.UnsafePointer()), "PRAGMA synchronous", &sqlitex.ExecOptions{
		ResultFunc: func(stmt *sqlite.Stmt) error {
			level = stmt.ColumnInt(0)
			return nil
		},
	})
	require.NoError(t, err)
	return level
}

// structField returns the named field of v, dereferencing pointers and
// interfaces first, and fails the test instead of panicking when any-store's
// internals no longer have that shape.
func structField(t *testing.T, v reflect.Value, name string) reflect.Value {
	t.Helper()
	for v.IsValid() && (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) {
		require.False(t, v.IsNil(), "any-store's %s holder is nil", name)
		v = v.Elem()
	}
	require.True(t, v.IsValid() && v.Kind() == reflect.Struct, "any-store's %s holder is not a struct", name)
	f := v.FieldByName(name)
	require.True(t, f.IsValid(), "any-store has no %s field", name)
	return f
}

func TestSpaceStorage_GetSpaceStats_CalcMedian(t *testing.T) {
	l1 := []int{1, 3, 2}
	l2 := []int{1}
	l3 := []int{3, 3, 3, 3, 2, 22, 2, 2, 2, 2, 1, 1, 1, 1, 1, 111}
	sort.Ints(l1)
	sort.Ints(l2)
	sort.Ints(l3)
	assertFloat64(t, 2.0, calcMedian(l1), "should have a correct median on odd-sized slice")
	assertFloat64(t, 1.0, calcMedian(l2), "should have a correct median on even-sized slice")
	assertFloat64(t, 2.0, calcMedian(l3), "should have a correct median on mixed-value slice")
}

func TestSpaceStorage_GetSpaceStats_CalcAvg(t *testing.T) {
	l1 := []int{1, 3, 2}
	l2 := []int{1}
	l3 := []int{3, 3, 3, 3, 2, 22, 2, 2, 2, 2, 1, 1, 1, 1, 1, 111}

	assertFloat64(t, 2.0, calcAvg(l1), "should have a correct avg 1")
	assertFloat64(t, 1.0, calcAvg(l2), "should have a correct avg 2")
	assertFloat64(t, 10.0, calcAvg(l3), "should have a correct avg 3")

}

func TestSpaceStorage_GetSpaceStats_CalcP95(t *testing.T) {
	l1 := []int{1, 3, 2, 4}
	l2 := []int{1, 2}
	l3 := []int{3, 3, 3, 3, 2, 22, 2, 2, 2, 2, 1, 1, 1, 1, 1, 111}
	l4 := []int{1}
	sort.Ints(l1)
	sort.Ints(l2)
	sort.Ints(l3)

	assertFloat64(t, 3.85, calcP95(l1), "should have a correct p95 1")
	assertFloat64(t, 1.95, calcP95(l2), "should have a correct p95 2")
	assertFloat64(t, 44.25, calcP95(l3), "should have a correct p95 3")
	assertFloat64(t, 1.0, calcP95(l4), "should have a correct p95 4")
}

func assertFloat64(t *testing.T, a, b float64, msg string) {
	tolerance := 10e-4
	ok := math.Abs(a-b) <= tolerance
	require.True(t, ok, msg, fmt.Sprintf("(%.4f !~ %.4f)", a, b))
}

type mockConfigGetter struct {
	tempStoreNew        string
	tempStoreOld        string
	anyStoreSynchronous string
}

func (m mockConfigGetter) Init(a *app.App) (err error) {
	return nil
}

func (m mockConfigGetter) Name() (name string) {
	return "config"
}

func (m mockConfigGetter) GetStorage() Config {
	return Config{
		Path:                m.tempStoreOld,
		AnyStorePath:        m.tempStoreNew,
		AnyStoreSynchronous: m.anyStoreSynchronous,
	}
}

var ctx = context.Background()

var errNotDone = errors.New("not done")

// brokenIndex can't write a status.
type brokenIndex struct {
	IndexStorage
}

func (brokenIndex) SetSpaceStatus(context.Context, string, SpaceStatus, string) error {
	return errNotDone
}

func TestStorageService_DeleteSpaceStorage_Exclusive(t *testing.T) {
	const spaceId = "space.1"
	// deleteWithWaiter deletes the space while another load of it waits
	deleteWithWaiter := func(t *testing.T, ctx context.Context, ss *storageService, onWait func()) (waiter chan error, err error) {
		waiter = make(chan error, 1)
		ss.OnDeleteStorage(func(context.Context, string) {
			go func() {
				waiter <- ss.TryLockAndDo(context.Background(), spaceId, func() error {
					t.Error("locked during the deletion")
					return errNotDone
				})
			}()
			synctest.Wait()
			assert.Empty(t, waiter, "the load doesn't wait for the deletion")
			onWait()
		})
		closed, err := ss.DeleteSpaceStorage(ctx, spaceId, SpaceStatusRemove)
		assert.True(t, closed)
		return
	}
	run := func(name string, test func(t *testing.T, ss *storageService)) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ss := newStorageService(t)
				defer ss.Close(ctx)
				defer ss.cache.Close() // ends its GC goroutine
				require.NoError(t, os.MkdirAll(ss.StoreDir(spaceId), 0o755))
				test(t, ss)
			})
		})
	}
	run("other loads wait", func(t *testing.T, ss *storageService) {
		waiter, err := deleteWithWaiter(t, ctx, ss, func() {})
		require.NoError(t, err)
		// they get the same answer as a load after the deletion
		waitErr := <-waiter
		_, err = ss.WaitSpaceStorage(ctx, spaceId)
		require.Error(t, err)
		require.Equal(t, err, waitErr)
	})
	run("other loads don't get the error of the deletion", func(t *testing.T, ss *storageService) {
		ss.indexStorage = brokenIndex{ss.indexStorage}
		waiter, err := deleteWithWaiter(t, ctx, ss, func() {})
		require.ErrorIs(t, err, errNotDone)
		require.ErrorIs(t, <-waiter, ErrLocked)
	})
	run("status is written after the context ended", func(t *testing.T, ss *storageService) {
		deleteCtx, cancel := context.WithCancel(ctx)
		waiter, err := deleteWithWaiter(t, deleteCtx, ss, cancel)
		require.NoError(t, err)
		// the cache repeats the load for the waiter then: the status refuses it
		waitErr := <-waiter
		require.Error(t, waitErr)
		require.NotErrorIs(t, waitErr, ErrLocked)
	})
	run("moved keeps the status of an archiver that ended just before", func(t *testing.T, ss *storageService) {
		deleted := make(chan error, 1)
		require.ErrorIs(t, ss.TryLockAndDo(ctx, spaceId, func() error {
			go func() {
				_, err := ss.DeleteSpaceStorage(ctx, spaceId, SpaceStatusMoved)
				deleted <- err
			}()
			synctest.Wait()
			require.NoError(t, ss.indexStorage.SetSpaceStatus(ctx, spaceId, SpaceStatusArchived, ""))
			return errNotDone
		}), errNotDone)
		require.NoError(t, <-deleted)
		require.NoDirExists(t, ss.StoreDir(spaceId))
		status, err := ss.indexStorage.SpaceStatus(ctx, spaceId)
		require.NoError(t, err)
		require.Equal(t, SpaceStatusArchived, status)
	})
	run("moved replaces a missing status", func(t *testing.T, ss *storageService) {
		require.NoError(t, ss.indexStorage.UpdateHash(ctx, SpaceUpdate{SpaceId: spaceId, NewHash: "hash"}))
		require.NoError(t, ss.indexStorage.Unindex(ctx, spaceId))
		_, err := ss.DeleteSpaceStorage(ctx, spaceId, SpaceStatusMoved)
		require.NoError(t, err)
		// as Ok it would be fetched again
		status, err := ss.indexStorage.SpaceStatus(ctx, spaceId)
		require.NoError(t, err)
		require.Equal(t, SpaceStatusMoved, status)
	})
	run("a load that fails is waited out", func(t *testing.T, ss *storageService) {
		deleted := make(chan error, 1)
		require.ErrorIs(t, ss.TryLockAndDo(ctx, spaceId, func() error {
			go func() {
				_, err := ss.DeleteSpaceStorage(ctx, spaceId, SpaceStatusRemove)
				deleted <- err
			}()
			synctest.Wait()
			assert.Empty(t, deleted, "deleted during another load")
			return spacestorage.ErrSpaceStorageMissing
		}), spacestorage.ErrSpaceStorageMissing)
		require.NoError(t, <-deleted)
		require.NoDirExists(t, ss.StoreDir(spaceId))
	})
}

// cancelCache ends a context when a container is removed.
type cancelCache struct {
	ocache.OCache
	cancel context.CancelFunc
	// lost lets another remover win
	lost bool
}

func (c cancelCache) Remove(ctx context.Context, id string) (ok bool, err error) {
	defer c.cancel()
	if c.lost {
		return false, nil
	}
	return c.OCache.Remove(ctx, id)
}

func TestStorageService_DeleteSpaceStorage_Closed(t *testing.T) {
	for _, lost := range []bool{true, false} {
		ss := newStorageService(t)
		payload := NewStorageCreatePayload(t)
		spaceId := payload.SpaceHeaderWithId.Id
		st, err := ss.CreateSpaceStorage(ctx, payload)
		require.NoError(t, err)

		// the time is up after the db was closed: the data stays
		deleteCtx, cancel := context.WithCancel(ctx)
		cache := ss.cache
		ss.cache = cancelCache{OCache: cache, cancel: cancel, lost: lost}
		closed, err := ss.DeleteSpaceStorage(deleteCtx, spaceId, SpaceStatusMoved)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, !lost, closed)
		require.True(t, ss.SpaceExists(spaceId))

		ss.cache = cache
		_, err = st.StateStorage().GetState(ctx)
		require.Equal(t, closed, err != nil, "closed tells whether the db is closed")
		require.Equal(t, closed, IsClosed(st), "the space of an open db isn't evicted")
		if closed {
			// a load that found the container before it was closed
			_, err = st.(*nodeStorage).cont.Acquire()
			require.ErrorIs(t, err, ErrClosed)
		}
		require.NoError(t, st.Close(ctx))
		require.NoError(t, ss.ForceRemove(spaceId))
		require.NoError(t, ss.Close(ctx))
	}
}

func newStorageService(t *testing.T) *storageService {
	return newStorageServiceWithDir(t, t.TempDir())
}

func newStorageServiceWithDir(t *testing.T, tempDir string) *storageService {
	ss, _ := startStorageService(t, tempDir, "")
	return ss
}

// startStorageService starts the storage service in tempDir with
// storage.anyStoreSynchronous set to synchronous, and returns the start error.
func startStorageService(t *testing.T, tempDir, synchronous string) (*storageService, error) {
	ss := New()
	a := new(app.App)

	ctrl := gomock.NewController(t)
	archive := mock_archive.NewMockArchive(ctrl)
	anymock.ExpectComp(archive.EXPECT(), archiveCName)

	t.Cleanup(ctrl.Finish)

	a.Register(mockConfigGetter{
		tempStoreNew:        filepath.Join(tempDir, "new"),
		tempStoreOld:        filepath.Join(tempDir, "old"),
		anyStoreSynchronous: synchronous,
	}).Register(ss).Register(archive)
	err := a.Start(ctx)
	return ss.(*storageService), err
}
