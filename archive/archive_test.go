package archive

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	anystore "github.com/anyproto/any-store"
	"github.com/anyproto/any-store/anyenc"
	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/testutil/anymock"
	"github.com/anyproto/go-sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/anyproto/any-sync-node/archive/archivestore"
	"github.com/anyproto/any-sync-node/archive/archivestore/mock_archivestore"
	"github.com/anyproto/any-sync-node/nodestorage"
	"github.com/anyproto/any-sync-node/nodestorage/mock_nodestorage"
	"github.com/anyproto/any-sync-node/nodesync"
	"github.com/anyproto/any-sync-node/nodesync/mock_nodesync"
)

var ctx = context.Background()

func TestArchive_Archive(t *testing.T) {
	fx := newFixture(t)

	var spaceId = "space.id"

	tmpDir, err := os.MkdirTemp("", "")
	require.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	spaceDir := filepath.Join(tmpDir, "spaceid")
	require.NoError(t, os.Mkdir(spaceDir, 0755))

	fx.storage.EXPECT().StoreDir(spaceId).Return(spaceDir).AnyTimes()

	db, err := anystore.Open(ctx, filepath.Join(spaceDir, "test.db"), nil)
	require.NoError(t, err)
	_, err = db.CreateCollection(ctx, "test")
	require.NoError(t, err)

	fx.storage.EXPECT().
		TryLockAndOpenDb(ctx, spaceId, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, openFunc nodestorage.DoAfterOpenFunc) error {
			return openFunc(db)
		})

	fx.archiveStore.EXPECT().Put(ctx, spaceId, gomock.Any()).DoAndReturn(func(ctx context.Context, spaceId string, rd io.ReadSeeker) error {
		bytes, err := io.ReadAll(rd)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(tmpDir, "archive.gz"), bytes, 0644))
		return nil
	})

	fx.indexStorage.EXPECT().MarkArchived(ctx, spaceId, gomock.Not(0), gomock.Not(0))

	require.NoError(t, fx.Archive.(*archive).Archive(ctx, spaceId))

	_, err = os.Stat(spaceDir)
	require.True(t, os.IsNotExist(err))

	fx.archiveStore.EXPECT().Get(ctx, spaceId).DoAndReturn(func(_ context.Context, _ string) (io.ReadCloser, error) {
		return os.Open(filepath.Join(tmpDir, "archive.gz"))
	})

	fx.indexStorage.EXPECT().SetSpaceStatus(ctx, spaceId, nodestorage.SpaceStatusOk, "")
	// restore keeps the archive object: restore is a copy, not a move

	require.NoError(t, fx.Restore(ctx, spaceId))

	db, err = anystore.Open(ctx, filepath.Join(spaceDir, "store.db"), nil)
	require.NoError(t, err)
	coll, err := db.GetCollectionNames(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"test"}, coll)
}

func TestArchive_Restore_notOnDisk(t *testing.T) {
	fx := newFixture(t)
	const spaceId = "space.id"
	spaceDir := t.TempDir()
	fx.storage.EXPECT().StoreDir(spaceId).Return(spaceDir).AnyTimes()
	fx.archiveStore.EXPECT().Get(ctx, spaceId).DoAndReturn(func(context.Context, string) (io.ReadCloser, error) {
		var object bytes.Buffer
		gw := gzip.NewWriter(&object)
		_, err := gw.Write([]byte("store"))
		return io.NopCloser(&object), errors.Join(err, gw.Close())
	})
	// the null device takes every write, but can't be synced
	require.NoError(t, os.Symlink(os.DevNull, filepath.Join(spaceDir, "store.db")))

	// the space stays archived: the mock expects no SetSpaceStatus
	require.ErrorContains(t, fx.Restore(ctx, spaceId), "sync "+filepath.Join(spaceDir, "store.db"))
	require.NoDirExists(t, spaceDir)
}

type fixture struct {
	Archive
	a            *app.App
	archiveStore *mock_archivestore.MockArchiveStore
	nodeSync     *mock_nodesync.MockNodeSync
	storage      *mock_nodestorage.MockNodeStorage
	indexStorage *mock_nodestorage.MockIndexStorage
}

func newFixture(t *testing.T) *fixture {
	ctrl := gomock.NewController(t)
	fx := &fixture{
		a:            new(app.App),
		archiveStore: mock_archivestore.NewMockArchiveStore(ctrl),
		nodeSync:     mock_nodesync.NewMockNodeSync(ctrl),
		storage:      mock_nodestorage.NewMockNodeStorage(ctrl),
		indexStorage: mock_nodestorage.NewMockIndexStorage(ctrl),
		Archive:      New(),
	}

	anymock.ExpectComp(fx.archiveStore.EXPECT(), archivestore.CName)
	anymock.ExpectComp(fx.nodeSync.EXPECT(), nodesync.CName)
	anymock.ExpectComp(fx.storage.EXPECT(), nodestorage.CName)
	var ch = make(chan struct{})
	close(ch)
	fx.nodeSync.EXPECT().WaitSyncOnStart().AnyTimes().Return(ch)
	fx.storage.EXPECT().IndexStorage().AnyTimes().Return(fx.indexStorage)
	fx.a.Register(fx.archiveStore).
		Register(fx.nodeSync).
		Register(fx.storage).
		Register(&testConfig{}).
		Register(fx.Archive)

	require.NoError(t, fx.a.Start(ctx))

	t.Cleanup(func() {
		require.NoError(t, fx.a.Close(ctx))
		ctrl.Finish()
	})

	return fx
}

type testConfig struct {
}

func (t testConfig) Init(_ *app.App) error {
	return nil
}

func (t testConfig) Name() string {
	return "config"
}

func (t testConfig) GetArchive() Config {
	return Config{}
}

func TestArchive_check_missingStore(t *testing.T) {
	const spaceId = "space.id"
	for name, openErr := range map[string]error{
		"without data: a new copy is not refused":                               spacestorage.ErrSpaceStorageMissing,
		"without data, a neighbour that is asked for it doesn't have it either": spacesyncproto.ErrSpaceMissing,
	} {
		t.Run(name, func(t *testing.T) {
			fx := newFixture(t)
			gomock.InOrder(
				fx.indexStorage.EXPECT().FindOldestInactiveSpace(ctx, gomock.Any(), 0).Return(spaceId, nil),
				fx.storage.EXPECT().TryLockAndOpenDb(ctx, spaceId, gomock.Any()).Return(openErr),
				fx.indexStorage.EXPECT().SpaceStatusEntry(ctx, spaceId).Return(nodestorage.SpaceStatusEntry{Unindexed: true}, nil),
				fx.indexStorage.EXPECT().FindOldestInactiveSpace(ctx, gomock.Any(), 0).Return("", anystore.ErrDocNotFound),
			)
			require.NoError(t, fx.Archive.(*archive).check(ctx))
		})
	}
	// no open has seen the store go, so nodehead still has the hash
	t.Run("no store.db: the repairer takes over", func(t *testing.T) {
		fx := newFixture(t)
		gomock.InOrder(
			fx.indexStorage.EXPECT().FindOldestInactiveSpace(ctx, gomock.Any(), 0).Return(spaceId, nil),
			fx.storage.EXPECT().TryLockAndOpenDb(ctx, spaceId, gomock.Any()).Return(spacestorage.ErrSpaceStorageMissing),
			fx.indexStorage.EXPECT().SpaceStatusEntry(ctx, spaceId).Return(nodestorage.SpaceStatusEntry{NewHash: "hash"}, nil),
			fx.indexStorage.EXPECT().MarkError(ctx, spaceId, gomock.Any()).Return(nil),
		)
		require.NoError(t, fx.Archive.(*archive).check(ctx))
	})
	for name, openErr := range map[string]error{
		"damaged: the repairer takes over":                      nodestorage.ErrStoreDamaged,
		"damaged and can't be moved away: the repairer retries": fmt.Errorf("%w; can't move", sqlite.ResultCorrupt.ToError()),
	} {
		t.Run(name, func(t *testing.T) {
			fx := newFixture(t)
			gomock.InOrder(
				fx.indexStorage.EXPECT().FindOldestInactiveSpace(ctx, gomock.Any(), 0).Return(spaceId, nil),
				fx.storage.EXPECT().TryLockAndOpenDb(ctx, spaceId, gomock.Any()).Return(openErr),
				fx.indexStorage.EXPECT().SpaceStatusEntry(ctx, spaceId).Return(nodestorage.SpaceStatusEntry{Unindexed: true}, nil),
				fx.indexStorage.EXPECT().MarkError(ctx, spaceId, gomock.Any()).Return(nil),
			)
			require.NoError(t, fx.Archive.(*archive).check(ctx))
		})
	}
}

func TestArchive_ForceArchive(t *testing.T) {
	fx := newFixture(t)
	tmpDir := t.TempDir()

	spaceId := "force.id"
	// prepare a dump dir with a store.db like DumpStorage produces,
	// including the space state the snapshot heads are read from
	db, err := anystore.Open(ctx, filepath.Join(tmpDir, "store.db"), nil)
	require.NoError(t, err)
	_, err = db.CreateCollection(ctx, "test")
	require.NoError(t, err)
	stateColl, err := db.Collection(ctx, "state")
	require.NoError(t, err)
	arena := &anyenc.Arena{}
	stateDoc := arena.NewObject()
	stateDoc.Set("id", arena.NewString(spaceId))
	stateDoc.Set("oh", arena.NewString("snap-old"))
	stateDoc.Set("nh", arena.NewString("snap-new"))
	require.NoError(t, stateColl.Insert(ctx, stateDoc))
	require.NoError(t, db.Close())
	fx.storage.EXPECT().
		DumpStorage(ctx, spaceId, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, do func(path string) error) error {
			return do(tmpDir)
		})
	var uploaded int
	fx.archiveStore.EXPECT().Put(ctx, spaceId, gomock.Any()).DoAndReturn(func(_ context.Context, _ string, rd io.ReadSeeker) error {
		data, err := io.ReadAll(rd)
		require.NoError(t, err)
		uploaded = len(data)
		return nil
	})

	// no MarkArchived, no local deletion: the space stays live
	hash, compressedSize, uncompressedSize, err := fx.ForceArchive(ctx, spaceId)
	require.NoError(t, err)
	assert.Equal(t, "snap-new", hash)
	assert.Greater(t, compressedSize, int64(0))
	assert.Greater(t, uncompressedSize, int64(0))
	assert.Equal(t, int(compressedSize), uploaded)
	_, err = os.Stat(filepath.Join(tmpDir, "store.db"))
	assert.NoError(t, err)
}

func TestArchive_check_StatusChanged(t *testing.T) {
	fx := newFixture(t)
	const spaceId = "moved.id"
	fx.indexStorage.EXPECT().FindOldestInactiveSpace(ctx, gomock.Any(), 0).Return(spaceId, nil)
	// the space is handed off before the archiver gets it
	fx.storage.EXPECT().TryLockAndOpenDb(ctx, spaceId, gomock.Any()).Return(errors.New("unknown status"))
	fx.indexStorage.EXPECT().SpaceStatusEntry(ctx, spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusMoved}, nil)
	fx.indexStorage.EXPECT().FindOldestInactiveSpace(ctx, gomock.Any(), 0).Return("", anystore.ErrDocNotFound)
	// no MarkError: the status stays
	require.NoError(t, fx.Archive.(*archive).check(ctx))
}

func TestArchive_QueueRestore(t *testing.T) {
	fx := newFixture(t)
	spaceId := "eager.id"

	restored := make(chan struct{})
	fx.storage.EXPECT().
		TryLockAndOpenDb(gomock.Any(), spaceId, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, _ nodestorage.DoAfterOpenFunc) error {
			close(restored)
			return nil
		})

	fx.QueueRestore(spaceId)
	select {
	case <-restored:
	case <-time.After(time.Second * 5):
		t.Fatal("eager restore was not triggered")
	}
}

func TestArchive_sweepDecision(t *testing.T) {
	const spaceId = "space.id"
	for name, tt := range map[string]struct {
		entry        nodestorage.SpaceStatusEntry
		exists, want bool
	}{
		"live":              {exists: true, want: true},
		"no db":             {},
		"db is not indexed": {entry: nodestorage.SpaceStatusEntry{Unindexed: true}, exists: true},
		"archived":          {entry: nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusArchived}, exists: true},
	} {
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			storage := mock_nodestorage.NewMockNodeStorage(ctrl)
			index := mock_nodestorage.NewMockIndexStorage(ctrl)
			index.EXPECT().SpaceStatusEntry(ctx, spaceId).Return(tt.entry, nil)
			storage.EXPECT().SpaceExists(spaceId).Return(tt.exists).AnyTimes()

			remove, err := (&archive{storageProvider: storage}).sweepDecision(ctx, index, spaceId, 0)
			require.NoError(t, err)
			assert.Equal(t, tt.want, remove)
		})
	}
}
