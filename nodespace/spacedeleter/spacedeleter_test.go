package spacedeleter

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/nodeconf/mock_nodeconf"
	"github.com/anyproto/any-sync/testutil/anymock"
	"github.com/stretchr/testify/assert"

	"github.com/anyproto/any-sync-node/archive/archivestore"
	"github.com/anyproto/any-sync-node/archive/archivestore/mock_archivestore"
	"github.com/anyproto/any-sync-node/archive/mock_archive"
	"github.com/anyproto/any-sync-node/nodehead"
	"github.com/anyproto/any-sync-node/nodehead/mock_nodehead"
	"github.com/anyproto/any-sync-node/nodespace"
	"github.com/anyproto/any-sync-node/nodespace/mock_nodespace"
	"github.com/anyproto/any-sync-node/nodestorage"
	"github.com/anyproto/any-sync-node/nodestorage/mock_nodestorage"
	"github.com/anyproto/any-sync-node/nodesync"
	"github.com/anyproto/any-sync-node/nodesync/mock_nodesync"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/coordinator/coordinatorclient"
	"github.com/anyproto/any-sync/coordinator/coordinatorclient/mock_coordinatorclient"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

var ctx = context.Background()

func TestSpaceDeleter_Run_Ok(t *testing.T) {
	fx := newSpaceDeleterFixture(t)
	defer fx.stop(t)
	fx.nodeConf.EXPECT().IsResponsible(gomock.Any()).Return(true).AnyTimes()
	payload := nodestorage.NewStorageCreatePayload(t)
	store, err := fx.storage.CreateSpaceStorage(ctx, payload)
	require.NoError(t, err)
	err = store.StateStorage().SetHash(ctx, "456")
	require.NoError(t, err)
	lg := mockDeletionLog(store.Id())
	fx.spaceService.EXPECT().EvictSpace(store.Id())

	fx.coordClient.EXPECT().DeletionLog(gomock.Any(), "", logLimit).Return(lg, nil).AnyTimes()
	store.Close(context.Background())

	close(fx.waiterChan)
	<-fx.deleter.testChan

	id, err := fx.storage.IndexStorage().DeletionLogId(ctx)
	require.NoError(t, err)
	require.Equal(t, lg[2].Id, id)
	store, err = fx.storage.WaitSpaceStorage(ctx, payload.SpaceHeaderWithId.Id)
	require.Error(t, err)
	status, err := fx.storage.IndexStorage().SpaceStatus(ctx, payload.SpaceHeaderWithId.Id)
	require.NoError(t, err)
	require.Equal(t, nodestorage.SpaceStatusRemove, status)
	var allIds []string
	fx.storage.IndexStorage().ReadHashes(ctx, func(update nodestorage.SpaceUpdate) (bool, error) {
		allIds = append(allIds, update.SpaceId)
		return true, nil
	})
	assert.Equal(t, []string{"space1"}, allIds)
}

func TestSpaceDeleter_Run_Remove_Ok(t *testing.T) {
	fx := newSpaceDeleterFixture(t)
	defer fx.stop(t)
	fx.nodeConf.EXPECT().IsResponsible(gomock.Any()).Return(true).AnyTimes()
	payload := nodestorage.NewStorageCreatePayload(t)
	store, err := fx.storage.CreateSpaceStorage(ctx, payload)
	require.NoError(t, err)
	lg := mockDeletionLogNewPush(store.Id())
	fx.spaceService.EXPECT().EvictSpace(store.Id())

	fx.coordClient.EXPECT().DeletionLog(gomock.Any(), "", logLimit).Return(lg, nil).AnyTimes()
	store.Close(context.Background())

	close(fx.waiterChan)
	<-fx.deleter.testChan

	id, err := fx.storage.IndexStorage().DeletionLogId(ctx)
	require.NoError(t, err)
	require.Equal(t, lg[3].Id, id)
	status, err := fx.storage.IndexStorage().SpaceStatus(ctx, payload.SpaceHeaderWithId.Id)
	require.NoError(t, err)
	require.Equal(t, nodestorage.SpaceStatusRemove, status)
}

func TestSpaceDeleter_Run_Quarantined(t *testing.T) {
	fx := newSpaceDeleterFixture(t)
	defer fx.stop(t)
	fx.nodeConf.EXPECT().IsResponsible(gomock.Any()).Return(true).AnyTimes()
	quarantine := func(spaceId string) (path string) {
		require.NoError(t, os.MkdirAll(fx.storage.StoreDir(spaceId), 0o755))
		path, err := fx.storage.QuarantineSpace(ctx, spaceId)
		require.NoError(t, err)
		return path
	}
	deleted, cancelled, pending := quarantine("space3"), quarantine("space1"), quarantine("space2")

	fx.spaceService.EXPECT().EvictSpace("space3")
	fx.coordClient.EXPECT().DeletionLog(gomock.Any(), "", logLimit).Return(mockDeletionLog("space3"), nil).AnyTimes()
	close(fx.waiterChan)
	<-fx.deleter.testChan

	assert.NoDirExists(t, deleted)
	assert.DirExists(t, cancelled)
	assert.DirExists(t, pending)
}

func TestSpaceDeleter_Run_RepeatedRecord(t *testing.T) {
	fx := newSpaceDeleterFixture(t)
	defer fx.stop(t)
	fx.nodeConf.EXPECT().IsResponsible(gomock.Any()).Return(true).AnyTimes()
	require.NoError(t, os.MkdirAll(fx.storage.StoreDir("space3"), 0o755))
	quarantined, err := fx.storage.QuarantineSpace(ctx, "space3")
	require.NoError(t, err)
	// the node stopped before the end of the deletion
	require.NoError(t, fx.storage.IndexStorage().SetSpaceStatus(ctx, "space3", nodestorage.SpaceStatusRemove, ""))

	lg := mockDeletionLog("space3")
	fx.coordClient.EXPECT().DeletionLog(gomock.Any(), "", logLimit).Return(lg, nil).AnyTimes()
	close(fx.waiterChan)
	<-fx.deleter.testChan

	assert.NoDirExists(t, quarantined)
	id, err := fx.storage.IndexStorage().DeletionLogId(ctx)
	require.NoError(t, err)
	assert.Equal(t, lg[2].Id, id)
}

func TestSpaceDeleter_Run_AdoptedMeanwhile(t *testing.T) {
	fx := newSpaceDeleterFixture(t)
	defer fx.stop(t)
	fx.nodeConf.EXPECT().IsResponsible(gomock.Any()).Return(true).AnyTimes()
	fx.spaceService.EXPECT().EvictSpace("space3")
	// an adoption that began before the deletion ends while the object is deleted
	fx.deleteObject = func(ctx context.Context) error {
		return fx.storage.IndexStorage().MarkArchivedRemote(ctx, "space3", "hash", 1, 1)
	}
	fx.coordClient.EXPECT().DeletionLog(gomock.Any(), "", logLimit).Return(mockDeletionLog("space3"), nil).AnyTimes()
	close(fx.waiterChan)
	<-fx.deleter.testChan

	// the record isn't processed again
	status, err := fx.storage.IndexStorage().SpaceStatus(ctx, "space3")
	require.NoError(t, err)
	assert.Equal(t, nodestorage.SpaceStatusRemove, status)
}

func TestSpaceDeleter_Run_QuarantineUnreadable(t *testing.T) {
	fx := newSpaceDeleterFixture(t)
	defer fx.stop(t)
	fx.nodeConf.EXPECT().IsResponsible(gomock.Any()).Return(true).AnyTimes()
	require.NoError(t, os.WriteFile(fx.storage.StoreDir(".quarantine"), nil, 0o644))

	fx.spaceService.EXPECT().EvictSpace("space3")
	lg := mockDeletionLog("space3")
	fx.coordClient.EXPECT().DeletionLog(gomock.Any(), "", logLimit).Return(lg, nil).AnyTimes()
	close(fx.waiterChan)
	<-fx.deleter.testChan

	id, err := fx.storage.IndexStorage().DeletionLogId(ctx)
	require.NoError(t, err)
	assert.Equal(t, lg[2].Id, id)
}

func TestSpaceDeleter_Run_Ok_NotResponsible(t *testing.T) {
	fx := newSpaceDeleterFixture(t)
	defer fx.stop(t)
	fx.nodeConf.EXPECT().IsResponsible(gomock.Any()).Return(false).AnyTimes()
	payload := nodestorage.NewStorageCreatePayload(t)
	store, err := fx.storage.CreateSpaceStorage(ctx, payload)
	require.NoError(t, err)
	lg := mockDeletionLogNotResponsible(store.Id())

	fx.coordClient.EXPECT().DeletionLog(gomock.Any(), "", logLimit).Return(lg, nil).AnyTimes()
	store.Close(context.Background())

	close(fx.waiterChan)
	<-fx.deleter.testChan

	id, err := fx.storage.IndexStorage().DeletionLogId(ctx)
	require.NoError(t, err)
	require.Equal(t, lg[0].Id, id)
	status, err := fx.storage.IndexStorage().SpaceStatus(ctx, payload.SpaceHeaderWithId.Id)
	require.NoError(t, err)
	require.Equal(t, nodestorage.SpaceStatusNotResponsible, status)
}

func TestSpaceDeleter_Run_Ok_NoStorage(t *testing.T) {
	fx := newSpaceDeleterFixture(t)
	defer fx.stop(t)
	fx.nodeConf.EXPECT().IsResponsible(gomock.Any()).Return(true).AnyTimes()
	lg := mockDeletionLog("space3")
	fx.spaceService.EXPECT().EvictSpace("space3")

	fx.coordClient.EXPECT().DeletionLog(gomock.Any(), "", logLimit).Return(lg, nil).AnyTimes()

	close(fx.waiterChan)
	<-fx.deleter.testChan

	id, err := fx.storage.IndexStorage().DeletionLogId(ctx)
	require.NoError(t, err)
	require.Equal(t, lg[2].Id, id)
	status, err := fx.storage.IndexStorage().SpaceStatus(ctx, "space3")
	require.NoError(t, err)
	require.Equal(t, nodestorage.SpaceStatusRemove, status)
}

func TestSpaceDeleter_TimeoutRepeatsRecord(t *testing.T) {
	fx := newSpaceDeleterFixture(t)
	defer fx.stop(t)
	payload := nodestorage.NewStorageCreatePayload(t)
	spaceId := payload.SpaceHeaderWithId.Id
	_, err := fx.storage.CreateSpaceStorage(ctx, payload)
	require.NoError(t, err)
	rec := &coordinatorproto.DeletionLogRecord{Id: "1", SpaceId: spaceId, Status: coordinatorproto.DeletionLogRecordStatus_Remove}

	// the time is up during the deletion of the archive object: the space is
	// removed, but the cursor stays
	recordCtx, cancel := context.WithCancel(ctx)
	fx.deleteObject = func(ctx context.Context) error {
		cancel()
		return ctx.Err()
	}
	fx.spaceService.EXPECT().EvictSpace(spaceId)
	require.ErrorIs(t, fx.deleter.processDeletionRecord(recordCtx, rec), context.Canceled)
	require.False(t, fx.storage.SpaceExists(spaceId))
	status, err := fx.storage.IndexStorage().SpaceStatus(ctx, spaceId)
	require.NoError(t, err)
	require.Equal(t, nodestorage.SpaceStatusRemove, status)
	_, err = fx.storage.IndexStorage().DeletionLogId(ctx)
	require.ErrorIs(t, err, nodestorage.ErrNoDeletionLogId)

	var deleted bool
	fx.deleteObject = func(context.Context) error {
		deleted = true
		return nil
	}
	require.NoError(t, fx.deleter.processDeletionRecord(ctx, rec))
	require.True(t, deleted, "the object is deleted in the next pass")
	id, err := fx.storage.IndexStorage().DeletionLogId(ctx)
	require.NoError(t, err)
	require.Equal(t, rec.Id, id)
}

func TestSpaceDeleter_FailedDeletion(t *testing.T) {
	const spaceId = "space.1"
	deleteErr := errors.New("no status")
	for _, closed := range []bool{true, false} {
		ctrl := gomock.NewController(t)
		storage := mock_nodestorage.NewMockNodeStorage(ctrl)
		index := mock_nodestorage.NewMockIndexStorage(ctrl)
		spaces := mock_nodespace.NewMockService(ctrl)
		s := &spaceDeleter{deletionStorage: index, storageProvider: storage, spaceService: spaces}

		index.EXPECT().SpaceStatus(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusRemovePrepare, nil)
		storage.EXPECT().DeleteSpaceStorage(gomock.Any(), spaceId, nodestorage.SpaceStatusRemove).Return(closed, deleteErr)
		if closed {
			// the space would be used without its db
			spaces.EXPECT().EvictSpace(spaceId)
		}
		// no SetDeletionLogId: the next pass processes the record again
		require.ErrorIs(t, s.processDeletionRecord(ctx, &coordinatorproto.DeletionLogRecord{
			Id: "1", SpaceId: spaceId, Status: coordinatorproto.DeletionLogRecordStatus_Remove,
		}), deleteErr)
	}
}

type forceRemover interface {
	nodestorage.NodeStorage
	ForceRemove(id string) (err error)
}

func TestSpaceDeleter_Run_Ok_EmptyStorage(t *testing.T) {
	fx := newSpaceDeleterFixture(t)
	defer fx.stop(t)
	fx.nodeConf.EXPECT().IsResponsible(gomock.Any()).Return(true).AnyTimes()
	payload := nodestorage.NewStorageCreatePayload(t)
	store, err := fx.storage.CreateSpaceStorage(ctx, payload)
	require.NoError(t, err)
	lg := mockDeletionLog(store.Id())
	fx.spaceService.EXPECT().EvictSpace(store.Id())
	collNames, err := store.AnyStore().GetCollectionNames(ctx)
	require.NoError(t, err)
	for _, name := range collNames {
		coll, err := store.AnyStore().Collection(ctx, name)
		require.NoError(t, err)
		err = coll.Drop(ctx)
		require.NoError(t, err)
	}
	collNames, err = store.AnyStore().GetCollectionNames(ctx)
	require.NoError(t, err)
	require.Empty(t, collNames)
	err = fx.storage.(forceRemover).ForceRemove(store.Id())
	require.NoError(t, err)

	fx.coordClient.EXPECT().DeletionLog(gomock.Any(), "", logLimit).Return(lg, nil).AnyTimes()
	store.Close(context.Background())

	close(fx.waiterChan)
	<-fx.deleter.testChan

	id, err := fx.storage.IndexStorage().DeletionLogId(ctx)
	require.NoError(t, err)
	require.Equal(t, lg[2].Id, id)
	store, err = fx.storage.WaitSpaceStorage(context.Background(), payload.SpaceHeaderWithId.Id)
	require.Error(t, err)
	status, err := fx.storage.IndexStorage().SpaceStatus(ctx, payload.SpaceHeaderWithId.Id)
	require.NoError(t, err)
	require.Equal(t, nodestorage.SpaceStatusRemove, status)
}

func mockDeletionLog(realId string) []*coordinatorproto.DeletionLogRecord {
	return []*coordinatorproto.DeletionLogRecord{
		{Id: "1", SpaceId: "space1", Status: coordinatorproto.DeletionLogRecordStatus_Ok},
		{Id: "2", SpaceId: "space2", Status: coordinatorproto.DeletionLogRecordStatus_RemovePrepare},
		{Id: "3", SpaceId: realId, Status: coordinatorproto.DeletionLogRecordStatus_Remove},
	}
}

func mockDeletionLogNotResponsible(realId string) []*coordinatorproto.DeletionLogRecord {
	return []*coordinatorproto.DeletionLogRecord{
		{Id: "1", SpaceId: realId, Status: coordinatorproto.DeletionLogRecordStatus_Ok},
	}
}

func mockDeletionLogNewPush(realId string) []*coordinatorproto.DeletionLogRecord {
	return []*coordinatorproto.DeletionLogRecord{
		{Id: "1", SpaceId: "space1", Status: coordinatorproto.DeletionLogRecordStatus_Ok},
		{Id: "2", SpaceId: "space2", Status: coordinatorproto.DeletionLogRecordStatus_RemovePrepare},
		{Id: "3", SpaceId: realId, Status: coordinatorproto.DeletionLogRecordStatus_Remove},
		{Id: "4", SpaceId: realId, Status: coordinatorproto.DeletionLogRecordStatus_Ok},
	}
}

type spaceDeleterFixture struct {
	coordClient  *mock_coordinatorclient.MockCoordinatorClient
	spaceService *mock_nodespace.MockService
	storage      nodestorage.NodeStorage
	nodesync     *mock_nodesync.MockNodeSync
	nodeConf     *mock_nodeconf.MockService
	deleter      *spaceDeleter
	waiterChan   chan struct{}
	ctrl         *gomock.Controller
	app          *app.App
	// deleteObject answers the deletion of archive objects
	deleteObject func(ctx context.Context) error
}

type storeConfig string

func (sc storeConfig) Name() string          { return "config" }
func (sc storeConfig) Init(_ *app.App) error { return nil }

func (sc storeConfig) GetStorage() nodestorage.Config {
	return nodestorage.Config{Path: string(sc), AnyStorePath: string(sc)}
}

func newSpaceDeleterFixture(t *testing.T) *spaceDeleterFixture {
	dir := t.TempDir()
	a := new(app.App)
	ctrl := gomock.NewController(t)
	waiterChan := make(chan struct{})
	coordClient := mock_coordinatorclient.NewMockCoordinatorClient(ctrl)
	spaceService := mock_nodespace.NewMockService(ctrl)
	nodeSync := mock_nodesync.NewMockNodeSync(ctrl)
	archive := mock_archive.NewMockArchive(ctrl)
	nodeConfMock := mock_nodeconf.NewMockService(ctrl)
	archiveStore := mock_archivestore.NewMockArchiveStore(ctrl)
	nodeHead := mock_nodehead.NewMockNodeHead(ctrl)
	storage := nodestorage.New()
	anymock.ExpectComp(coordClient.EXPECT(), coordinatorclient.CName)
	anymock.ExpectComp(spaceService.EXPECT(), nodespace.CName)
	anymock.ExpectComp(nodeSync.EXPECT(), nodesync.CName)
	anymock.ExpectComp(archive.EXPECT(), "node.archive")
	anymock.ExpectComp(nodeConfMock.EXPECT(), nodeconf.CName)
	anymock.ExpectComp(archiveStore.EXPECT(), archivestore.CName)
	anymock.ExpectComp(nodeHead.EXPECT(), nodehead.CName)
	fx := &spaceDeleterFixture{deleteObject: func(context.Context) error { return archivestore.ErrDisabled }}
	archiveStore.EXPECT().Delete(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(ctx context.Context, _ string) error { return fx.deleteObject(ctx) })
	nodeHead.EXPECT().DeleteHeads(gomock.Any()).AnyTimes().Return(nil)
	nodeSync.EXPECT().WaitSyncOnStart().Return(waiterChan).AnyTimes()
	deleter := New().(*spaceDeleter)
	a.Register(storeConfig(dir)).
		Register(coordClient).
		Register(storage).
		Register(spaceService).
		Register(archive).
		Register(nodeSync).
		Register(nodeConfMock).
		Register(archiveStore).
		Register(nodeHead).
		Register(deleter)
	err := a.Start(context.Background())
	require.NoError(t, err)
	fx.coordClient = coordClient
	fx.spaceService = spaceService
	fx.storage = storage
	fx.nodesync = nodeSync
	fx.nodeConf = nodeConfMock
	fx.deleter = deleter
	fx.waiterChan = waiterChan
	fx.ctrl = ctrl
	fx.app = a
	return fx
}

const testSaveDelay = 500 * time.Millisecond

func (fx *spaceDeleterFixture) stop(t *testing.T) {
	fx.nodesync.EXPECT().Close(gomock.Any()).Return(nil).AnyTimes()
	fx.spaceService.EXPECT().Close(gomock.Any()).Return(nil).AnyTimes()
	err := fx.app.Close(context.Background())
	require.NoError(t, err)
	fx.ctrl.Finish()
}
