package repairer

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/nodeconf/mock_nodeconf"
	"github.com/anyproto/any-sync/testutil/anymock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/anyproto/any-sync-node/nodestorage"
	"github.com/anyproto/any-sync-node/nodestorage/mock_nodestorage"
	"github.com/anyproto/any-sync-node/nodesync/coldsync"
	"github.com/anyproto/any-sync-node/nodesync/coldsync/mock_coldsync"
)

var ctx = context.Background()

const spaceId = "err.space"

func TestRepairer_RepairSpace(t *testing.T) {
	t.Run("transient error repaired in place", func(t *testing.T) {
		fx := newFixture(t)
		fx.indexStorage.EXPECT().SpaceStatusEntry(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusError, NewHash: "someHash"}, nil)
		fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusOk, []nodestorage.SpaceStatus{nodestorage.SpaceStatusError}).Return(true, nil)
		fx.storage.EXPECT().SpaceExists(spaceId).Return(true)
		fx.storage.EXPECT().IndexSpace(gomock.Any(), spaceId, true).Return(nil)

		require.NoError(t, fx.repairSpace(spaceId))
		assert.Equal(t, uint32(1), fx.stat.repairedInPlace.Load())
	})
	t.Run("corrupted db quarantined and pulled from a neighbor", func(t *testing.T) {
		fx := newFixture(t)
		fx.indexStorage.EXPECT().SpaceStatusEntry(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusError, NewHash: "someHash"}, nil)
		fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusOk, []nodestorage.SpaceStatus{nodestorage.SpaceStatusError}).Return(true, nil)
		fx.storage.EXPECT().SpaceExists(spaceId).Return(true)
		// in-place validation fails: db is corrupted
		fx.storage.EXPECT().IndexSpace(gomock.Any(), spaceId, true).Return(errors.New("malformed database"))
		fx.indexStorage.EXPECT().SpaceStatus(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusOk, nil)
		fx.storage.EXPECT().QuarantineSpace(gomock.Any(), spaceId).Return("/quarantine/err.space-1", nil)
		fx.nodeConf.EXPECT().NodeIds(spaceId).Return([]string{"p1", "p2"})
		// first peer fails, second delivers
		fx.coldSync.EXPECT().Sync(gomock.Any(), spaceId, "p1").Return(errors.New("unreachable"))
		fx.coldSync.EXPECT().Sync(gomock.Any(), spaceId, "p2").Return(nil)
		fx.storage.EXPECT().IndexSpace(gomock.Any(), spaceId, true).Return(nil)

		require.NoError(t, fx.repairSpace(spaceId))
		assert.Equal(t, uint32(1), fx.stat.quarantined.Load())
		assert.Equal(t, uint32(1), fx.stat.repaired.Load())
	})
	t.Run("cancelled: the db stays", func(t *testing.T) {
		fx := newFixture(t)
		fx.indexStorage.EXPECT().SpaceStatusEntry(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusError, NewHash: "someHash"}, nil)
		fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusOk, []nodestorage.SpaceStatus{nodestorage.SpaceStatusError}).Return(true, nil)
		fx.storage.EXPECT().SpaceExists(spaceId).Return(true)
		// what sqlite returns for a cancelled ctx
		interrupted := errors.New("sqlite: step: interrupted")
		fx.storage.EXPECT().IndexSpace(gomock.Any(), spaceId, true).DoAndReturn(func(context.Context, string, bool) error {
			fx.runCtxCancel()
			return interrupted
		})
		fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusError, []nodestorage.SpaceStatus{nodestorage.SpaceStatusOk}).DoAndReturn(
			func(ctx context.Context, _ string, _ nodestorage.SpaceStatus, _ ...nodestorage.SpaceStatus) (bool, error) {
				assert.NoError(t, ctx.Err())
				return true, nil
			})

		assert.ErrorIs(t, fx.repairSpace(spaceId), interrupted)
	})
	t.Run("a status that is gone again kept the db closed: the db stays", func(t *testing.T) {
		for _, statusErr := range []error{nodestorage.ErrStatusDeleted, nodestorage.ErrStatusRefused} {
			fx := newFixture(t)
			fx.indexStorage.EXPECT().SpaceStatusEntry(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusError, NewHash: "someHash"}, nil)
			fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusOk, []nodestorage.SpaceStatus{nodestorage.SpaceStatusError}).Return(true, nil)
			fx.storage.EXPECT().SpaceExists(spaceId).Return(true)
			fx.storage.EXPECT().IndexSpace(gomock.Any(), spaceId, true).Return(statusErr)
			fx.indexStorage.EXPECT().SpaceStatus(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusOk, nil).AnyTimes()
			fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusError, []nodestorage.SpaceStatus{nodestorage.SpaceStatusOk}).Return(true, nil)

			assert.ErrorIs(t, fx.repairSpace(spaceId), statusErr)
		}
	})
	t.Run("a node sync looks at the space meanwhile: the db stays", func(t *testing.T) {
		fx := newFixture(t)
		fx.indexStorage.EXPECT().SpaceStatusEntry(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusError, NewHash: "someHash"}, nil)
		fx.storage.EXPECT().SpaceExists(spaceId).Return(true)
		gomock.InOrder(
			fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusOk, []nodestorage.SpaceStatus{nodestorage.SpaceStatusError}).Return(true, nil),
			// the open waits for the one of the node sync and gets its error
			fx.storage.EXPECT().IndexSpace(gomock.Any(), spaceId, true).Return(coldsync.ErrSpaceExistsLocally),
			fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusError, []nodestorage.SpaceStatus{nodestorage.SpaceStatusOk}).Return(true, nil),
		)
		assert.ErrorIs(t, fx.repairSpace(spaceId), coldsync.ErrSpaceExistsLocally)
	})
	t.Run("damaged store quarantined by the open: pulled", func(t *testing.T) {
		fx := newFixture(t)
		fx.indexStorage.EXPECT().SpaceStatusEntry(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusError, NewHash: "someHash"}, nil)
		fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusOk, []nodestorage.SpaceStatus{nodestorage.SpaceStatusError}).Return(true, nil)
		fx.storage.EXPECT().SpaceExists(spaceId).Return(true)
		fx.nodeConf.EXPECT().NodeIds(spaceId).Return([]string{"p1"})
		gomock.InOrder(
			fx.storage.EXPECT().IndexSpace(gomock.Any(), spaceId, true).Return(nodestorage.ErrStoreDamaged),
			fx.indexStorage.EXPECT().SpaceStatus(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusOk, nil),
			fx.coldSync.EXPECT().Sync(gomock.Any(), spaceId, "p1").Return(nil),
			fx.storage.EXPECT().IndexSpace(gomock.Any(), spaceId, true).Return(nil),
		)
		require.NoError(t, fx.repairSpace(spaceId))
		assert.Equal(t, uint32(1), fx.stat.quarantined.Load())
		assert.Equal(t, uint32(1), fx.stat.repaired.Load())
	})
	t.Run("store gone since the status is Ok: no quarantine, no pull, no Error", func(t *testing.T) {
		fx := newFixture(t)
		fx.indexStorage.EXPECT().SpaceStatusEntry(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusError, NewHash: "someHash"}, nil)
		gomock.InOrder(
			fx.storage.EXPECT().SpaceExists(spaceId).Return(true),
			fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusOk, []nodestorage.SpaceStatus{nodestorage.SpaceStatusError}).Return(true, nil),
			fx.storage.EXPECT().IndexSpace(gomock.Any(), spaceId, true).Return(spacestorage.ErrSpaceStorageMissing),
		)
		require.NoError(t, fx.repairSpace(spaceId))
	})
	t.Run("deleted since the cycle started: nothing is touched", func(t *testing.T) {
		fx := newFixture(t)
		fx.indexStorage.EXPECT().SpaceStatusEntry(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusRemovePrepare, NewHash: "someHash"}, nil)
		fx.storage.EXPECT().SpaceExists(spaceId).Return(true)
		fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusOk, []nodestorage.SpaceStatus{nodestorage.SpaceStatusError}).Return(false, nil)

		assert.ErrorIs(t, fx.repairSpace(spaceId), errStatusChanged)
	})
	t.Run("missing data pulled without quarantine", func(t *testing.T) {
		fx := newFixture(t)
		fx.indexStorage.EXPECT().SpaceStatusEntry(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusError, NewHash: "someHash"}, nil)
		fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusOk, []nodestorage.SpaceStatus{nodestorage.SpaceStatusError}).Return(true, nil)
		fx.storage.EXPECT().SpaceExists(spaceId).Return(false)
		fx.nodeConf.EXPECT().NodeIds(spaceId).Return([]string{"p1"})
		fx.coldSync.EXPECT().Sync(gomock.Any(), spaceId, "p1").Return(nil)
		fx.storage.EXPECT().IndexSpace(gomock.Any(), spaceId, true).Return(nil)

		require.NoError(t, fx.repairSpace(spaceId))
		assert.Equal(t, uint32(1), fx.stat.repaired.Load())
	})
	t.Run("no valid copy anywhere: status flips back to Error", func(t *testing.T) {
		fx := newFixture(t)
		fx.indexStorage.EXPECT().SpaceStatusEntry(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusError, NewHash: "someHash"}, nil)
		fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusOk, []nodestorage.SpaceStatus{nodestorage.SpaceStatusError}).Return(true, nil)
		fx.storage.EXPECT().SpaceExists(spaceId).Return(false)
		fx.nodeConf.EXPECT().NodeIds(spaceId).Return([]string{"p1", "p2"})
		fx.coldSync.EXPECT().Sync(gomock.Any(), spaceId, "p1").Return(errors.New("unreachable"))
		fx.coldSync.EXPECT().Sync(gomock.Any(), spaceId, "p2").Return(errors.New("unreachable"))
		fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusError, []nodestorage.SpaceStatus{nodestorage.SpaceStatusOk}).Return(true, nil)

		err := fx.repairSpace(spaceId)
		assert.ErrorIs(t, err, errNoValidCopy)
	})
	t.Run("never existed anywhere: entry garbage-collected", func(t *testing.T) {
		fx := newFixture(t)
		fx.indexStorage.EXPECT().SpaceStatusEntry(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusError}, nil)
		fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusOk, []nodestorage.SpaceStatus{nodestorage.SpaceStatusError}).Return(true, nil)
		fx.storage.EXPECT().SpaceExists(spaceId).Return(false)
		fx.nodeConf.EXPECT().NodeIds(spaceId).Return([]string{"p1", "p2"})
		fx.coldSync.EXPECT().Sync(gomock.Any(), spaceId, "p1").Return(spacesyncproto.ErrSpaceMissing)
		fx.coldSync.EXPECT().Sync(gomock.Any(), spaceId, "p2").Return(spacesyncproto.ErrSpaceMissing)
		fx.indexStorage.EXPECT().DeleteSpaceEntry(gomock.Any(), spaceId).Return(nil)

		require.NoError(t, fx.repairSpace(spaceId))
		assert.Equal(t, uint32(1), fx.stat.droppedEntries.Load())
	})
	t.Run("missing everywhere but heads were recorded: keep Error", func(t *testing.T) {
		fx := newFixture(t)
		fx.indexStorage.EXPECT().SpaceStatusEntry(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusError, NewHash: "realHeads"}, nil)
		fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusOk, []nodestorage.SpaceStatus{nodestorage.SpaceStatusError}).Return(true, nil)
		fx.storage.EXPECT().SpaceExists(spaceId).Return(false)
		fx.nodeConf.EXPECT().NodeIds(spaceId).Return([]string{"p1", "p2"})
		fx.coldSync.EXPECT().Sync(gomock.Any(), spaceId, "p1").Return(spacesyncproto.ErrSpaceMissing)
		fx.coldSync.EXPECT().Sync(gomock.Any(), spaceId, "p2").Return(spacesyncproto.ErrSpaceMissing)
		fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusError, []nodestorage.SpaceStatus{nodestorage.SpaceStatusOk}).Return(true, nil)

		assert.ErrorIs(t, fx.repairSpace(spaceId), errNoValidCopy)
	})
	t.Run("pulled copy fails validation: status flips back to Error", func(t *testing.T) {
		fx := newFixture(t)
		fx.indexStorage.EXPECT().SpaceStatusEntry(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusError, NewHash: "someHash"}, nil)
		fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusOk, []nodestorage.SpaceStatus{nodestorage.SpaceStatusError}).Return(true, nil)
		fx.storage.EXPECT().SpaceExists(spaceId).Return(false)
		fx.nodeConf.EXPECT().NodeIds(spaceId).Return([]string{"p1"})
		fx.coldSync.EXPECT().Sync(gomock.Any(), spaceId, "p1").Return(nil)
		fx.storage.EXPECT().IndexSpace(gomock.Any(), spaceId, true).Return(errors.New("malformed database"))
		fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusError, []nodestorage.SpaceStatus{nodestorage.SpaceStatusOk}).Return(true, nil)

		assert.Error(t, fx.repairSpace(spaceId))
	})
}

func TestRepairer_FailedRepairKeepsError(t *testing.T) {
	index, err := nodestorage.OpenIndexStorage(ctx, t.TempDir())
	require.NoError(t, err)
	defer index.Close()
	require.NoError(t, index.UpdateHash(ctx, nodestorage.SpaceUpdate{SpaceId: spaceId, NewHash: "hash"}))
	require.NoError(t, index.MarkError(ctx, spaceId, "damaged"))

	storage := mock_nodestorage.NewMockNodeStorage(gomock.NewController(t))
	storage.EXPECT().IndexStorage().Return(index).AnyTimes()
	fx := newFixture(t)
	fx.repairer.storage = storage
	storage.EXPECT().SpaceExists(spaceId).Return(true)
	// opening a damaged store quarantines it and removes its status
	storage.EXPECT().IndexSpace(gomock.Any(), spaceId, true).DoAndReturn(func(ctx context.Context, _ string, _ bool) error {
		require.NoError(t, index.Unindex(ctx, spaceId))
		return nodestorage.ErrStoreDamaged
	})
	fx.nodeConf.EXPECT().NodeIds(spaceId).Return([]string{"p1"})
	fx.coldSync.EXPECT().Sync(gomock.Any(), spaceId, "p1").Return(errors.New("unreachable"))

	require.ErrorIs(t, fx.repairSpace(spaceId), errNoValidCopy)
	// the next cycle has to find it
	status, err := index.SpaceStatus(ctx, spaceId)
	require.NoError(t, err)
	assert.Equal(t, nodestorage.SpaceStatusError, status)
}

// Error refuses a client's copy, so a space whose store held no data must not get
// it back, whoever opened the store.
func TestRepairer_StatusAfterFailedOpen(t *testing.T) {
	for name, tt := range map[string]struct {
		openErr error
		cancel  bool
		want    nodestorage.SpaceStatus
	}{
		"empty store, cancelled while another open takes it away": {openErr: context.Canceled, cancel: true, want: nodestorage.SpaceStatusUnindexed},
		"empty store, a node sync takes it away":                  {openErr: coldsync.ErrSpaceExistsLocally, want: nodestorage.SpaceStatusUnindexed},
		"empty store, taken away after a refused open":            {openErr: nodestorage.ErrStatusRefused, want: nodestorage.SpaceStatusUnindexed},
		"empty store that can't be moved":                         {openErr: fmt.Errorf("%w; can't move", nodestorage.ErrStoreEmpty), want: nodestorage.SpaceStatusUnindexed},
		"damaged store, cancelled":                                {openErr: nodestorage.ErrStoreDamaged, cancel: true, want: nodestorage.SpaceStatusError},
	} {
		t.Run(name, func(t *testing.T) {
			index, err := nodestorage.OpenIndexStorage(ctx, t.TempDir())
			require.NoError(t, err)
			defer index.Close()
			require.NoError(t, index.UpdateHash(ctx, nodestorage.SpaceUpdate{SpaceId: spaceId, NewHash: "hash"}))
			require.NoError(t, index.MarkError(ctx, spaceId, "failed archive upload"))

			storage := mock_nodestorage.NewMockNodeStorage(gomock.NewController(t))
			storage.EXPECT().IndexStorage().Return(index).AnyTimes()
			fx := newFixture(t)
			fx.repairer.storage = storage
			storage.EXPECT().SpaceExists(spaceId).Return(true)
			storage.EXPECT().IndexSpace(gomock.Any(), spaceId, true).DoAndReturn(func(context.Context, string, bool) error {
				require.NoError(t, index.Unindex(ctx, spaceId))
				if tt.cancel {
					fx.runCtxCancel()
				}
				return tt.openErr
			})
			require.ErrorIs(t, fx.repairSpace(spaceId), tt.openErr)
			entry, err := index.SpaceStatusEntry(ctx, spaceId)
			require.NoError(t, err)
			require.Equal(t, tt.want == nodestorage.SpaceStatusUnindexed, entry.Unindexed)
			if !entry.Unindexed {
				assert.Equal(t, tt.want, entry.Status)
			}
		})
	}
}

func TestRepairer_RepairCycle(t *testing.T) {
	fx := newFixture(t)
	// two errored spaces: one responsible (repairable), one not (operator territory)
	fx.indexStorage.EXPECT().ReadSpacesByStatus(gomock.Any(), nodestorage.SpaceStatusError, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ nodestorage.SpaceStatus, iter func(string) (bool, error)) error {
			_, _ = iter(spaceId)
			_, _ = iter("foreign.space")
			return nil
		})
	fx.nodeConf.EXPECT().IsResponsible(spaceId).Return(true)
	fx.nodeConf.EXPECT().IsResponsible("foreign.space").Return(false)
	// repairSpace path for the responsible one
	fx.indexStorage.EXPECT().SpaceStatusEntry(gomock.Any(), spaceId).Return(nodestorage.SpaceStatusEntry{Status: nodestorage.SpaceStatusError, NewHash: "someHash"}, nil)
	fx.indexStorage.EXPECT().ReplaceStatus(gomock.Any(), spaceId, nodestorage.SpaceStatusOk, []nodestorage.SpaceStatus{nodestorage.SpaceStatusError}).Return(true, nil)
	fx.storage.EXPECT().SpaceExists(spaceId).Return(true)
	fx.storage.EXPECT().IndexSpace(gomock.Any(), spaceId, true).Return(nil)

	fx.repairCycle()
	assert.Equal(t, uint32(0), fx.stat.errored.Load())
	assert.Equal(t, uint32(1), fx.stat.repairedInPlace.Load())
}

type fixture struct {
	*repairer
	a            *app.App
	storage      *mock_nodestorage.MockNodeStorage
	indexStorage *mock_nodestorage.MockIndexStorage
	nodeConf     *mock_nodeconf.MockService
	coldSync     *mock_coldsync.MockColdSync
}

func newFixture(t *testing.T) *fixture {
	ctrl := gomock.NewController(t)
	fx := &fixture{
		repairer:     &repairer{disableLoop: true},
		a:            new(app.App),
		storage:      mock_nodestorage.NewMockNodeStorage(ctrl),
		indexStorage: mock_nodestorage.NewMockIndexStorage(ctrl),
		nodeConf:     mock_nodeconf.NewMockService(ctrl),
		coldSync:     mock_coldsync.NewMockColdSync(ctrl),
	}
	anymock.ExpectComp(fx.storage.EXPECT(), nodestorage.CName)
	anymock.ExpectComp(fx.nodeConf.EXPECT(), nodeconf.CName)
	anymock.ExpectComp(fx.coldSync.EXPECT(), coldsync.CName)
	fx.storage.EXPECT().IndexStorage().AnyTimes().Return(fx.indexStorage)

	fx.a.Register(fx.storage).
		Register(fx.nodeConf).
		Register(fx.coldSync).
		Register(fx.repairer)

	require.NoError(t, fx.a.Start(ctx))
	t.Cleanup(func() {
		require.NoError(t, fx.a.Close(ctx))
		ctrl.Finish()
	})
	return fx
}
