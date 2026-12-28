package spacechecker

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/anyproto/any-sync/coordinator/coordinatorclient/mock_coordinatorclient"
	"github.com/anyproto/any-sync/coordinator/coordinatorproto"
	"github.com/anyproto/any-sync/nodeconf/mock_nodeconf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/anyproto/any-sync-node/nodestorage"
	"github.com/anyproto/any-sync-node/nodestorage/mock_nodestorage"
)

func TestFix_Removed(t *testing.T) {
	const spaceId = "space.id"
	ctx := context.Background()
	for name, storageExists := range map[string]bool{"with a store": true, "only quarantined": false} {
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			storage := mock_nodestorage.NewMockNodeStorage(ctrl)
			index := mock_nodestorage.NewMockIndexStorage(ctrl)
			coordClient := mock_coordinatorclient.NewMockCoordinatorClient(ctrl)
			nodeConf := mock_nodeconf.NewMockService(ctrl)
			s := &spaceChecker{storageService: storage, coordClient: coordClient, nodeConf: nodeConf}
			storeDir := filepath.Join(t.TempDir(), spaceId)
			storage.EXPECT().IndexStorage().Return(index).AnyTimes()
			storage.EXPECT().StoreDir(spaceId).Return(storeDir)
			index.EXPECT().SpaceStatusEntry(ctx, spaceId).Return(nodestorage.SpaceStatusEntry{}, nil)
			coordClient.EXPECT().StatusCheck(ctx, spaceId).Return(&coordinatorproto.SpaceStatusPayload{
				Status: coordinatorproto.SpaceStatus_SpaceStatusDeleted,
			}, nil)
			nodeConf.EXPECT().IsResponsible(spaceId).Return(true)

			if storageExists {
				require.NoError(t, os.Mkdir(storeDir, 0o755))
				storage.EXPECT().DeleteSpaceStorage(ctx, spaceId).Return(nil)
			}
			storage.EXPECT().DeleteQuarantined(spaceId).Return(nil)
			index.EXPECT().SetSpaceStatus(ctx, spaceId, nodestorage.SpaceStatusRemove, "").Return(nil)

			res, err := s.Fix(ctx, spaceId)
			require.NoError(t, err)
			assert.True(t, res.IsFixed)
		})
	}
}

func TestLocalStatusString(t *testing.T) {
	assert.Equal(t, "ok", localStatusString(nodestorage.SpaceStatusOk))
	assert.Equal(t, "removed", localStatusString(nodestorage.SpaceStatusRemove))
	assert.Equal(t, "remPrepare", localStatusString(nodestorage.SpaceStatusRemovePrepare))
	assert.Equal(t, "archived", localStatusString(nodestorage.SpaceStatusArchived))
	assert.Equal(t, "error", localStatusString(nodestorage.SpaceStatusError))
	assert.Equal(t, "notResponsible", localStatusString(nodestorage.SpaceStatusNotResponsible))
}

func TestCoordStatusString(t *testing.T) {
	assert.Equal(t, "ok", coordStatusString(coordinatorproto.SpaceStatus_SpaceStatusCreated))
	assert.Equal(t, "remPrepare", coordStatusString(coordinatorproto.SpaceStatus_SpaceStatusPendingDeletion))
	assert.Equal(t, "remPrepare", coordStatusString(coordinatorproto.SpaceStatus_SpaceStatusDeletionStarted))
	assert.Equal(t, "removed", coordStatusString(coordinatorproto.SpaceStatus_SpaceStatusDeleted))
	assert.Equal(t, "notExists", coordStatusString(coordinatorproto.SpaceStatus_SpaceStatusNotExists))
}

func TestValidate(t *testing.T) {
	s := &spaceChecker{}

	tests := []struct {
		name        string
		local       string
		coord       string
		responsible bool
		exists      bool
		hasProblems bool
	}{
		{"ok-ok-true-true", "ok", "ok", true, true, false},
		{"ok-archived-true-false", "archived", "ok", true, false, false},
		{"remPrepare-remPrepare-true-true", "remPrepare", "remPrepare", true, true, false},
		{"remPrepare-remPrepare-false-false", "remPrepare", "remPrepare", false, false, false},
		{"removed-removed-false", "removed", "removed", false, false, false},
		{"removed-removed-true-false", "removed", "removed", true, false, false},
		// invalid states
		{"ok-ok-true-false", "ok", "ok", true, false, true},
		{"ok-ok-false-true", "ok", "ok", false, true, true},
		{"removed-ok-true-true", "ok", "removed", true, true, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := Result{
				IsResponsible:      tt.responsible,
				SpaceStorageExists: tt.exists,
			}
			s.validate(&res, tt.local, tt.coord)
			if tt.hasProblems {
				assert.NotEmpty(t, res.Problems)
			} else {
				assert.Empty(t, res.Problems)
			}
		})
	}
}
