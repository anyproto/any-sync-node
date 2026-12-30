package nodehead

import (
	"context"
	"encoding/hex"
	"math"
	"os"
	"testing"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/ldiff"
	"github.com/anyproto/any-sync/nodeconf"
	"github.com/anyproto/any-sync/nodeconf/mock_nodeconf"
	"github.com/anyproto/any-sync/testutil/anymock"
	"github.com/anyproto/any-sync/testutil/testnodeconf"
	"github.com/anyproto/go-chash"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/anyproto/any-sync-node/archive/mock_archive"
	"github.com/anyproto/any-sync-node/nodestorage"
)

var ctx = context.Background()

func TestNodeHead_Run(t *testing.T) {
	t.Run("simple", func(t *testing.T) {
		tmpDir, err := os.MkdirTemp("", "")
		require.NoError(t, err)
		defer os.RemoveAll(tmpDir)

		fx := newFixture(t, tmpDir)
		store := fx.a.MustComponent(nodestorage.CName).(nodestorage.NodeStorage)
		ss, err := store.CreateSpaceStorage(ctx, nodestorage.NewStorageCreatePayload(t))
		require.NoError(t, err)
		require.NoError(t, ss.StateStorage().SetHash(ctx, "456"))
		require.NoError(t, ss.Close(ctx))
		fx.Finish(t)

		fx = newFixture(t, tmpDir)
		defer fx.Finish(t)
		assert.Len(t, fx.NodeHead.(*nodeHead).partitions, 1)
	})
	t.Run("a store lost its last changes in a power loss", func(t *testing.T) {
		dir := t.TempDir()
		fx := newFixture(t, dir)
		store := fx.a.MustComponent(nodestorage.CName).(nodestorage.NodeStorage)
		spaceId := nodestorage.CreateIndexedStorage(t, store, nodestorage.NewStorageCreatePayload(t), "aa")
		require.NoError(t, store.ForceRemove(spaceId))
		// the index still has the hash of a change that the store has lost
		require.NoError(t, store.IndexStorage().UpdateHash(ctx, nodestorage.SpaceUpdate{SpaceId: spaceId, NewHash: "bb"}))
		fx.Finish(t)

		fx = newFixture(t, dir)
		defer fx.Finish(t)
		head, err := fx.GetHead(spaceId)
		require.NoError(t, err)
		assert.Equal(t, "aa", head, "the node vouches for the lost change")
	})
	t.Run("many spaces", func(t *testing.T) {
		tmpDir, err := os.MkdirTemp("", "")
		require.NoError(t, err)
		defer os.RemoveAll(tmpDir)

		fx := newFixture(t, tmpDir)
		store := fx.a.MustComponent(nodestorage.CName).(nodestorage.NodeStorage)
		for i := 0; i < 10; i++ {
			ss, err := store.CreateSpaceStorage(ctx, nodestorage.NewStorageCreatePayload(t))
			require.NoError(t, err)
			require.NoError(t, ss.StateStorage().SetHash(ctx, "456"))
			require.NoError(t, ss.Close(ctx))
		}
		fx.Finish(t)

		fx = newFixture(t, tmpDir)
		defer fx.Finish(t)
		assert.Len(t, fx.NodeHead.(*nodeHead).partitions, 1)
	})
}

func TestNodeHead_SetHead(t *testing.T) {
	fx := newFixture(t, "")
	defer fx.Finish(t)

	getHash := func(part int) string {
		res, err := fx.Ranges(ctx, part, []ldiff.Range{{
			From:  0,
			To:    math.MaxUint64,
			Limit: 1,
		}}, nil)
		require.NoError(t, err)
		require.Len(t, res, 1)
		return hex.EncodeToString(res[0].Hash)
	}

	t.Run("set head", func(t *testing.T) {
		part, err := fx.SetHead("2.2", "newhead")
		require.NoError(t, err)
		h1 := getHash(part)
		part2, err := fx.SetHead("3.2", "newhead")
		assert.Equal(t, part, part2)
		h2 := getHash(part)
		assert.NotEqual(t, h1, h2)
	})
}

func TestNodeHead_Ranges(t *testing.T) {
	fx := newFixture(t, "")
	defer fx.Finish(t)

	t.Run("partition not exists", func(t *testing.T) {
		res, err := fx.Ranges(ctx, 1, []ldiff.Range{{
			From:  0,
			To:    math.MaxUint64,
			Limit: 1,
		}}, nil)
		require.NoError(t, err)
		require.Len(t, res, 1)
		assert.Equal(t, 0, res[0].Count)
	})
}

func TestNodeHead_GetSpaceHash(t *testing.T) {
	fx := newFixture(t, "")
	defer fx.Finish(t)
	newHash := "bf1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
	_, err := fx.SetHead("space1", newHash)
	require.NoError(t, err)

	head, err := fx.GetHead("space1")
	require.NoError(t, err)
	assert.Equal(t, newHash, head)

	_, err = fx.GetHead("not found")
	assert.Equal(t, ErrSpaceNotFound, err)
}

func TestNodeHead_DeleteHeads(t *testing.T) {
	fx := newFixture(t, "")
	defer fx.Finish(t)
	hash := "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
	_, err := fx.SetHead("space1", hash)
	require.NoError(t, err)

	err = fx.NodeHead.(*nodeHead).DeleteHeads("space1")
	require.NoError(t, err)

	_, err = fx.GetHead("space1")
	assert.Equal(t, ErrSpaceNotFound, err)
}

func newFixture(t *testing.T, dataPath string) *fixture {
	var tmpDir string
	if dataPath != "" {
		tmpDir = dataPath
	} else {
		var err error
		tmpDir, err = os.MkdirTemp("", "")
		require.NoError(t, err)
	}
	ctrl := gomock.NewController(t)
	fx := &fixture{
		NodeHead:      New(),
		a:             new(app.App),
		dataPath:      tmpDir,
		forceDataPath: dataPath != "",
		nodeConf:      mock_nodeconf.NewMockService(ctrl),
		archive:       mock_archive.NewMockArchive(ctrl),
		ctrl:          ctrl,
	}
	confServ := testnodeconf.GenNodeConfig(3)
	anymock.ExpectComp(fx.nodeConf.EXPECT(), nodeconf.CName)
	anymock.ExpectComp(fx.archive.EXPECT(), "node.archive")
	ch, _ := chash.New(chash.Config{
		PartitionCount:    3000,
		ReplicationFactor: 3,
	})
	for _, n := range confServ.GetNodeConf().Nodes {
		require.NoError(t, ch.AddMembers(member{n.PeerId}))
	}
	fx.nodeConf.EXPECT().Partition(gomock.Any()).DoAndReturn(func(spaceId string) int {
		return ch.GetPartition(nodeconf.ReplKey(spaceId))
	}).AnyTimes()

	fx.a.Register(&config{Config: confServ, dataPath: tmpDir}).
		Register(fx.nodeConf).
		Register(confServ.GetAccountService(0)).
		Register(fx.archive).
		Register(nodestorage.New()).
		Register(fx.NodeHead)

	require.NoError(t, fx.a.Start(ctx))
	return fx
}

type fixture struct {
	NodeHead
	a             *app.App
	dataPath      string
	forceDataPath bool
	ctrl          *gomock.Controller
	nodeConf      *mock_nodeconf.MockService
	archive       *mock_archive.MockArchive
}

func (fx *fixture) Finish(t *testing.T) {
	require.NoError(t, fx.a.Close(ctx))
	if !fx.forceDataPath && fx.dataPath != "" {
		_ = os.RemoveAll(fx.dataPath)
	}
}

type config struct {
	*testnodeconf.Config
	dataPath string
}

func (c *config) GetStorage() nodestorage.Config {
	return nodestorage.Config{
		Path:         c.dataPath,
		AnyStorePath: c.dataPath,
	}
}

type member struct {
	id string
}

func (m member) Id() string {
	return m.id
}

func (m member) Capacity() float64 {
	return 1
}
