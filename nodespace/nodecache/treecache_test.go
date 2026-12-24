package nodecache

import (
	"context"
	"testing"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree/mock_objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/objecttreebuilder"
	"github.com/anyproto/any-sync/commonspace/objecttreebuilder/mock_objecttreebuilder"
	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/testutil/anymock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/anyproto/any-sync-node/nodespace"
	"github.com/anyproto/any-sync-node/nodespace/mock_nodespace"
)

const (
	testSpaceId = "space.1"
	testTreeId  = "tree"
)

var ctx = context.Background()

// testSpace builds trees that are told apart by identity.
type testSpace struct {
	nodespace.NodeSpace
	builder *mock_objecttreebuilder.MockTreeBuilder
	closed  bool
}

func (s *testSpace) TreeBuilder() objecttreebuilder.TreeBuilder { return s.builder }
func (s *testSpace) IsClosed() bool                             { return s.closed }

type fixture struct {
	*treeCache
	ctrl *gomock.Controller
	// space is what the space service returns
	space *testSpace
}

func newFixture(t *testing.T) *fixture {
	ctrl := gomock.NewController(t)
	fx := &fixture{treeCache: New(60).(*treeCache), ctrl: ctrl}
	spaces := mock_nodespace.NewMockService(ctrl)
	anymock.ExpectComp(spaces.EXPECT(), nodespace.CName)
	spaces.EXPECT().GetSpace(gomock.Any(), testSpaceId).DoAndReturn(
		func(context.Context, string) (nodespace.NodeSpace, error) { return fx.space, nil }).AnyTimes()
	a := new(app.App)
	a.Register(metric.New()).Register(testConfig{}).Register(spaces).Register(fx.treeCache)
	require.NoError(t, a.Start(ctx))
	t.Cleanup(func() { require.NoError(t, a.Close(ctx)) })
	return fx
}

// openSpace replaces the space and returns the tree that it builds, once.
func (fx *fixture) openSpace() *mock_objecttree.MockObjectTree {
	tree := mock_objecttree.NewMockObjectTree(fx.ctrl)
	tree.EXPECT().Close().Return(nil).MaxTimes(1)
	fx.space = &testSpace{builder: mock_objecttreebuilder.NewMockTreeBuilder(fx.ctrl)}
	return tree
}

func TestTreeCache_ClosedSpace(t *testing.T) {
	t.Run("get", func(t *testing.T) {
		fx := newFixture(t)
		first := fx.openSpace()
		fx.space.builder.EXPECT().BuildTree(gomock.Any(), testTreeId, gomock.Any()).Return(first, nil)
		requireTree := func(want objecttree.ObjectTree) {
			for range 2 {
				got, err := fx.GetTree(ctx, testSpaceId, testTreeId)
				require.NoError(t, err)
				require.Same(t, want, got)
			}
		}
		requireTree(first)

		fx.space.closed = true
		second := fx.openSpace()
		fx.space.builder.EXPECT().BuildTree(gomock.Any(), testTreeId, gomock.Any()).Return(second, nil)
		requireTree(second)
	})
	t.Run("put", func(t *testing.T) {
		fx := newFixture(t)
		payload := treestorage.TreeStorageCreatePayload{
			RootRawChange: &treechangeproto.RawTreeChangeWithId{Id: testTreeId},
		}
		first := fx.openSpace()
		fx.space.builder.EXPECT().PutTree(gomock.Any(), payload, nil).Return(first, nil)
		require.NoError(t, fx.ValidateAndPutTree(ctx, testSpaceId, payload))

		// the new space has no such tree yet
		fx.space.closed = true
		second := fx.openSpace()
		fx.space.builder.EXPECT().PutTree(gomock.Any(), payload, nil).Return(second, nil)
		require.NoError(t, fx.ValidateAndPutTree(ctx, testSpaceId, payload))
		got, err := fx.GetTree(ctx, testSpaceId, testTreeId)
		require.NoError(t, err)
		assert.Same(t, second, got)
	})
}

type testConfig struct{}

func (testConfig) Init(*app.App) error      { return nil }
func (testConfig) Name() string             { return "config" }
func (testConfig) GetMetric() metric.Config { return metric.Config{} }
