package nodespace

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// testStorage is the storage of a space whose db is open or closed.
type testStorage struct {
	spacestorage.SpaceStorage
	closed bool
}

func (s testStorage) IsClosed() bool { return s.closed }

func TestService_EvictSpace(t *testing.T) {
	newService := func(load ocache.LoadFunc) *service {
		return &service{spaceCache: ocache.New(load, ocache.WithGCPeriod(0))}
	}
	t.Run("loaded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sp, commonSpace, cons := newTestSpace(t)
			commonSpace.EXPECT().Storage().Return(testStorage{closed: true})
			s := newService(func(context.Context, string) (ocache.Object, error) { return sp, nil })
			_, err := s.spaceCache.Get(t.Context(), testSpaceId)
			require.NoError(t, err)
			assert.False(t, IsClosed(sp))

			// the sync ends first: UnWatch may wait for the consensus stream
			gomock.InOrder(
				commonSpace.EXPECT().Close().Return(nil),
				cons.EXPECT().UnWatch(testSpaceId).Return(nil),
			)
			s.EvictSpace(testSpaceId)
			synctest.Wait()
			assert.True(t, IsClosed(sp))
			assert.Zero(t, s.spaceCache.Len())
		})
	})
	t.Run("loading", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sp, commonSpace, cons := newTestSpace(t)
			release := make(chan struct{})
			s := newService(func(context.Context, string) (ocache.Object, error) {
				<-release
				return sp, nil
			})
			go func() { _, _ = s.spaceCache.Get(t.Context(), testSpaceId) }()
			synctest.Wait()
			s.EvictSpace(testSpaceId)
			synctest.Wait()

			commonSpace.EXPECT().Storage().Return(testStorage{closed: true})
			commonSpace.EXPECT().Close().Return(nil)
			cons.EXPECT().UnWatch(testSpaceId).Return(nil)
			close(release)
			synctest.Wait()
			assert.True(t, IsClosed(sp))
			assert.Zero(t, s.spaceCache.Len())
		})
	})
	t.Run("loaded again on an open db", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sp, commonSpace, _ := newTestSpace(t)
			commonSpace.EXPECT().Storage().Return(testStorage{})
			s := newService(func(context.Context, string) (ocache.Object, error) { return sp, nil })
			_, err := s.spaceCache.Get(t.Context(), testSpaceId)
			require.NoError(t, err)

			// a write in progress would be missing from the hash of the next instance
			s.EvictSpace(testSpaceId)
			synctest.Wait()
			assert.False(t, IsClosed(sp))
			assert.Equal(t, 1, s.spaceCache.Len())
		})
	})
	t.Run("the cache tries to close it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sp, commonSpace, cons := newTestSpace(t)
			commonSpace.EXPECT().Storage().Return(testStorage{closed: true})
			s := newService(func(context.Context, string) (ocache.Object, error) { return sp, nil })
			_, err := s.spaceCache.Get(t.Context(), testSpaceId)
			require.NoError(t, err)

			release := make(chan struct{})
			commonSpace.EXPECT().TryClose(gomock.Any()).DoAndReturn(func(time.Duration) (bool, error) {
				<-release
				return false, nil // its trees are in use
			})
			go func() { _, _ = s.spaceCache.TryRemove(testSpaceId) }()
			synctest.Wait()
			s.EvictSpace(testSpaceId)
			synctest.Wait()

			commonSpace.EXPECT().Close().Return(nil)
			cons.EXPECT().UnWatch(testSpaceId).Return(nil)
			close(release)
			synctest.Wait()
			assert.True(t, IsClosed(sp))
			assert.Zero(t, s.spaceCache.Len())
		})
	})
	t.Run("not loaded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := newService(func(context.Context, string) (ocache.Object, error) { return nil, errors.New("no space") })
			s.EvictSpace(testSpaceId)
			synctest.Wait()
			assert.Zero(t, s.spaceCache.Len())
		})
	})
}
