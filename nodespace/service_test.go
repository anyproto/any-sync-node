package nodespace

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/anyproto/any-sync/app/ocache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestService_EvictSpace(t *testing.T) {
	newService := func(load ocache.LoadFunc) *service {
		return &service{spaceCache: ocache.New(load, ocache.WithGCPeriod(0))}
	}
	t.Run("loaded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sp, commonSpace, cons := newTestSpace(t)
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
