//go:generate mockgen -destination mock_nodespace/mock_nodespace.go github.com/anyproto/any-sync-node/nodespace Service,NodeSpace
package nodespace

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/auth"
	"github.com/anyproto/any-sync/commonspace"
	"github.com/anyproto/any-sync/commonspace/config"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/commonspace/syncstatus"
	"github.com/anyproto/any-sync/consensus/consensusclient"
	"github.com/anyproto/any-sync/coordinator/coordinatorclient"
	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/net/rpc/server"
	"github.com/anyproto/any-sync/net/streampool"
	"github.com/anyproto/any-sync/nodeconf"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-node/nodehead"
	"github.com/anyproto/any-sync-node/nodespace/treesyncer"
	"github.com/anyproto/any-sync-node/nodestorage"
)

const CName = "node.nodespace"

const nodeArchiveCName = "node.archive"

var log = logger.NewNamed(CName)

// errDeletedSpace keeps the code of ErrSpaceMissing for the remote peers
var errDeletedSpace = fmt.Errorf("space is deleted or will be: %w", spacesyncproto.ErrSpaceMissing)

func New() Service {
	return &service{}
}

type Service interface {
	GetSpace(ctx context.Context, id string) (NodeSpace, error)
	PickSpace(ctx context.Context, id string) (NodeSpace, error)
	// EvictSpace closes a space whose db is closed and removes it from the cache.
	// A space that was loaded again on an open db stays. It doesn't wait: a load in
	// flight has to end first.
	EvictSpace(id string)
	Cache() ocache.OCache
	GetStats(ctx context.Context, id string, treeTop int) (nodestorage.SpaceStats, error)
	// SetAclObserver registers a callback invoked with a spaceId whenever that
	// space's ACL changes (new consensus records applied). Used by the pubsub
	// relay to re-check subscriber membership. Only one observer is supported.
	SetAclObserver(observer func(spaceId string))
	app.ComponentRunnable
}

type service struct {
	conf                 config.Config
	spaceCache           ocache.OCache
	commonSpace          commonspace.SpaceService
	confService          nodeconf.Service
	consClient           consensusclient.Service
	spaceStorageProvider nodestorage.NodeStorage
	streamPool           streampool.StreamPool
	nodeHead             nodehead.NodeHead
	metric               metric.Metric
	coordClient          coordinatorclient.CoordinatorClient
	auth                 auth.AuthService
	aclObserver          atomic.Pointer[func(spaceId string)]
}

func (s *service) Init(a *app.App) (err error) {
	s.conf = a.MustComponent("config").(config.ConfigGetter).GetSpace()
	s.commonSpace = a.MustComponent(commonspace.CName).(commonspace.SpaceService)
	s.confService = a.MustComponent(nodeconf.CName).(nodeconf.Service)
	s.spaceStorageProvider = a.MustComponent(spacestorage.CName).(nodestorage.NodeStorage)
	s.nodeHead = a.MustComponent(nodehead.CName).(nodehead.NodeHead)
	s.consClient = a.MustComponent(consensusclient.CName).(consensusclient.Service)
	s.streamPool = a.MustComponent(streampool.CName).(streampool.StreamPool)
	s.spaceCache = ocache.New(
		s.loadSpace,
		ocache.WithLogger(log.Sugar()),
		ocache.WithGCPeriod(time.Minute),
		ocache.WithTTL(time.Duration(s.conf.GCTTL)*time.Second),
		ocache.WithPrometheus(a.MustComponent(metric.CName).(metric.Metric).Registry(), "space", "cache"),
	)
	s.metric = a.MustComponent(metric.CName).(metric.Metric)
	s.coordClient = app.MustComponent[coordinatorclient.CoordinatorClient](a)
	s.auth = a.MustComponent(auth.CName).(auth.AuthService)
	return spacesyncproto.DRPCRegisterSpaceSync(a.MustComponent(server.CName).(server.DRPCServer), &rpcHandler{s})
}

func (s *service) Name() (name string) {
	return CName
}

func (s *service) Run(ctx context.Context) (err error) {
	return
}

func (s *service) EvictSpace(id string) {
	go func() {
		ctx := context.Background()
		sp, err := s.pickSettled(ctx, id)
		if err != nil || !nodestorage.IsClosed(sp.Storage()) {
			return
		}
		ok, err := s.spaceCache.RemoveSame(ctx, id, sp)
		if !ok {
			return
		}
		log.Info("space evicted", zap.String("spaceId", id), zap.Error(err))
	}()
}

// pickSettled returns the cached space. Pick alone misses a space that the cache
// tries to close, and the space stays when it declines.
func (s *service) pickSettled(ctx context.Context, id string) (NodeSpace, error) {
	peeker := s.spaceCache.(ocache.Peeker)
	for {
		if err := peeker.WaitClosing(ctx, id); err != nil {
			return nil, err
		}
		v, err := s.spaceCache.Pick(ctx, id)
		if err == nil {
			return v.(NodeSpace), nil
		}
		if _, state := peeker.Peek(id, false); state == ocache.PeekMiss {
			return nil, err
		}
	}
}

func (s *service) PickSpace(ctx context.Context, id string) (NodeSpace, error) {
	v, err := s.spaceCache.Pick(ctx, id)
	if err != nil {
		return nil, err
	}
	return v.(NodeSpace), nil
}

var ErrSpaceStatus = errors.New("space status error")

func (s *service) GetStats(ctx context.Context, id string, treeTop int) (spaceStats nodestorage.SpaceStats, err error) {
	status, err := s.spaceStorageProvider.IndexStorage().SpaceStatus(ctx, id)
	if err != nil {
		return
	}
	switch status {
	case nodestorage.SpaceStatusError:
		err = fmt.Errorf("%w: error state", ErrSpaceStatus)
	case nodestorage.SpaceStatusRemove:
		err = fmt.Errorf("%w: remove state", ErrSpaceStatus)
	case nodestorage.SpaceStatusRemovePrepare:
		err = fmt.Errorf("%w: remove prepare state", ErrSpaceStatus)
	case nodestorage.SpaceStatusArchived:
		err = fmt.Errorf("%w: archived state", ErrSpaceStatus)
	case nodestorage.SpaceStatusOk:
	}
	if err != nil {
		return
	}
	return s.spaceStorageProvider.GetStats(ctx, id, treeTop)
}

func (s *service) GetSpace(ctx context.Context, id string) (NodeSpace, error) {
	v, err := s.spaceCache.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	space := v.(NodeSpace)
	if e := s.spaceStorageProvider.IndexStorage().UpdateLastAccess(ctx, id); e != nil {
		log.Error("failed to update last access", zap.String("spaceId", id), zap.Error(e))
	}
	return space, nil
}

func (s *service) loadSpace(ctx context.Context, id string) (value ocache.Object, err error) {
	defer func() {
		log.InfoCtx(ctx, "space loaded", zap.String("id", id), zap.Error(err))
	}()
	cc, err := s.commonSpace.NewSpace(ctx, id, commonspace.Deps{
		TreeSyncer: treesyncer.New(id),
		SyncStatus: syncstatus.NewNoOpSyncStatus(),
	})
	if err != nil {
		if errors.Is(err, nodestorage.ErrStatusDeleted) {
			return nil, errDeletedSpace
		}
		if errors.Is(err, spacestorage.ErrSpaceStorageMissing) {
			return nil, spacesyncproto.ErrSpaceIsDeleted
		}
		return
	}
	ns, err := newNodeSpace(cc, s.consClient, s.spaceStorageProvider, s.onAclUpdate)
	if err != nil {
		return
	}
	if err = ns.Init(ctx); err != nil {
		return
	}
	return ns, nil
}

func (s *service) SetAclObserver(observer func(spaceId string)) {
	if observer == nil {
		s.aclObserver.Store(nil)
		return
	}
	s.aclObserver.Store(&observer)
}

// onAclUpdate is passed to each loaded space and invoked when its ACL changes,
// forwarding to the registered observer if any.
func (s *service) onAclUpdate(spaceId string) {
	if observer := s.aclObserver.Load(); observer != nil {
		(*observer)(spaceId)
	}
}

func (s *service) Close(ctx context.Context) (err error) {
	return s.spaceCache.Close()
}

func (s *service) Cache() ocache.OCache {
	return s.spaceCache
}
