package resharder

import (
	"context"
	"errors"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/net/pool"
	"github.com/anyproto/any-sync/net/rpc/rpcerr"
	"github.com/anyproto/any-sync/nodeconf"
	"go.uber.org/zap"
	"storj.io/drpc"

	"github.com/anyproto/any-sync-node/archive"
	"github.com/anyproto/any-sync-node/archive/archivestore"
	"github.com/anyproto/any-sync-node/nodespace"
	"github.com/anyproto/any-sync-node/nodestorage"
	"github.com/anyproto/any-sync-node/nodesync/hotsync"
	"github.com/anyproto/any-sync-node/nodesync/nodesyncproto"
)

const CName = "node.resharder"

var log = logger.NewNamed(CName)

const (
	defaultDrainIntervalMinutes = 60
	// spaceOpTimeout bounds a single space handoff (snapshot + up to RF adopt RPCs)
	spaceOpTimeout = time.Minute * 10
)

func New() Resharder {
	return new(resharder)
}

// Resharder implements the draining side of resharding: when the network
// configuration changes and this node is no longer responsible for a space,
// the resharder hands the space off to the current owners through the shared
// archive store (AdoptArchive) and deletes the local copy only after at least
// two current owners durably hold the same heads.
//
// The machinery is gated on the archive store being shared (s3Store.shared);
// networks without a shared bucket keep today's behavior.
type Resharder interface {
	app.ComponentRunnable
}

type configGetter interface {
	GetResharder() Config
}

type Config struct {
	// DrainIntervalMinutes is the period of the background drain cycle
	// (it also runs immediately on a network configuration change).
	DrainIntervalMinutes int `yaml:"drainIntervalMinutes"`
}

type resharder struct {
	nodeConf     nodeconf.Service
	storage      nodestorage.NodeStorage
	archive      archive.Archive
	archiveStore archivestore.ArchiveStore
	pool         pool.Pool
	hotSync      hotsync.HotSync
	spaceService nodespace.Service
	conf         Config

	trigger      chan struct{}
	runCtx       context.Context
	runCtxCancel context.CancelFunc
	done         chan struct{}
	stat         *resharderStat

	// adoptFn is the AdoptArchive call to a peer; replaceable in tests
	adoptFn func(ctx context.Context, peerId string, req *nodesyncproto.AdoptArchiveRequest) (*nodesyncproto.AdoptArchiveResponse, error)
}

func (r *resharder) Init(a *app.App) (err error) {
	r.nodeConf = a.MustComponent(nodeconf.CName).(nodeconf.Service)
	r.storage = a.MustComponent(nodestorage.CName).(nodestorage.NodeStorage)
	r.archive = a.MustComponent(archive.CName).(archive.Archive)
	r.archiveStore = a.MustComponent(archivestore.CName).(archivestore.ArchiveStore)
	r.pool = a.MustComponent(pool.CName).(pool.Pool)
	r.hotSync = a.MustComponent(hotsync.CName).(hotsync.HotSync)
	r.spaceService = a.MustComponent(nodespace.CName).(nodespace.Service)
	if g, ok := a.Component("config").(configGetter); ok {
		r.conf = g.GetResharder()
	}
	if r.conf.DrainIntervalMinutes <= 0 {
		r.conf.DrainIntervalMinutes = defaultDrainIntervalMinutes
	}
	r.trigger = make(chan struct{}, 1)
	r.done = make(chan struct{})
	r.runCtx, r.runCtxCancel = context.WithCancel(context.Background())
	r.stat = new(resharderStat)
	if r.adoptFn == nil {
		r.adoptFn = r.adopt
	}
	if m := a.Component(metric.CName); m != nil {
		registerMetric(r.stat, m.(metric.Metric).Registry())
	}
	r.nodeConf.ObserveChanges(func(prev, cur nodeconf.NodeConf) {
		if sameTreeMembers(prev.Configuration(), cur.Configuration()) {
			// addresses or non-tree nodes changed: the ring is identical, no
			// space changes hands — don't waste a full index scan (the
			// periodic cycle remains as a backstop)
			log.Info("network configuration changed without tree membership changes: drain not scheduled",
				zap.Uint64("prevEpoch", prev.Configuration().Epoch),
				zap.Uint64("curEpoch", cur.Configuration().Epoch))
			return
		}
		log.Info("network configuration changed, scheduling drain cycle",
			zap.Uint64("prevEpoch", prev.Configuration().Epoch),
			zap.Uint64("curEpoch", cur.Configuration().Epoch))
		r.Trigger()
	})
	return
}

// sameTreeMembers reports whether both configurations contain the same set of
// tree-node peer ids. Equal membership means an identical chash ring (member
// capacities are constant today; revisit if capacity weights are introduced).
func sameTreeMembers(a, b nodeconf.Configuration) bool {
	treeSet := func(c nodeconf.Configuration) map[string]struct{} {
		set := make(map[string]struct{})
		for _, n := range c.Nodes {
			if n.HasType(nodeconf.NodeTypeTree) {
				set[n.PeerId] = struct{}{}
			}
		}
		return set
	}
	as, bs := treeSet(a), treeSet(b)
	if len(as) != len(bs) {
		return false
	}
	for id := range as {
		if _, ok := bs[id]; !ok {
			return false
		}
	}
	return true
}

func (r *resharder) Name() (name string) {
	return CName
}

func (r *resharder) Run(_ context.Context) (err error) {
	if !r.archiveStore.Shared() {
		log.Info("archive store is not shared: resharding drain is disabled")
		r.stat.state.Store(stateDisabled)
		close(r.done)
		return
	}
	r.stat.state.Store(stateIdle)
	go r.loop()
	return
}

// Trigger schedules an immediate drain cycle.
func (r *resharder) Trigger() {
	select {
	case r.trigger <- struct{}{}:
	default:
	}
}

func (r *resharder) loop() {
	defer close(r.done)
	ticker := time.NewTicker(time.Duration(r.conf.DrainIntervalMinutes) * time.Minute)
	defer ticker.Stop()
	// initial cycle picks up drains interrupted by a restart
	r.drainCycle()
	for {
		select {
		case <-r.runCtx.Done():
			return
		case <-r.trigger:
		case <-ticker.C:
		}
		r.drainCycle()
	}
}

func (r *resharder) drainCycle() {
	st := time.Now()
	r.stat.epoch.Store(r.nodeConf.Configuration().Epoch)
	defer func() {
		r.stat.lastCycleUnix.Store(time.Now().Unix())
	}()
	r.reconcileUnindexed()
	var candidates []string
	err := r.storage.IndexStorage().ReadHashes(r.runCtx, func(update nodestorage.SpaceUpdate) (bool, error) {
		if !r.nodeConf.IsResponsible(update.SpaceId) {
			candidates = append(candidates, update.SpaceId)
		}
		return true, nil
	})
	if err != nil {
		log.Warn("drain cycle: can't read index", zap.Error(err))
		return
	}
	r.stat.draining.Store(uint32(len(candidates)))
	if len(candidates) == 0 {
		r.stat.state.Store(stateIdle)
		return
	}
	r.stat.state.Store(stateDraining)
	log.Info("drain cycle started", zap.Int("spaces", len(candidates)))
	var moved, parked int
	for _, spaceId := range candidates {
		if r.runCtx.Err() != nil {
			return
		}
		ok, err := r.drainSpace(spaceId)
		if err != nil {
			r.stat.errors.Add(1)
			log.Warn("drain space failed", zap.String("spaceId", spaceId), zap.Error(err))
		}
		if ok {
			moved++
			r.stat.moved.Add(1)
		} else {
			parked++
		}
	}
	r.stat.draining.Store(uint32(parked))
	if parked == 0 {
		r.stat.state.Store(stateIdle)
	}
	log.Info("drain cycle finished", zap.Int("moved", moved), zap.Int("parked", parked), zap.Duration("dur", time.Since(st)))
}

// reconcileUnindexed indexes local space directories that have no index entry
// (legacy leftovers) or no status in it (e.g. a damaged db that couldn't be moved
// to the quarantine), so they become visible to draining and anti-entropy.
func (r *resharder) reconcileUnindexed() {
	ids, err := r.storage.AllSpaceIds()
	if err != nil {
		log.Warn("drain cycle: can't list space dirs", zap.Error(err))
		return
	}
	index := r.storage.IndexStorage()
	for _, id := range ids {
		if r.runCtx.Err() != nil {
			return
		}
		entry, eErr := index.SpaceStatusEntry(r.runCtx, id)
		if eErr == nil && !entry.Unindexed {
			continue
		}
		ctx, cancel := context.WithTimeout(r.runCtx, time.Minute)
		if iErr := r.storage.IndexSpace(ctx, id, true); iErr != nil {
			if eErr == nil {
				// a dir without an entry may be no space at all
				r.stat.errors.Add(1)
			}
			log.Warn("drain cycle: can't index unindexed space dir", zap.String("spaceId", id), zap.Error(iErr))
		} else {
			log.Info("drain cycle: indexed a space dir without an index entry", zap.String("spaceId", id))
		}
		cancel()
	}
}

// drainSpace hands one space off to the current owners. It returns ok=true
// when the local copy was deleted (or the space turned out to be handled
// already); ok=false parks the space for the next cycle.
func (r *resharder) drainSpace(spaceId string) (ok bool, err error) {
	ctx, cancel := context.WithTimeout(r.runCtx, spaceOpTimeout)
	defer cancel()

	index := r.storage.IndexStorage()
	entry, err := index.SpaceStatusEntry(ctx, spaceId)
	if err != nil {
		return false, err
	}
	switch entry.Status {
	case nodestorage.SpaceStatusOk, nodestorage.SpaceStatusArchived:
	default:
		// deletion flow, errors and already-moved spaces are not drained
		return true, nil
	}
	// the configuration could have changed since the candidate list was built
	if r.nodeConf.IsResponsible(spaceId) {
		return true, nil
	}

	status := entry.Status
	if status == nodestorage.SpaceStatusArchived {
		exists, hErr := r.archiveStore.Exists(ctx, spaceId)
		if hErr != nil {
			return false, hErr
		}
		if !exists {
			if !r.storage.SpaceExists(spaceId) {
				// no data anywhere locally: nothing to hand off; leave the entry
				// for the operator, the owners sync from the other replicas
				return false, index.MarkError(ctx, spaceId, "drain: archived but object and db are missing")
			}
			// the object is gone but the db is present: repair the status first
			// (opening a space whose index says Archived would trigger a restore
			// of the very object that is missing) and hand it off as live
			replaced, rErr := index.ReplaceStatus(ctx, spaceId, nodestorage.SpaceStatusOk, nodestorage.SpaceStatusArchived)
			if rErr != nil || !replaced {
				return false, rErr
			}
			status = nodestorage.SpaceStatusOk
		}
	}

	// heads advertised to the owners; for live spaces they are read from the
	// snapshot itself so they exactly describe the uploaded object
	newHash := entry.NewHash
	compressedSize, uncompressedSize := entry.ArchiveSizeCompressed, entry.ArchiveSizeUncompressed
	eager := false
	if status == nodestorage.SpaceStatusOk {
		if !r.storage.SpaceExists(spaceId) {
			// a damaged db can go to the quarantine at any time, and the archiver
			// then sets Error. That is no hand-off: with Moved the sweeper would
			// remove the archive object
			cur, cErr := index.SpaceStatusEntry(ctx, spaceId)
			if cErr != nil || cur.Unindexed || cur.Status != nodestorage.SpaceStatusOk {
				return cErr == nil, cErr
			}
			// index entry without local data: nothing to hand off
			return index.ReplaceStatus(ctx, spaceId, nodestorage.SpaceStatusMoved, nodestorage.SpaceStatusOk)
		}
		if newHash, compressedSize, uncompressedSize, err = r.archive.ForceArchive(ctx, spaceId); err != nil {
			return false, err
		}
		// writes may have landed while the snapshot was taken/uploaded: park
		// and retry next cycle rather than hand off a stale object
		cur, cErr := index.SpaceStatusEntry(ctx, spaceId)
		if cErr != nil {
			return false, cErr
		}
		if cur.NewHash != newHash {
			log.Info("drain: space changed during snapshot, retrying next cycle", zap.String("spaceId", spaceId))
			return false, nil
		}
		eager = true
	}

	req := &nodesyncproto.AdoptArchiveRequest{
		SpaceId: spaceId,
		SrcKey:  r.archiveStore.Key(spaceId),
		// OldHash is a legacy wire field: mirror NewHash for receivers that
		// still compare both
		OldHash:          newHash,
		NewHash:          newHash,
		Eager:            eager,
		CompressedSize:   compressedSize,
		UncompressedSize: uncompressedSize,
	}

	owners := r.nodeConf.NodeIds(spaceId)
	if len(owners) == 0 {
		// no reachable owners in the current ring (e.g. a force-applied broken
		// configuration): never delete without a real handoff
		r.stat.parked.Add(1)
		return false, nil
	}
	minAcks := 2
	if len(owners) < minAcks {
		minAcks = len(owners)
	}
	var acks, diverged int
	for _, peerId := range owners {
		resp, aErr := r.adoptFn(ctx, peerId, req)
		if aErr != nil {
			if errors.Is(aErr, nodesyncproto.ErrSpaceDeleted) {
				// the network deleted this space: drop the local copy
				log.Info("drain: space is deleted by the network", zap.String("spaceId", spaceId))
				return true, r.deleteLocal(ctx, spaceId, entry)
			}
			log.Debug("drain: adopt failed", zap.String("spaceId", spaceId), zap.String("peerId", peerId), zap.Error(aErr))
			continue
		}
		switch resp.Result {
		case nodesyncproto.AdoptArchiveResult_AdoptArchiveOk,
			nodesyncproto.AdoptArchiveResult_AdoptArchiveAlreadyHaveSame:
			acks++
		case nodesyncproto.AdoptArchiveResult_AdoptArchiveAlreadyHaveDiverged:
			diverged++
		}
	}
	if acks < minAcks {
		if diverged > 0 {
			// an owner holds a different version: converge via tree sync
			// (loading the space syncs it with the current owners), retry next cycle
			r.hotSync.UpdateQueue([]string{spaceId})
		}
		r.stat.parked.Add(1)
		return false, nil
	}
	// deletion safety: the heads the owners ACKed must still be the local
	// heads — a mismatch means writes landed during the handoff
	cur, err := index.SpaceStatusEntry(ctx, spaceId)
	if err != nil {
		return false, err
	}
	if cur.NewHash != newHash {
		log.Info("drain: heads changed during handoff, retrying next cycle", zap.String("spaceId", spaceId))
		return false, nil
	}
	return true, r.deleteLocal(ctx, spaceId, entry)
}

func (r *resharder) deleteLocal(ctx context.Context, spaceId string, entry nodestorage.SpaceStatusEntry) (err error) {
	// the local copy goes first: once the object is gone, the node may adopt the
	// space again and restore it. An Ok space is Moved together with its data, or
	// it would be loaded again without them. Any other status stays until the
	// object is gone, so that no other object is adopted in the meantime. A crash
	// leaves a drain candidate for the next cycle, or only the object of a Moved
	// space, which the archive sweeper collects.
	closed, err := r.storage.DeleteSpaceStorage(ctx, spaceId, nodestorage.SpaceStatusMoved)
	if closed {
		// a loaded space would be used without its db, also after the node
		// adopts it again
		r.spaceService.EvictSpace(spaceId)
	}
	if err != nil {
		return
	}
	if dErr := r.archiveStore.Delete(ctx, spaceId); dErr != nil && !errors.Is(dErr, archivestore.ErrNotFound) {
		log.Warn("drain: can't delete archive object", zap.String("spaceId", spaceId), zap.Error(dErr))
	}
	// a status that the deletion log wrote meanwhile stays: a deleted space that is
	// marked Moved could be adopted again. Error comes from an archiver that found
	// no store anymore.
	if _, err = r.storage.IndexStorage().ReplaceStatus(context.WithoutCancel(ctx), spaceId, nodestorage.SpaceStatusMoved,
		nodestorage.SpaceStatusOk, nodestorage.SpaceStatusArchived, nodestorage.SpaceStatusError); err != nil {
		return
	}
	log.Info("space handed off and deleted locally", zap.String("spaceId", spaceId))
	return
}

func (r *resharder) adopt(ctx context.Context, peerId string, req *nodesyncproto.AdoptArchiveRequest) (resp *nodesyncproto.AdoptArchiveResponse, err error) {
	p, err := r.pool.Get(ctx, peerId)
	if err != nil {
		return
	}
	err = p.DoDrpc(ctx, func(conn drpc.Conn) error {
		var dErr error
		resp, dErr = nodesyncproto.NewDRPCNodeSyncClient(conn).AdoptArchive(ctx, req)
		return dErr
	})
	if err != nil {
		return nil, rpcerr.Unwrap(err)
	}
	return
}

func (r *resharder) Close(_ context.Context) (err error) {
	r.runCtxCancel()
	select {
	case <-r.done:
	case <-time.After(time.Second * 10):
	}
	return
}
