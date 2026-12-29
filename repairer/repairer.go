package repairer

import (
	"context"
	"errors"
	"time"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/commonspace/spacesyncproto"
	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/net/rpc/rpcerr"
	"github.com/anyproto/any-sync/nodeconf"
	"go.uber.org/zap"

	"github.com/anyproto/any-sync-node/nodestorage"
	"github.com/anyproto/any-sync-node/nodesync/coldsync"
)

const CName = "node.repairer"

var log = logger.NewNamed(CName)

const (
	defaultRepairIntervalMinutes = 60
	// spaceRepairTimeout bounds a single space repair (quarantine + cold pull)
	spaceRepairTimeout = time.Minute * 10
	// restoreStatusTimeout bounds the write that sets a space back to Error; the
	// index can be busy with another write
	restoreStatusTimeout = time.Minute
)

func New() Repairer {
	return new(repairer)
}

// Repairer periodically self-heals spaces whose index status is Error
// (failed archive, corrupted db, missing data) while this node is responsible
// for them. It first tries to repair in place (the error may have been
// transient); a genuinely broken db is quarantined under <root>/.quarantine
// (data preserved for the operator) and a valid copy is pulled from another
// responsible node with the regular coldsync — the same mechanic anti-entropy
// uses for missing spaces, so it works on every network, shared bucket or not.
type Repairer interface {
	app.ComponentRunnable
}

type configGetter interface {
	GetRepairer() Config
}

type Config struct {
	// RepairIntervalMinutes is the period of the repair cycle, default 60.
	RepairIntervalMinutes int `yaml:"repairIntervalMinutes"`
}

type repairer struct {
	nodeConf nodeconf.Service
	storage  nodestorage.NodeStorage
	coldSync coldsync.ColdSync
	conf     Config

	runCtx       context.Context
	runCtxCancel context.CancelFunc
	done         chan struct{}
	stat         *repairerStat

	// disableLoop keeps the background loop off (unit tests drive cycles directly)
	disableLoop bool
}

func (r *repairer) Init(a *app.App) (err error) {
	r.nodeConf = a.MustComponent(nodeconf.CName).(nodeconf.Service)
	r.storage = a.MustComponent(nodestorage.CName).(nodestorage.NodeStorage)
	r.coldSync = a.MustComponent(coldsync.CName).(coldsync.ColdSync)
	if g, ok := a.Component("config").(configGetter); ok {
		r.conf = g.GetRepairer()
	}
	if r.conf.RepairIntervalMinutes <= 0 {
		r.conf.RepairIntervalMinutes = defaultRepairIntervalMinutes
	}
	r.runCtx, r.runCtxCancel = context.WithCancel(context.Background())
	r.done = make(chan struct{})
	r.stat = new(repairerStat)
	if m := a.Component(metric.CName); m != nil {
		registerMetric(r.stat, m.(metric.Metric).Registry())
	}
	return
}

func (r *repairer) Name() (name string) {
	return CName
}

func (r *repairer) Run(_ context.Context) (err error) {
	if r.disableLoop {
		close(r.done)
		return
	}
	go r.loop()
	return
}

func (r *repairer) loop() {
	defer close(r.done)
	ticker := time.NewTicker(time.Duration(r.conf.RepairIntervalMinutes) * time.Minute)
	defer ticker.Stop()
	r.repairCycle()
	for {
		select {
		case <-r.runCtx.Done():
			return
		case <-ticker.C:
		}
		r.repairCycle()
	}
}

func (r *repairer) repairCycle() {
	var candidates []string
	err := r.storage.IndexStorage().ReadSpacesByStatus(r.runCtx, nodestorage.SpaceStatusError, func(spaceId string) (bool, error) {
		// spaces we are not responsible for are not repairable from owners
		// that way; they stay visible for the operator
		if r.nodeConf.IsResponsible(spaceId) {
			candidates = append(candidates, spaceId)
		}
		return true, nil
	})
	if err != nil {
		log.Warn("repair cycle: can't read index", zap.Error(err))
		return
	}
	r.stat.errored.Store(uint32(len(candidates)))
	if len(candidates) == 0 {
		return
	}
	log.Info("repair cycle started", zap.Int("spaces", len(candidates)))
	var repaired, failed int
	for _, spaceId := range candidates {
		if r.runCtx.Err() != nil {
			return
		}
		if err := r.repairSpace(spaceId); err != nil {
			failed++
			log.Warn("space repair failed", zap.String("spaceId", spaceId), zap.Error(err))
		} else {
			repaired++
		}
	}
	r.stat.errored.Store(uint32(failed))
	log.Info("repair cycle finished", zap.Int("repaired", repaired), zap.Int("failed", failed))
}

func (r *repairer) repairSpace(spaceId string) (err error) {
	ctx, cancel := context.WithTimeout(r.runCtx, spaceRepairTimeout)
	defer cancel()
	index := r.storage.IndexStorage()

	entry, err := index.SpaceStatusEntry(ctx, spaceId)
	if err != nil {
		return
	}
	// looked up before the status changes: from then on any open can take a damaged
	// store away
	exists := r.storage.SpaceExists(spaceId)
	// the space must be openable for validation, and Error status blocks
	// opening; on any failure below the status flips back to Error. A deletion
	// that comes in before or during the repair keeps its status
	replaced, err := index.ReplaceStatus(ctx, spaceId, nodestorage.SpaceStatusOk, nodestorage.SpaceStatusError)
	if err != nil {
		return
	}
	if !replaced {
		return errStatusChanged
	}
	restoreFrom := []nodestorage.SpaceStatus{nodestorage.SpaceStatusOk}
	defer func() {
		if err != nil {
			// a repair that is cancelled needs the write too: no later cycle would
			// pick up a space that stays Ok
			restoreCtx, restoreCancel := context.WithTimeout(context.WithoutCancel(ctx), restoreStatusTimeout)
			defer restoreCancel()
			restored, sErr := index.ReplaceStatus(restoreCtx, spaceId, nodestorage.SpaceStatusError, restoreFrom...)
			if sErr == nil && !restored {
				sErr = errStatusChanged
			}
			if sErr != nil {
				log.Error("can't restore error status", zap.String("spaceId", spaceId), zap.Error(sErr))
			}
		}
	}()

	if exists {
		// the error may have been transient (e.g. a failed archive upload):
		// if the db opens and indexes fine, the space is healthy in place
		ipErr := r.storage.IndexSpace(ctx, spaceId, true)
		if ipErr == nil {
			log.Info("space repaired in place", zap.String("spaceId", spaceId))
			r.stat.repairedInPlace.Add(1)
			return nil
		}
		if nodestorage.IsDamaged(ipErr) {
			// the open has removed the status. After any other error, a space without a
			// status stays missing: the store held no data
			restoreFrom = append(restoreFrom, nodestorage.SpaceStatusUnindexed)
		} else if errors.Is(ipErr, spacestorage.ErrSpaceStorageMissing) {
			// the store held no data, or another open took it away. A missing space
			// comes back with node sync or with a client's push, which Error would
			// refuse, so this comes before the cancellation
			log.Info("repair: the space is missing now", zap.String("spaceId", spaceId))
			return nil
		}
		if ctx.Err() != nil || errors.Is(ipErr, coldsync.ErrSpaceExistsLocally) || errors.Is(ipErr, nodestorage.ErrStoreEmpty) {
			// cancelled, or a node sync looked at the space at the same time: that says
			// nothing about the db. Or an empty store that couldn't be moved: a new copy
			// may have replaced it by now, and any later open tries again
			return ipErr
		}
		if errors.Is(ipErr, nodestorage.ErrStatusDeleted) || errors.Is(ipErr, nodestorage.ErrStatusRefused) {
			// the db wasn't opened because of a status that may have changed again,
			// for example by a deletion that is cancelled
			return ipErr
		}
		if status, sErr := index.SpaceStatus(ctx, spaceId); sErr != nil || status != nodestorage.SpaceStatusOk {
			// for example deleted meanwhile: the db isn't ours to move any more
			return errors.Join(ipErr, sErr)
		}
		// genuinely broken: park the data for the operator and pull a fresh copy.
		// A damaged db is in quarantine already since it was opened
		if !errors.Is(ipErr, nodestorage.ErrStoreDamaged) {
			quarantinePath, qErr := r.storage.QuarantineSpace(ctx, spaceId)
			if qErr != nil {
				return qErr
			}
			log.Warn("corrupted space quarantined", zap.String("spaceId", spaceId), zap.String("path", quarantinePath))
		}
		r.stat.quarantined.Add(1)
	}

	// pull a valid copy from a responsible neighbor
	var (
		pulled  bool
		owners  = r.nodeConf.NodeIds(spaceId)
		missing int
	)
	for _, peerId := range owners {
		pErr := r.coldSync.Sync(ctx, spaceId, peerId)
		if pErr == nil {
			pulled = true
			break
		}
		if errors.Is(rpcerr.Unwrap(pErr), spacesyncproto.ErrSpaceMissing) {
			// the owner definitively does not hold the space (as opposed to
			// being unreachable or holding a broken copy)
			missing++
		}
		log.Debug("repair: cold pull failed", zap.String("spaceId", spaceId), zap.String("peerId", peerId), zap.Error(pErr))
	}
	if !pulled {
		if len(owners) > 0 && missing == len(owners) && entry.NewHash == "" {
			// nobody holds the space, we hold nothing, and no heads were ever
			// recorded: the entry is a leftover of a space that never durably
			// existed (e.g. an uncommitted space push) — garbage-collect it so
			// the id is usable again and the error stops alerting
			if dErr := index.DeleteSpaceEntry(ctx, spaceId); dErr != nil {
				return dErr
			}
			log.Info("repair: dropped an entry of a space that never existed anywhere", zap.String("spaceId", spaceId))
			r.stat.droppedEntries.Add(1)
			return nil
		}
		return errNoValidCopy
	}
	// validate and register the pulled copy (index hashes + nodehead)
	if err = r.storage.IndexSpace(ctx, spaceId, true); err != nil {
		return err
	}
	log.Info("space repaired from a neighbor", zap.String("spaceId", spaceId))
	r.stat.repaired.Add(1)
	return nil
}

func (r *repairer) Close(_ context.Context) (err error) {
	r.runCtxCancel()
	select {
	case <-r.done:
	case <-time.After(time.Second * 10):
	}
	return
}
