//go:generate mockgen -destination mock_nodestorage/mock_nodestorage.go github.com/anyproto/any-sync-node/nodestorage NodeStorage,IndexStorage
package nodestorage

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	anystore "github.com/anyproto/any-store"
	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/debugstat"
	"github.com/anyproto/any-sync/app/ocache"
	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/acl/list"
	"github.com/anyproto/any-sync/commonspace/object/acl/recordverifier"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/metric"
	"github.com/anyproto/any-sync/util/slice"
	"github.com/anyproto/go-sqlite"
	"go.uber.org/zap"
)

const CName = spacestorage.CName

var (
	ErrClosed                  = errors.New("space storage closed")
	ErrLocked                  = errors.New("space storage locked")
	ErrArchived                = errors.New("space is archived")
	ErrSpaceIdIsEmpty          = errors.New("space id is empty")
	ErrDoesntSupportSpaceStats = errors.New("doesn't support nodestorage.ObjectSpaceStats")
	ErrDeleted                 = errors.New("space storage deleted")

	// ErrStatusRefused means that the space can't be loaded because of its index status: it was handed off or is damaged
	ErrStatusRefused = errors.New("space status doesn't allow loading")
	// ErrStatusDeleted means that the space is deleted or will be. It isn't ErrSpaceStorageMissing, because the space
	// service pulls or creates a missing space
	ErrStatusDeleted = errors.New("space is deleted or will be")

	// ErrStoreDamaged is ErrSpaceStorageMissing for a store that held data: the open
	// that returns it has moved the store to the quarantine.
	ErrStoreDamaged = fmt.Errorf("space store is damaged: %w", spacestorage.ErrSpaceStorageMissing)
	// ErrStoreEmpty is returned for a fetched copy, and for a store that can't be taken
	// away. Otherwise a space whose store held no data is just missing.
	ErrStoreEmpty = errors.New("store has no collections")
	// errStillIndexed means that the node would go on vouching for a lost store.
	errStillIndexed = errors.New("can't take the lost store out of the index")
)

const (
	// maxEmptyStoreSize is above the size of a store without a space (20 KB) and
	// below that of the smallest closed store with one (92 KB). A probe of a healthy
	// store would leave a log and a -shm file there. With synchronous=off a larger
	// store can lose its tables too: the next open finds it.
	maxEmptyStoreSize = 64 << 10
	// emptyStoreWindow and maxRecentSpaces limit the search at start. The data of a
	// store is usually on the disk within 10 minutes after the last use in the
	// index: the index notes a use every 5 minutes, the caches close the store a few
	// minutes later, and the kernel writes it back within about 30 seconds. An open
	// finds the empty stores that the search misses.
	emptyStoreWindow = 15 * time.Minute
	maxRecentSpaces  = 50_000
	// storeCheckWorkers is how many stores the start checks at the same time.
	storeCheckWorkers = 16
)

func New() NodeStorage {
	return &storageService{}
}

type optKey int

const (
	createKeyVal optKey = 0
	doKeyVal     optKey = 1
	doAfterOpen  optKey = 2
	deleteKeyVal optKey = 3
)

func anyStoreConfig(synchronous string) *anystore.Config {
	return &anystore.Config{
		ReadConnections: 4,
		SQLiteConnectionOptions: map[string]string{
			"synchronous": synchronous,
		},
	}
}

type (
	DoFunc          = func() error
	DoAfterOpenFunc = func(db anystore.DB) error
)

type NodeStorage interface {
	spacestorage.SpaceStorageProvider
	IndexStorage() IndexStorage
	IndexSpace(ctx context.Context, spaceId string, setHead bool) error
	SpaceStorage(ctx context.Context, spaceId string) (spacestorage.SpaceStorage, error)
	// TryLockAndDo runs do, which fetches the store of a missing space, and opens
	// the store. If it can't be opened, it is removed.
	TryLockAndDo(ctx context.Context, spaceId string, do DoFunc) (err error)
	TryLockAndOpenDb(ctx context.Context, spaceId string, do DoAfterOpenFunc) (err error)
	DumpStorage(ctx context.Context, id string, do func(path string) error) (err error)
	AllSpaceIds() (ids []string, err error)
	OnDeleteStorage(onDelete func(ctx context.Context, spaceId string))
	OnWriteHash(onWrite func(ctx context.Context, spaceId, hash string))
	// OnSpaceChange sets the callback for changes of spaces. It is called after the one of OnWriteHash,
	// but not for IndexSpace, which only reads what the store has. There is only one, to be set before Run.
	OnSpaceChange(onChange func(spaceId string))
	StoreDir(spaceId string) (path string)
	// DeleteSpaceStorage closes the space db, removes its directory and writes
	// the final status. Nobody can open or create the space between the last two.
	// SpaceStatusMoved replaces only Ok or a missing status: the caller writes it
	// over another one when the archive object is gone too.
	// A loaded space is not unloaded: when closed is true, also with an error, it
	// has no open db anymore and the caller evicts it.
	DeleteSpaceStorage(ctx context.Context, spaceId string, status SpaceStatus) (closed bool, err error)
	ForceRemove(id string) (err error)
	GetStats(ctx context.Context, id string, treeTop int) (spaceStats SpaceStats, err error)
	// DiskGen returns the storage-root generation marker; DiskGen().Fresh()
	// reports that the storage root was initialized on this start (new node or
	// replaced/wiped disk).
	DiskGen() DiskGen
	// QuarantineSpace closes the space db and moves its directory aside
	// (preserved under <root>/.quarantine), e.g. before re-fetching a valid
	// copy of a corrupted space from another node.
	QuarantineSpace(ctx context.Context, spaceId string) (quarantinePath string, err error)
	// DeleteQuarantined removes the quarantined stores of a deleted space.
	DeleteQuarantined(spaceId string) (err error)
}

type StorageStats struct {
	Total  int                `json:"total"`
	Spaces []SpaceStorageStat `json:"spaces"`
}

type SpaceStorageStat struct {
	Id            string `json:"id"`
	Refs          int    `json:"refs"`
	Info          string `json:"info"`
	InStorageSecs int    `json:"inStorageSecs"`
}

type archiveService interface {
	Restore(ctx context.Context, spaceId string) error
}

const (
	archiveCName      = "node.archive"
	quarantineDirName = ".quarantine"
)

type storageService struct {
	rootPath        string
	synchronous     string
	cache           ocache.OCache
	indexStorage    IndexStorage
	updater         *spaceUpdater
	onWriteHash     func(ctx context.Context, spaceId, hash string)
	onSpaceChange   func(spaceId string)
	onDeleteStorage func(ctx context.Context, spaceId string)
	currentSpaces   map[string]*storageContainer
	mu              sync.Mutex
	statService     debugstat.StatService
	archive         archiveService
	diskGen         DiskGen
}

func (s *storageService) Init(a *app.App) (err error) {
	cfg := a.MustComponent("config").(configGetter).GetStorage()
	if s.synchronous, err = cfg.anyStoreSynchronous(); err != nil {
		return err
	}
	if s.synchronous == "off" {
		log.Warn("storage.anyStoreSynchronous is off: a power loss or a host crash can corrupt space stores; use normal or full")
	}
	s.archive = a.MustComponent(archiveCName).(archiveService)
	s.updater = newSpaceUpdater(func(updates []SpaceUpdate) {
		if s.indexStorage == nil {
			return
		}
		if err := s.indexStorage.UpdateHash(context.Background(), updates...); err != nil {
			log.Error("failed to update hashes", zap.Error(err))
		}
		// a synced update is no change, and its hash can be an old one
		updates = slices.DeleteFunc(updates, func(update SpaceUpdate) bool { return update.Synced })
		if s.onWriteHash != nil {
			for _, update := range updates {
				s.onWriteHash(context.Background(), update.SpaceId, update.NewHash)
			}
		}
		if s.onSpaceChange != nil {
			for _, update := range updates {
				s.onSpaceChange(update.SpaceId)
			}
		}
	})
	s.rootPath = cfg.AnyStorePath
	if _, err = os.Stat(s.rootPath); err != nil {
		err = os.MkdirAll(s.rootPath, 0755)
		if err != nil {
			return err
		}
	}
	if s.diskGen, err = loadOrCreateDiskGen(s.rootPath); err != nil {
		return err
	}
	if s.diskGen.Fresh() {
		log.Warn("storage root initialized on this start: fresh disk or new node", zap.String("diskGenId", s.diskGen.GenId))
	}
	comp, ok := a.Component(debugstat.CName).(debugstat.StatService)
	if !ok {
		comp = debugstat.NewNoOp()
	}
	s.statService = comp
	s.statService.AddProvider(s)
	s.cache = ocache.New(s.loadFunc,
		ocache.WithLogger(log.Sugar()),
		ocache.WithGCPeriod(time.Minute),
		ocache.WithTTL(60*time.Second))
	if m := a.Component(metric.CName); m != nil {
		registerMetric(&StorageStat{cache: s.cache}, m.(metric.Metric).Registry())
	}
	return nil
}

func (s *storageService) Name() (name string) {
	return CName
}

func (s *storageService) Run(ctx context.Context) (err error) {
	s.updater.Run()
	s.indexStorage, err = OpenIndexStorage(ctx, s.rootPath)
	if err != nil {
		log.Error("failed to open index storage", zap.Error(err))
		return err
	}
	var (
		currentIds []string
		// the entries whose hash the store may have lost
		unsynced = map[string]SpaceUpdate{}
	)
	err = s.indexStorage.ReadHashes(ctx, func(update SpaceUpdate) (bool, error) {
		currentIds = append(currentIds, update.SpaceId)
		if !update.Synced {
			unsynced[update.SpaceId] = update
		}
		return true, nil
	})
	if err != nil {
		log.Error("failed to read hashes", zap.Error(err))
		return err
	}
	// before anything changes the times of the last use or uses the hashes
	if err = s.checkStores(ctx, unsynced); err != nil {
		log.Error("failed to check the stores", zap.Error(err))
		return err
	}
	allIds, err := s.AllSpaceIds()
	if err != nil {
		log.Error("failed to get all space ids", zap.Error(err))
		return err
	}
	_, toUpdate := slice.DifferenceRemovedAdded(currentIds, allIds)
	for _, id := range toUpdate {
		err := s.IndexSpace(ctx, id, false)
		if err != nil {
			log.Error("failed to index space", zap.String("spaceId", id), zap.Error(err))
			continue
		}
		err = s.ForceRemove(id)
		if err != nil {
			log.Error("failed to remove space", zap.String("spaceId", id), zap.Error(err))
		}
	}
	return
}

func (s *storageService) ProvideStat() any {
	stat := &StorageStats{}
	s.cache.ForEach(func(v ocache.Object) (isContinue bool) {
		cont := v.(*storageContainer)
		cont.mx.Lock()
		defer cont.mx.Unlock()
		stat.Total++
		stat.Spaces = append(stat.Spaces, SpaceStorageStat{
			Id:            cont.id,
			Refs:          cont.handlers,
			Info:          cont.debugInfo,
			InStorageSecs: int(time.Since(cont.created).Seconds()),
		})
		return true
	})
	return stat
}

func (s *storageService) StatId() string {
	return CName
}

func (s *storageService) StatType() string {
	return CName
}

func (s *storageService) onHashChange(spaceId, hash string) {
	_ = s.updater.Add(SpaceUpdate{
		SpaceId: spaceId,
		NewHash: hash,
		Updated: time.Now(),
	})
}

func (s *storageService) IndexStorage() IndexStorage {
	return s.indexStorage
}

func (s *storageService) openDb(ctx context.Context, id string) (db anystore.DB, err error) {
	dbPath := s.dbPath(id)
	if _, err := os.Stat(dbPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, spacestorage.ErrSpaceStorageMissing
		}
		return nil, err
	}
	return anystore.Open(ctx, dbPath, anyStoreConfig(s.synchronous))
}

// openNonEmptyDb opens the store of an existing space, which has collections.
func (s *storageService) openNonEmptyDb(ctx context.Context, id string) (db anystore.DB, err error) {
	if db, err = s.openDb(ctx, id); err != nil {
		// a power loss can leave a new store with its first page only, which any-store refuses
		if errors.Is(err, anystore.ErrIncompatibleVersion) {
			if empty, _ := isEmptyStore(s.dbPath(id)); empty {
				err = ErrStoreEmpty
			}
		}
		return nil, err
	}
	collNames, err := db.GetCollectionNames(ctx)
	if err == nil && len(collNames) == 0 {
		err = ErrStoreEmpty
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func (s *storageService) createDb(ctx context.Context, id string) (db anystore.DB, err error) {
	dirPath := s.StoreDir(id)
	err = os.MkdirAll(dirPath, 0755)
	if err != nil {
		return nil, err
	}
	dbPath := path.Join(dirPath, "store.db")
	return anystore.Open(ctx, dbPath, anyStoreConfig(s.synchronous))
}

const (
	debugInfoIsCreate  = "create"
	debugInfoIsOpen    = "open"
	debugInfoIsAfterDo = "afterDo"
)

func (s *storageService) loadFunc(ctx context.Context, id string) (value ocache.Object, err error) {
	var (
		info    string
		fetched bool
		cont    *storageContainer
	)
	defer func() {
		if cont != nil {
			cont.debugInfo = info
		}
	}()

	if deleteFn, ok := ctx.Value(deleteKeyVal).(func()); ok {
		deleteFn()
		// the loads that waited for the deletion get the answer of the new status.
		// ErrLocked, if it still lets the space load or restores it
		statusErr := s.checkStatus(context.WithoutCancel(ctx), id)
		if statusErr == nil || errors.Is(statusErr, ErrArchived) {
			statusErr = ErrLocked
		}
		return nil, statusErr
	}

	statusErr := s.checkStatus(ctx, id)
	if statusErr != nil {
		if errors.Is(statusErr, ErrArchived) {
			if err = s.archive.Restore(ctx, id); err != nil {
				return nil, err
			}
		} else {
			return nil, statusErr
		}
	}

	if fn, ok := ctx.Value(doKeyVal).(DoFunc); ok {
		err := fn()
		if err != nil {
			return nil, err
		}
		info = debugInfoIsAfterDo
		fetched = true
		// continue to open
	} else if ctx.Value(createKeyVal) != nil {
		if s.SpaceExists(id) {
			return nil, spacestorage.ErrSpaceStorageExists
		}
		db, err := s.createDb(ctx, id)
		if err != nil {
			return nil, err
		}
		info = debugInfoIsCreate
		cont = s.newContainer(db, id)
		return cont, nil
	} else {
		info = debugInfoIsOpen
	}
	db, err := s.openNonEmptyDb(ctx, id)
	if err != nil {
		if fetched {
			// a copy that stays would block fetching the space from the next owner
			return nil, errors.Join(err, os.RemoveAll(s.StoreDir(id)))
		}
		return nil, s.dropIfDamaged(ctx, id, err)
	}
	cont = s.newContainer(db, id)

	if fn, ok := ctx.Value(doAfterOpen).(DoAfterOpenFunc); ok {
		if err = fn(db); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	return cont, nil
}

// IsDamaged reports whether err proves that a store with data can't be used,
// whether the open could move it to the quarantine or not. Any other error can be
// temporary, for example when the ctx was cancelled.
func IsDamaged(err error) bool {
	switch sqlite.ErrCode(err).ToPrimary() {
	case sqlite.ResultCorrupt, sqlite.ResultNotADB:
		return true
	}
	return errors.Is(err, ErrStoreDamaged)
}

// dropIfDamaged moves a damaged store to the quarantine and returns
// ErrStoreDamaged, or just ErrSpaceStorageMissing if the store held no data: node
// sync then pulls the space from another owner, or a client pushes it. The index
// goes first, because with it the node would still look in sync. If that fails,
// the store stays and the next open tries again. Any other cause is returned as
// it is.
func (s *storageService) dropIfDamaged(ctx context.Context, id string, cause error) error {
	isEmpty := errors.Is(cause, ErrStoreEmpty)
	if !isEmpty && !IsDamaged(cause) {
		return cause
	}
	if err := s.indexStorage.Unindex(ctx, id); err != nil {
		return fmt.Errorf("%w; can't unindex the damaged store: %w", cause, err)
	}
	if s.onDeleteStorage != nil {
		s.onDeleteStorage(ctx, id)
	}
	quarantinePath, err := s.moveToQuarantine(id)
	if err != nil {
		return fmt.Errorf("%w; can't quarantine the damaged store: %w", cause, err)
	}
	log.Error("damaged space store quarantined", zap.String("spaceId", id), zap.String("path", quarantinePath), zap.Error(cause))
	if isEmpty {
		return spacestorage.ErrSpaceStorageMissing
	}
	return ErrStoreDamaged
}

// checkStores looks at the stores from which a power loss may have taken something,
// so that the node doesn't vouch for it: the unsynced ones, and those that were in use
// shortly before the node stopped, because an older version marks none. There can be
// millions of others. The index gets the hash that an unsynced store has, and a store
// without data goes to the quarantine.
func (s *storageService) checkStores(ctx context.Context, unsynced map[string]SpaceUpdate) (err error) {
	started := time.Now()
	ids, err := s.indexStorage.RecentSpaces(ctx, emptyStoreWindow, maxRecentSpaces)
	if err != nil {
		return err
	}
	ids = slices.AppendSeq(ids, maps.Keys(unsynced))
	slices.Sort(ids)
	ids = slices.Compact(ids)
	var (
		wg      sync.WaitGroup
		limiter = make(chan struct{}, storeCheckWorkers)

		mu                         sync.Mutex
		dropped, corrected, failed int
		updates                    []SpaceUpdate
		indexErr                   error
	)
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		limiter <- struct{}{}
		wg.Go(func() {
			defer func() { <-limiter }()
			var (
				stored    SpaceUpdate
				isDropped bool
				checkErr  error
			)
			entry, isUnsynced := unsynced[id]
			if isUnsynced {
				stored, isDropped, checkErr = s.checkUnsynced(ctx, id)
			} else {
				isDropped, checkErr = s.dropIfEmpty(ctx, id)
			}
			mu.Lock()
			defer mu.Unlock()
			switch {
			case checkErr != nil:
				if errors.Is(checkErr, errStillIndexed) {
					indexErr = checkErr
				}
				// a failing disk can break all of them: one error is enough for the log
				if failed++; failed == 1 {
					log.Error("can't check a store", zap.String("spaceId", id), zap.Error(checkErr))
				}
			case isDropped:
				dropped++
			case isUnsynced:
				if stored.NewHash != entry.NewHash {
					corrected++
					// the time of the last use stays as it was
					updates = append(updates, SpaceUpdate{SpaceId: id, NewHash: stored.NewHash, Updated: entry.Updated})
				}
				if stored.Synced {
					updates = append(updates, stored)
				}
			}
		})
	}
	wg.Wait()
	if err = cmp.Or(ctx.Err(), indexErr); err == nil && len(updates) > 0 {
		err = s.indexStorage.UpdateHash(ctx, updates...)
	}
	if err != nil {
		return err
	}
	log.Info("checked the stores", zap.Int("spaces", len(ids)), zap.Int("unsynced", len(unsynced)), zap.Int("dropped", dropped),
		zap.Int("corrected", corrected), zap.Int("failed", failed), zap.Duration("dur", time.Since(started)))
	return nil
}

// checkUnsynced returns the hash that a store has now, and whether it is synced. A
// store that is missing or empty is dropped. Whether one is damaged shows when it is
// opened: SQLite takes a store of any-store v2 for a damaged one too.
func (s *storageService) checkUnsynced(ctx context.Context, id string) (stored SpaceUpdate, dropped bool, err error) {
	stored.SpaceId = id
	stored.NewHash, stored.Synced, err = readClosedStore(s.dbPath(id), id)
	if errors.Is(err, ErrStoreEmpty) || errors.Is(err, os.ErrNotExist) {
		dropped, err = s.dropStore(ctx, id)
	}
	return stored, dropped, err
}

// dropIfEmpty also drops a space whose store.db is gone.
func (s *storageService) dropIfEmpty(ctx context.Context, id string) (dropped bool, err error) {
	info, err := os.Stat(s.dbPath(id))
	if err == nil {
		if info.Size() > maxEmptyStoreSize {
			return false, nil
		}
		if empty, err := isEmptyStore(s.dbPath(id)); err != nil || !empty {
			return false, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	return s.dropStore(ctx, id)
}

// dropStore is for the start: nothing else uses the store before Run ends. If a step
// fails, all stays as it was, and the next start or open tries again. It moves the
// store first: the next start would open one without an index entry with any-store,
// which waits for a lock without a limit.
func (s *storageService) dropStore(ctx context.Context, id string) (dropped bool, err error) {
	quarantinePath, moveErr := s.moveToQuarantine(id)
	if moveErr != nil && !errors.Is(moveErr, os.ErrNotExist) {
		return false, moveErr
	}
	if err = s.indexStorage.Unindex(ctx, id); err != nil {
		if moveErr == nil {
			err = errors.Join(err, os.Rename(quarantinePath, s.StoreDir(id)))
		}
		return false, fmt.Errorf("%w: %w", errStillIndexed, err)
	}
	if moveErr == nil {
		log.Error("damaged space store quarantined", zap.String("spaceId", id), zap.String("path", quarantinePath), zap.Error(ErrStoreEmpty))
	}
	return true, nil
}

func (s *storageService) get(ctx context.Context, id string) (container *storageContainer, err error) {
	cont, err := s.cache.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return cont.(*storageContainer), nil
}

func (s *storageService) checkStatus(ctx context.Context, spaceId string) (err error) {
	status, err := s.indexStorage.SpaceStatus(ctx, spaceId)
	if err != nil {
		return
	}
	switch status {
	case SpaceStatusOk:
		return nil
	case SpaceStatusRemove, SpaceStatusRemovePrepare:
		return ErrStatusDeleted
	case SpaceStatusArchived:
		return ErrArchived
	default:
		return fmt.Errorf("%w: %v", ErrStatusRefused, status)
	}
}

func (s *storageService) SpaceStorage(ctx context.Context, spaceId string) (spacestorage.SpaceStorage, error) {
	return s.WaitSpaceStorage(ctx, spaceId)
}

func (s *storageService) WaitSpaceStorage(ctx context.Context, id string) (spacestorage.SpaceStorage, error) {
	cont, err := s.get(ctx, id)
	if err != nil {
		return nil, err
	}
	db, err := cont.Acquire()
	if err != nil {
		return nil, err
	}
	st, err := spacestorage.New(ctx, id, db)
	if err != nil {
		log.Error("can't wait for space storage", zap.Error(err))
		cont.Release()
		return nil, err
	}
	return newNodeStorage(st, cont, s.onHashChange), nil
}

func (s *storageService) SpaceExists(id string) bool {
	if id == "" {
		return false
	}
	dbPath := filepath.Join(s.StoreDir(id), "store.db")
	if _, err := os.Stat(dbPath); err != nil {
		return false
	}
	return true
}

func (s *storageService) IndexSpace(ctx context.Context, spaceId string, setHead bool) (err error) {
	ss, err := s.SpaceStorage(ctx, spaceId)
	if err != nil {
		return
	}
	// an unreleased storage is never evicted from the cache
	defer func() {
		if cErr := ss.Close(ctx); cErr != nil {
			log.Warn("can't close indexed storage", zap.String("spaceId", spaceId), zap.Error(cErr))
		}
	}()
	state, err := ss.StateStorage().GetState(ctx)
	if err != nil {
		return
	}
	err = s.indexStorage.UpdateHash(ctx, SpaceUpdate{
		SpaceId: spaceId,
		NewHash: state.NewHash,
	})
	if err != nil {
		log.Error("can't update hash", zap.String("spaceId", spaceId), zap.Error(err))
		return
	}
	ss.(*nodeStorage).cont.setHash(state.NewHash)
	if setHead && s.onWriteHash != nil {
		s.onWriteHash(ctx, spaceId, state.NewHash)
	}
	return
}

func (s *storageService) CreateSpaceStorage(ctx context.Context, payload spacestorage.SpaceStorageCreatePayload) (spacestorage.SpaceStorage, error) {
	ctx = context.WithValue(ctx, createKeyVal, true)
	cont, err := s.get(ctx, payload.SpaceHeaderWithId.Id)
	if err != nil {
		return nil, err
	}
	db, err := cont.Acquire()
	if err != nil {
		return nil, err
	}
	st, err := spacestorage.Create(ctx, db, payload)
	if err != nil {
		log.Error("can't create space storage", zap.Error(err))
		cont.Release()
		return nil, err
	}
	return newNodeStorage(st, cont, s.onHashChange), nil
}

func (s *storageService) DiskGen() DiskGen {
	return s.diskGen
}

func (s *storageService) GetStats(ctx context.Context, id string, treeTop int) (spaceStats SpaceStats, err error) {
	storage, err := s.WaitSpaceStorage(ctx, id)
	if err != nil {
		err = fmt.Errorf("can't get space storage: %w", err)
		return
	}
	defer storage.Close(ctx)
	st, ok := storage.(NodeStorageStats)
	if !ok {
		err = ErrDoesntSupportSpaceStats
		return
	}
	res, err := st.GetSpaceStats(ctx, treeTop)
	if err != nil {
		err = fmt.Errorf("can't get space stats: %w", err)
		return
	}
	spaceStats.Storage = res
	aclStorage, err := storage.AclStorage()
	if err != nil {
		err = fmt.Errorf("can't get aclStorage storage: %w", err)
		return
	}
	identity, err := accountdata.NewRandom()
	if err != nil {
		err = fmt.Errorf("can't get random identity: %w", err)
		return
	}
	aclList, err := list.BuildAclListWithIdentity(identity, aclStorage, recordverifier.NewValidateFull())
	if err != nil {
		err = fmt.Errorf("can't build aclList: %w", err)
		return
	}
	for _, acc := range aclList.AclState().CurrentAccounts() {
		if !acc.Permissions.NoPermissions() {
			if acc.Permissions.CanWrite() {
				spaceStats.Acl.Writers++
			} else {
				spaceStats.Acl.Readers++
			}
		}
	}
	return
}

// QuarantineSpace closes the space db and moves its directory into
// <root>/.quarantine/<spaceId>-<unixnano> (dot-prefixed: invisible to
// AllSpaceIds). Used by the repairer to park a corrupted db before pulling a
// valid copy from another node; the data is preserved for the operator.
func (s *storageService) QuarantineSpace(ctx context.Context, spaceId string) (quarantinePath string, err error) {
	if err = s.ForceRemove(spaceId); err != nil {
		return
	}
	if quarantinePath, err = s.moveToQuarantine(spaceId); err != nil {
		return
	}
	if s.onDeleteStorage != nil {
		s.onDeleteStorage(ctx, spaceId)
	}
	return
}

// moveToQuarantine moves the store directory of a space aside; its db must be closed.
func (s *storageService) moveToQuarantine(spaceId string) (quarantinePath string, err error) {
	quarantineDir := filepath.Join(s.rootPath, quarantineDirName)
	if err = os.MkdirAll(quarantineDir, 0o755); err != nil {
		return
	}
	quarantinePath = filepath.Join(quarantineDir, fmt.Sprintf("%s-%d", spaceId, time.Now().UnixNano()))
	return quarantinePath, os.Rename(s.StoreDir(spaceId), quarantinePath)
}

// DeleteQuarantined is only for spaces that are really deleted. After a hand-off
// the quarantined stores stay for the operator, so DeleteSpaceStorage keeps them.
func (s *storageService) DeleteQuarantined(spaceId string) (err error) {
	quarantineDir := filepath.Join(s.rootPath, quarantineDirName)
	stores, err := os.ReadDir(quarantineDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	for _, store := range stores {
		if strings.HasPrefix(store.Name(), spaceId+"-") {
			err = errors.Join(err, os.RemoveAll(filepath.Join(quarantineDir, store.Name())))
		}
	}
	return err
}

func (s *storageService) ForceRemove(id string) (err error) {
	ctx := context.Background()
	ss, err := s.cache.Pick(ctx, id)
	if err != nil {
		return nil
	}
	anyStore := ss.(*storageContainer).db
	_, err = s.cache.Remove(ctx, id)
	anyStore.Close()
	return
}

func (s *storageService) TryLockAndDo(ctx context.Context, spaceId string, do DoFunc) (err error) {
	var called bool
	ctx = context.WithValue(ctx, doKeyVal, func() error {
		called = true
		return do()
	})
	if _, err = s.get(ctx, spaceId); err != nil {
		return
	}
	if !called {
		return ErrLocked
	}
	return nil
}

func (s *storageService) TryLockAndOpenDb(ctx context.Context, spaceId string, do DoAfterOpenFunc) (err error) {
	var called bool
	ctx = context.WithValue(ctx, doAfterOpen, func(db anystore.DB) error {
		called = true
		return do(db)
	})
	if _, err = s.get(ctx, spaceId); err != nil {
		return
	}
	if !called {
		return ErrLocked
	}
	return nil
}

func (s *storageService) DumpStorage(ctx context.Context, id string, do func(path string) error) (err error) {
	cont, err := s.get(ctx, id)
	if err != nil {
		return err
	}
	db, err := cont.Acquire()
	if err != nil {
		return err
	}
	defer cont.Release()
	tempDir, err := os.MkdirTemp("", id)
	if err != nil {
		return err
	}
	defer os.RemoveAll(tempDir)
	err = db.Backup(ctx, filepath.Join(tempDir, "store.db"))
	if err != nil {
		return
	}
	return do(tempDir)
}

// DeleteSpaceStorage deletes inside a cache load that fails: it excludes other
// loads and leaves no container with a closed db in the cache.
func (s *storageService) DeleteSpaceStorage(ctx context.Context, spaceId string, status SpaceStatus) (closed bool, err error) {
	var called bool
	deleteCtx := context.WithValue(ctx, deleteKeyVal, func() {
		called = true
		if s.onDeleteStorage != nil {
			s.onDeleteStorage(ctx, spaceId)
		}
		if err = os.RemoveAll(s.StoreDir(spaceId)); err != nil {
			return
		}
		// the data is gone: an ended ctx must not leave the space loadable
		ctx := context.WithoutCancel(ctx)
		if status == SpaceStatusMoved {
			// an archiver, a restore or the deletion log may have written another
			// status just now: it stays. Without a status the space would read as Ok
			// and be fetched again
			_, err = s.indexStorage.ReplaceStatus(ctx, spaceId, status, SpaceStatusOk, SpaceStatusUnindexed)
			return
		}
		err = s.indexStorage.SetSpaceStatus(ctx, spaceId, status, "")
	})
	for ctx.Err() == nil {
		_, getErr := s.cache.Get(deleteCtx, spaceId)
		if called {
			return true, err
		}
		if getErr == nil {
			// the db is open: close it and take the free entry
			var removed bool
			removed, getErr = s.cache.Remove(ctx, spaceId)
			closed = closed || removed
		}
		if errors.Is(getErr, ocache.ErrClosed) {
			return closed, getErr
		}
	}
	return closed, ctx.Err()
}

func (s *storageService) AllSpaceIds() (ids []string, err error) {
	var files []string
	fileInfo, err := os.ReadDir(s.rootPath)
	if err != nil {
		return files, fmt.Errorf("can't read datadir '%v': %v", s.rootPath, err)
	}
	for _, file := range fileInfo {
		if !strings.HasPrefix(file.Name(), ".") {
			files = append(files, file.Name())
		}
	}
	return files, nil
}

func (s *storageService) StoreDir(spaceId string) (path string) {
	return filepath.Join(s.rootPath, spaceId)
}

func (s *storageService) dbPath(spaceId string) string {
	return filepath.Join(s.StoreDir(spaceId), "store.db")
}

func (s *storageService) OnWriteHash(onWrite func(ctx context.Context, spaceId string, hash string)) {
	s.onWriteHash = onWrite
}

func (s *storageService) OnSpaceChange(onChange func(spaceId string)) {
	s.onSpaceChange = onChange
}

func (s *storageService) OnDeleteStorage(onDelete func(ctx context.Context, spaceId string)) {
	s.onDeleteStorage = onDelete
}

func (s *storageService) Close(ctx context.Context) (err error) {
	if s.updater == nil {
		// Init failed on the config and set nothing up; the app still closes it
		return nil
	}
	err = s.updater.Close()
	if err != nil {
		log.Error("failed to close updater", zap.Error(err))
	}
	if s.indexStorage != nil {
		return s.indexStorage.Close()
	}
	s.statService.RemoveProvider(s)
	return
}

type storageContainer struct {
	db        anystore.DB
	mx        sync.Mutex
	id        string
	debugInfo string
	// hash is the last one that went from this db to the index, if any
	hash string
	// onClosed gets the hash when the db is closed
	onClosed  func(spaceId, hash string)
	created   time.Time
	handlers  int
	isClosing bool
	closeCh   chan struct{}
}

func (s *storageService) newContainer(db anystore.DB, id string) *storageContainer {
	return &storageContainer{
		db:       db,
		id:       id,
		onClosed: s.onStoreClosed,
		created:  time.Now(),
	}
}

// onStoreClosed tells the index that the closed store has synced the hash. The cache
// still holds the space, so nobody can have opened the store again.
func (s *storageService) onStoreClosed(spaceId, hash string) {
	if isSynced, _ := isStoreSynced(s.dbPath(spaceId)); isSynced {
		s.updater.AddSynced(SpaceUpdate{SpaceId: spaceId, NewHash: hash, Updated: time.Now(), Synced: true})
	}
}

func (s *storageContainer) setHash(hash string) {
	s.mx.Lock()
	defer s.mx.Unlock()
	s.hash = hash
}

func (s *storageContainer) closeDb() (err error) {
	if err = s.db.Close(); err != nil {
		return err
	}
	s.mx.Lock()
	hash := s.hash
	s.mx.Unlock()
	if hash != "" {
		s.onClosed(s.id, hash)
	}
	return nil
}

// Close closes the db also when it is in use. Acquire fails from then on.
func (s *storageContainer) Close() (err error) {
	s.mx.Lock()
	s.isClosing = true
	ch := make(chan struct{})
	s.closeCh = ch
	s.mx.Unlock()
	defer close(ch)
	return s.closeDb()
}

func (s *storageContainer) closed() bool {
	s.mx.Lock()
	defer s.mx.Unlock()
	return s.isClosing
}

func (s *storageContainer) Acquire() (anystore.DB, error) {
	s.mx.Lock()
	if s.isClosing {
		ch := s.closeCh
		s.mx.Unlock()
		<-ch
		return nil, ErrClosed
	}
	s.handlers++
	s.mx.Unlock()
	return s.db, nil
}

func (s *storageContainer) Release() {
	s.mx.Lock()
	defer s.mx.Unlock()
	s.handlers--
}

func (s *storageContainer) TryClose(objectTTL time.Duration) (res bool, err error) {
	s.mx.Lock()
	if s.handlers > 0 {
		s.mx.Unlock()
		return false, nil
	}
	s.isClosing = true
	s.closeCh = make(chan struct{})
	ch := s.closeCh
	s.mx.Unlock()
	if err := s.closeDb(); err != nil {
		log.Warn("failed to close db", zap.Error(err))
	}
	close(ch)
	return true, nil
}
