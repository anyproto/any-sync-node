package nodestorage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"slices"
	"sync"
	"time"

	anystore "github.com/anyproto/any-store"
	"github.com/anyproto/any-store/anyenc"
	"github.com/anyproto/any-store/query"
	"go.uber.org/zap"
)

type SpaceStatus int

type SpaceStatusEntry struct {
	SpaceId string
	Status  SpaceStatus
	// Unindexed: the entry has no status, which reads as Ok, for example after
	// Unindex. NewHash is empty then, because the last hash says nothing about a
	// store that is there now.
	Unindexed               bool
	Error                   string
	NewHash                 string
	LastAccess              time.Time
	ArchiveSizeCompressed   int64
	ArchiveSizeUncompressed int64
}

const (
	SpaceStatusOk SpaceStatus = iota
	SpaceStatusRemove
	SpaceStatusRemovePrepare
	SpaceStatusArchived
	SpaceStatusError
	SpaceStatusNotResponsible
	// SpaceStatusMoved: the space was handed off to the current owners during
	// resharding and its local data (db and/or archive object) was deleted.
	SpaceStatusMoved
)

// SpaceStatusUnindexed stands for an entry without a status, or no entry, in the
// from of ReplaceStatus. It's never stored, and SpaceStatus reads it as Ok.
const SpaceStatusUnindexed SpaceStatus = -1

var (
	ErrUnknownSpaceId  = errors.New("unknown space id")
	ErrNoDeletionLogId = errors.New("no last record id")
)

const (
	IndexStorageName = ".index"
	spaceCollName    = "space"
	settingsCollName = "settings"
	newHashKey       = "nh"
	// oldHashKey is the legacy diff hash key: never written, deleted on update
	oldHashKey                 = "oh"
	statusKey                  = "s"
	lastAccessKey              = "la"
	valueKey                   = "v"
	archiveSizeCompressedKey   = "asc"
	archiveSizeUncompressedKey = "asu"
	errorKey                   = "err"
	// unsyncedKey marks a hash that a power loss can still take from the store: the
	// index syncs each commit and a store doesn't. Each hash comes with the mark, and
	// SpaceUpdate.Synced removes it.
	unsyncedKey = "us"

	lastDeletionIdKey = "lastDeletionId"
)

type IndexStorage interface {
	UpdateHash(ctx context.Context, updates ...SpaceUpdate) (err error)
	ReadHashes(ctx context.Context, iterFunc func(update SpaceUpdate) (bool, error)) (err error)
	ReadSpacesByStatus(ctx context.Context, status SpaceStatus, iterFunc func(spaceId string) (bool, error)) (err error)
	SetSpaceStatus(ctx context.Context, spaceId string, status SpaceStatus, recId string) (err error)
	// ReplaceStatus sets the status to, if the current one is among from. Otherwise
	// it changes nothing and returns false. An entry without a status doesn't count
	// as Ok here: it matches SpaceStatusUnindexed.
	ReplaceStatus(ctx context.Context, spaceId string, to SpaceStatus, from ...SpaceStatus) (ok bool, err error)
	SpaceStatus(ctx context.Context, spaceId string) (status SpaceStatus, err error)
	SpaceStatusEntry(ctx context.Context, spaceId string) (entry SpaceStatusEntry, err error)
	MarkArchived(ctx context.Context, spaceId string, compressedSize, uncompressedSize int64) (err error)
	DeleteSpaceEntry(ctx context.Context, spaceId string) (err error)
	Unindex(ctx context.Context, spaceId string) (err error)
	MarkArchivedRemote(ctx context.Context, spaceId, hash string, compressedSize, uncompressedSize int64) (err error)
	MarkError(ctx context.Context, spaceId string, errString string) (err error)
	DeletionLogId(ctx context.Context) (id string, err error)
	SetDeletionLogId(ctx context.Context, id string) (err error)
	FindOldestInactiveSpace(ctx context.Context, olderThan time.Duration, skip int) (spaceId string, err error)
	RecentSpaces(ctx context.Context, window time.Duration, limit uint) (spaceIds []string, err error)

	UpdateLastAccess(ctx context.Context, spaceId string) (err error)
	Close() (err error)
}

type indexStorage struct {
	db              anystore.DB
	settingsColl    anystore.Collection
	spaceColl       anystore.Collection
	arenaPool       *anyenc.ArenaPool
	lastAccessCache *sync.Map
}

func (d *indexStorage) UpdateHash(ctx context.Context, updates ...SpaceUpdate) (err error) {
	tx, err := d.db.WriteTx(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	ctx = tx.Context()

	for _, update := range updates {
		_, err = d.spaceColl.UpsertId(ctx, update.SpaceId, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (result *anyenc.Value, modified bool, err error) {
			if update.Synced {
				// a later hash isn't synced yet
				if !v.GetBool(unsyncedKey) || v.GetString(newHashKey) != update.NewHash {
					return v, false, nil
				}
				v.Del(unsyncedKey)
				return v, true, nil
			}
			if update.Updated.IsZero() {
				update.Updated = time.Now()
			}
			v.Set(newHashKey, a.NewString(update.NewHash))
			v.Set(unsyncedKey, a.NewTrue())
			v.Del(oldHashKey)
			v.Set(lastAccessKey, a.NewNumberFloat64(float64(update.Updated.Unix())))
			if v.Get(statusKey) == nil {
				v.Set(statusKey, a.NewNumberInt(int(SpaceStatusOk)))
			}
			d.lastAccessCache.Store(update.SpaceId, update.Updated)
			return v, true, nil
		}))
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

var _a = &anyenc.Arena{}

var filterStatusHashOk = query.Key{
	Path:   []string{statusKey},
	Filter: query.NewInValue(_a.NewNumberInt(int(SpaceStatusOk)), _a.NewNumberInt(int(SpaceStatusArchived))),
}

func (d *indexStorage) ReadHashes(ctx context.Context, iterFunc func(update SpaceUpdate) (bool, error)) (err error) {
	iter, err := d.spaceColl.Find(filterStatusHashOk).Sort("id").Iter(ctx)
	if err != nil {
		return
	}
	defer iter.Close()
	for iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			return err
		}
		cont, err := iterFunc(SpaceUpdate{
			SpaceId: doc.Value().GetString("id"),
			NewHash: doc.Value().GetString(newHashKey),
			Updated: time.Unix(int64(doc.Value().GetInt(lastAccessKey)), 0),
			// an archived space has no store that could lose it
			Synced: !doc.Value().GetBool(unsyncedKey) || doc.Value().GetInt(statusKey) != int(SpaceStatusOk),
		})
		if err != nil || !cont {
			return err
		}
	}
	return iter.Err()
}

func (d *indexStorage) ReadSpacesByStatus(ctx context.Context, status SpaceStatus, iterFunc func(spaceId string) (bool, error)) (err error) {
	filter := query.Key{
		Path:   []string{statusKey},
		Filter: query.NewComp(query.CompOpEq, int(status)),
	}
	iter, err := d.spaceColl.Find(filter).Sort("id").Iter(ctx)
	if err != nil {
		return
	}
	defer iter.Close()
	for iter.Next() {
		doc, err := iter.Doc()
		if err != nil {
			return err
		}
		cont, err := iterFunc(doc.Value().GetString("id"))
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

func (d *indexStorage) SpaceStatus(ctx context.Context, spaceId string) (status SpaceStatus, err error) {
	doc, err := d.spaceColl.FindId(ctx, spaceId)
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return SpaceStatusOk, nil
		} else {
			err = fmt.Errorf("find id: %w", err)
			return
		}
	}
	return SpaceStatus(doc.Value().GetInt(statusKey)), nil
}

func (d *indexStorage) SpaceStatusEntry(ctx context.Context, spaceId string) (entry SpaceStatusEntry, err error) {
	doc, err := d.spaceColl.FindId(ctx, spaceId)
	if err != nil {
		return entry, err
	}
	v := doc.Value()
	entry = SpaceStatusEntry{
		SpaceId:                 spaceId,
		Status:                  SpaceStatus(v.GetInt(statusKey)),
		Unindexed:               v.Get(statusKey) == nil,
		Error:                   v.GetString(errorKey),
		NewHash:                 v.GetString(newHashKey),
		LastAccess:              time.Unix(int64(v.GetInt(lastAccessKey)), 0),
		ArchiveSizeCompressed:   int64(v.GetInt(archiveSizeCompressedKey)),
		ArchiveSizeUncompressed: int64(v.GetInt(archiveSizeUncompressedKey)),
	}
	if entry.Unindexed {
		entry.NewHash = ""
	}
	return entry, nil
}

func (d *indexStorage) SetSpaceStatus(ctx context.Context, spaceId string, status SpaceStatus, recId string) (err error) {
	tx, err := d.db.WriteTx(ctx)
	if err != nil {
		return
	}
	defer func() {
		_ = tx.Rollback()
	}()
	ctx = tx.Context()

	_, err = d.spaceColl.UpsertId(ctx, spaceId, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (result *anyenc.Value, modified bool, err error) {
		v.Set(statusKey, a.NewNumberInt(int(status)))
		v.Set(lastAccessKey, a.NewNumberInt(int(time.Now().Unix())))
		if status == SpaceStatusRemove {
			v.Del(oldHashKey)
			v.Set(newHashKey, a.NewNull())
		}
		return v, true, nil
	}))
	if err != nil {
		return
	}
	if recId == "" {
		return tx.Commit()
	}
	_, err = d.settingsColl.UpsertId(ctx, lastDeletionIdKey, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (result *anyenc.Value, modified bool, err error) {
		prevKey := v.GetString(valueKey)
		if prevKey < recId {
			v.Set(valueKey, a.NewString(recId))
			return v, true, nil
		}
		return v, false, nil
	}))
	if err != nil {
		return
	}
	return tx.Commit()
}

// ReplaceStatus reads and writes in one transaction, so a status that is written
// meanwhile isn't lost.
func (d *indexStorage) ReplaceStatus(ctx context.Context, spaceId string, to SpaceStatus, from ...SpaceStatus) (ok bool, err error) {
	res, err := d.spaceColl.UpsertId(ctx, spaceId, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (result *anyenc.Value, modified bool, err error) {
		status := SpaceStatusUnindexed
		if v.Get(statusKey) != nil {
			status = SpaceStatus(v.GetInt(statusKey))
		}
		if !slices.Contains(from, status) {
			return v, false, nil
		}
		v.Set(statusKey, a.NewNumberInt(int(to)))
		v.Set(lastAccessKey, a.NewNumberInt(int(time.Now().Unix())))
		return v, true, nil
	}))
	return res.Modified > 0, err
}

// DeleteSpaceEntry removes the index entry entirely (unlike the deletion flow
// it leaves no tombstone). Used to garbage-collect entries of spaces that
// never durably existed anywhere, e.g. leftovers of an uncommitted space push.
// It fails for any status but Ok, for example when the space is being deleted.
func (d *indexStorage) DeleteSpaceEntry(ctx context.Context, spaceId string) (err error) {
	tx, err := d.db.WriteTx(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = tx.Rollback()
	}()
	ctx = tx.Context()

	status, err := d.SpaceStatus(ctx, spaceId)
	if err != nil {
		return err
	}
	if status != SpaceStatusOk {
		return fmt.Errorf("space status is %d", status)
	}
	if err = d.spaceColl.DeleteId(ctx, spaceId); err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return nil
		}
		return err
	}
	d.lastAccessCache.Delete(spaceId)
	return tx.Commit()
}

// Unindex makes a space count as unknown, because its store is lost: ReadHashes
// skips an entry without a status, until UpdateHash or SetSpaceStatus sets one.
// The entry stays: it keeps the space's archive object from the sweeper, and its
// hash tells the repairer that the space did exist. It fails for any status but
// Ok, for example when the space is being deleted.
func (d *indexStorage) Unindex(ctx context.Context, spaceId string) (err error) {
	_, err = d.spaceColl.UpdateId(ctx, spaceId, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (result *anyenc.Value, modified bool, err error) {
		if status := SpaceStatus(v.GetInt(statusKey)); status != SpaceStatusOk {
			return v, false, fmt.Errorf("space status is %d", status)
		}
		v.Del(statusKey)
		return v, true, nil
	}))
	if errors.Is(err, anystore.ErrDocNotFound) {
		return nil
	}
	return err
}

func (d *indexStorage) MarkError(ctx context.Context, spaceId string, errString string) (err error) {
	_, err = d.spaceColl.UpdateId(ctx, spaceId, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (result *anyenc.Value, modified bool, err error) {
		v.Set(statusKey, a.NewNumberInt(int(SpaceStatusError)))
		v.Set(errorKey, a.NewString(errString))
		return v, true, nil
	}))
	return err
}

func (d *indexStorage) MarkArchived(ctx context.Context, spaceId string, compressedSize, uncompressedSize int64) (err error) {
	_, err = d.spaceColl.UpdateId(ctx, spaceId, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (result *anyenc.Value, modified bool, err error) {
		v.Set(archiveSizeCompressedKey, a.NewNumberInt(int(compressedSize)))
		v.Set(archiveSizeUncompressedKey, a.NewNumberInt(int(uncompressedSize)))
		v.Set(statusKey, a.NewNumberInt(int(SpaceStatusArchived)))
		return v, true, nil
	}))
	return err
}

// MarkArchivedRemote registers a space adopted from another node as archived:
// unlike MarkArchived the space has never been opened locally, so the heads
// hash comes from the sender and the index entry may not exist yet.
func (d *indexStorage) MarkArchivedRemote(ctx context.Context, spaceId, hash string, compressedSize, uncompressedSize int64) (err error) {
	_, err = d.spaceColl.UpsertId(ctx, spaceId, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (result *anyenc.Value, modified bool, err error) {
		v.Set(newHashKey, a.NewString(hash))
		v.Set(lastAccessKey, a.NewNumberInt(int(time.Now().Unix())))
		v.Set(archiveSizeCompressedKey, a.NewNumberInt(int(compressedSize)))
		v.Set(archiveSizeUncompressedKey, a.NewNumberInt(int(uncompressedSize)))
		v.Set(statusKey, a.NewNumberInt(int(SpaceStatusArchived)))
		return v, true, nil
	}))
	if err != nil {
		return err
	}
	d.lastAccessCache.Store(spaceId, time.Now())
	return nil
}

func (d *indexStorage) DeletionLogId(ctx context.Context) (id string, err error) {
	doc, err := d.settingsColl.FindId(ctx, lastDeletionIdKey)
	if err != nil {
		if errors.Is(err, anystore.ErrDocNotFound) {
			return "", ErrNoDeletionLogId
		}
		return "", err
	}
	return doc.Value().GetString(valueKey), nil
}

func (d *indexStorage) SetDeletionLogId(ctx context.Context, id string) (err error) {
	_, err = d.settingsColl.UpsertId(ctx, lastDeletionIdKey, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (result *anyenc.Value, modified bool, err error) {
		prevKey := v.GetString(valueKey)
		if prevKey < id {
			v.Set(valueKey, a.NewString(id))
			return v, true, nil
		}
		return v, false, nil
	}))
	return
}

func (d *indexStorage) UpdateLastAccess(ctx context.Context, spaceId string) (err error) {
	now := time.Now()
	if val, ok := d.lastAccessCache.Load(spaceId); ok {
		if val.(time.Time).Add(time.Minute * 5).After(now) {
			return nil
		}
	}
	_, err = d.spaceColl.UpsertId(ctx, spaceId, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (result *anyenc.Value, modified bool, err error) {
		v.Set(lastAccessKey, a.NewNumberFloat64(float64(now.Unix())))
		return v, true, nil
	}))
	if err != nil {
		return err
	}
	d.lastAccessCache.Store(spaceId, now)
	return nil
}

func (d *indexStorage) FindOldestInactiveSpace(ctx context.Context, olderThan time.Duration, skip int) (spaceId string, err error) {
	// cutoff: lastAccess must be strictly earlier than now - olderThan
	cutoffUnix := time.Now().Add(-olderThan).Unix()

	a := d.arenaPool.Get()
	defer d.arenaPool.Put(a)

	// status == Ok AND lastAccess < cutoff
	filter := query.And{
		query.Key{
			Path:   []string{statusKey},
			Filter: query.NewCompValue(query.CompOpEq, a.NewNumberInt(int(SpaceStatusOk))),
		},
		query.Key{
			Path:   []string{lastAccessKey},
			Filter: query.NewCompValue(query.CompOpLt, a.NewNumberFloat64(float64(cutoffUnix))),
		},
	}

	iter, err := d.spaceColl.Find(filter).Sort(lastAccessKey).Offset(uint(skip)).Iter(ctx) // ASC by lastAccess
	if err != nil {
		return "", err
	}
	defer func() {
		_ = iter.Close()
	}()

	if !iter.Next() {
		return "", anystore.ErrDocNotFound
	}

	doc, err := iter.Doc()
	if err != nil {
		return "", err
	}

	spaceId = doc.Value().GetString("id")

	return spaceId, nil
}

// RecentSpaces returns the spaces with the status Ok that were used within window
// of the latest use in the index, the latest first and at most limit. At start
// that is shortly before the node stopped. It reads only the entries of these
// spaces.
func (d *indexStorage) RecentSpaces(ctx context.Context, window time.Duration, limit uint) (spaceIds []string, err error) {
	iter, err := d.latestSpaces(limit).Iter(ctx)
	if err != nil {
		return nil, err
	}
	defer iter.Close()
	var cutoff int
	for iter.Next() {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		doc, err := iter.Doc()
		if err != nil {
			return nil, err
		}
		lastAccess := doc.Value().GetInt(lastAccessKey)
		if len(spaceIds) == 0 {
			cutoff = lastAccess - int(window.Seconds())
		}
		if lastAccess < cutoff {
			break
		}
		spaceIds = append(spaceIds, doc.Value().GetString("id"))
	}
	return spaceIds, iter.Err()
}

func (d *indexStorage) latestSpaces(limit uint) anystore.Query {
	return d.spaceColl.Find(query.Key{
		Path:   []string{statusKey},
		Filter: query.NewComp(query.CompOpEq, int(SpaceStatusOk)),
	}).Sort("-" + lastAccessKey).Limit(limit)
}

func (d *indexStorage) Close() (err error) {
	return d.db.Close()
}

func OpenIndexStorage(ctx context.Context, rootPath string) (ds IndexStorage, err error) {
	log.Debug("deletion storage opening")
	dbPath := path.Join(rootPath, IndexStorageName)
	err = os.MkdirAll(dbPath, 0755)
	if err != nil {
		return
	}
	dbPath = path.Join(dbPath, "store.db")
	db, err := anystore.Open(ctx, dbPath, nil)
	if err != nil {
		return
	}

	if err = migrateToSingleCollection(ctx, db); err != nil {
		return
	}

	spaceColl, err := db.Collection(ctx, spaceCollName)
	if err != nil {
		return
	}
	settingsColl, err := db.Collection(ctx, settingsCollName)
	if err != nil {
		return
	}

	if err = spaceColl.EnsureIndex(ctx, anystore.IndexInfo{
		Fields: []string{statusKey, lastAccessKey},
	}); err != nil {
		return
	}

	ds = &indexStorage{
		db:              db,
		settingsColl:    settingsColl,
		spaceColl:       spaceColl,
		arenaPool:       &anyenc.ArenaPool{},
		lastAccessCache: &sync.Map{},
	}
	return
}

func migrateToSingleCollection(ctx context.Context, db anystore.DB) (err error) {
	// old names
	const (
		delCollName  = "deletionIndex"
		hashCollName = "hashesIndex"
		recordIdKey  = "r"
	)

	statusColl, err := db.OpenCollection(ctx, delCollName)
	if err != nil {
		if errors.Is(err, anystore.ErrCollectionNotFound) {
			// already migrated
			return nil
		}
		return
	}
	hashesColl, err := db.Collection(ctx, hashCollName)
	if err != nil {
		return
	}

	settingsColl, err := db.Collection(ctx, settingsCollName)
	if err != nil {
		return
	}

	tx, err := db.WriteTx(ctx)
	if err != nil {
		return
	}
	defer func() { _ = tx.Rollback() }()
	ctx = tx.Context()

	statusCount, err := statusColl.Count(ctx)
	if err != nil {
		return
	}

	var (
		maxDeletionLogId string
		nowUnix          = time.Now().Unix()
	)

	log.Info("migrating index to single collection: set statuses...", zap.Int("count", statusCount))
	err = func() (err error) {
		st := time.Now()
		iter, err := statusColl.Find(nil).Iter(ctx)
		if err != nil {
			return
		}
		defer func() { _ = iter.Close() }()

		for iter.Next() {
			doc, err := iter.Doc()
			if err != nil {
				return err
			}

			delLogId := doc.Value().GetString(recordIdKey)
			if delLogId > maxDeletionLogId {
				maxDeletionLogId = delLogId
			}
			status := SpaceStatus(doc.Value().GetInt(statusKey))
			_, err = hashesColl.UpsertId(
				ctx,
				doc.Value().GetString("id"),
				query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (result *anyenc.Value, modified bool, err error) {
					v.Set(statusKey, a.NewNumberInt(int(status)))
					if status == SpaceStatusRemove {
						v.Del(oldHashKey)
						v.Del(newHashKey)
					}
					return v, true, nil
				}))
			if err != nil {
				return err
			}
		}
		log.Info("migrating index to single collection: set statuses done", zap.Duration("dur", time.Since(st)))
		return
	}()
	if err != nil {
		return
	}

	hashesCount, err := hashesColl.Count(ctx)
	if err != nil {
		return
	}

	log.Info("migrating index to single collection: set last access time...", zap.Int("count", hashesCount))
	st := time.Now()
	_, err = hashesColl.Find(nil).Update(ctx, query.ModifyFunc(func(a *anyenc.Arena, v *anyenc.Value) (result *anyenc.Value, modified bool, err error) {
		status := SpaceStatus(v.GetInt(statusKey))
		v.Set(statusKey, a.NewNumberInt(int(status)))
		v.Set(lastAccessKey, a.NewNumberInt(int(nowUnix)))
		return v, true, nil
	}))
	if err != nil {
		return
	}
	log.Info("migrating index to single collection: set last access time done", zap.Duration("dur", time.Since(st)))

	a := &anyenc.Arena{}
	lastIdObj := a.NewObject()
	lastIdObj.Set("id", a.NewString(lastDeletionIdKey))
	lastIdObj.Set(valueKey, a.NewString(maxDeletionLogId))
	if err = settingsColl.UpsertOne(ctx, lastIdObj); err != nil {
		return
	}

	st = time.Now()
	log.Info("migrating index to single collection: rename, drop statuses and commit...")
	defer func() {
		log.Info("migrating index to single collection: rename, drop statuses and commit done", zap.Duration("dur", time.Since(st)), zap.Error(err))
	}()
	if err = hashesColl.Rename(ctx, spaceCollName); err != nil {
		return
	}

	if err = statusColl.Drop(ctx); err != nil {
		return
	}

	return tx.Commit()
}
