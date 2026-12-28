package nodestorage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/anyproto/any-sync/commonspace/object/accountdata"
	"github.com/anyproto/any-sync/commonspace/object/tree/objecttree"
	"github.com/anyproto/any-sync/commonspace/object/tree/treechangeproto"
	"github.com/anyproto/any-sync/commonspace/object/tree/treestorage"
	"github.com/anyproto/any-sync/commonspace/spacepayloads"
	"github.com/anyproto/any-sync/commonspace/spacestorage"
	"github.com/anyproto/any-sync/util/crypto"
	"github.com/stretchr/testify/require"
)

type testChangeBuilder struct {
}

func (t testChangeBuilder) Unmarshall(rawIdChange *treechangeproto.RawTreeChangeWithId, verify bool) (ch *objecttree.Change, err error) {
	return &objecttree.Change{IsDerived: false}, nil
}

func (t testChangeBuilder) UnmarshallReduced(rawIdChange *treechangeproto.RawTreeChangeWithId) (ch *objecttree.Change, err error) {
	panic("should not call")
}

func (t testChangeBuilder) Build(payload objecttree.BuilderContent) (ch *objecttree.Change, raw *treechangeproto.RawTreeChangeWithId, err error) {
	panic("should not call")
}

func (t testChangeBuilder) BuildRoot(payload objecttree.InitialContent) (ch *objecttree.Change, raw *treechangeproto.RawTreeChangeWithId, err error) {
	panic("should not call")
}

func (t testChangeBuilder) BuildDerivedRoot(payload objecttree.InitialDerivedContent) (ch *objecttree.Change, raw *treechangeproto.RawTreeChangeWithId, err error) {
	panic("should not call")
}

func (t testChangeBuilder) Marshall(ch *objecttree.Change) (*treechangeproto.RawTreeChangeWithId, error) {
	panic("should not call")
}

func CreateTreeStorage(t *testing.T, storage spacestorage.SpaceStorage, treeLen, changeLen int) {
	for i := 0; i < treeLen; i++ {
		raw := make([]byte, changeLen)
		payload := treestorage.TreeStorageCreatePayload{
			RootRawChange: &treechangeproto.RawTreeChangeWithId{
				Id:        fmt.Sprintf("root-%d", i),
				RawChange: raw,
			},
		}
		_, err := storage.CreateTreeStorage(context.Background(), payload)
		require.NoError(t, err)
	}
}

func GenStorage(t *testing.T, ss NodeStorage, treeLen, changeLen int) spacestorage.SpaceStorage {
	payload := NewStorageCreatePayload(t)
	store, err := ss.CreateSpaceStorage(context.Background(), payload)
	objecttree.StorageChangeBuilder = func(keys crypto.KeyStorage, rootChange *treechangeproto.RawTreeChangeWithId) objecttree.ChangeBuilder {
		return testChangeBuilder{}
	}
	require.NoError(t, err)
	CreateTreeStorage(t, store, treeLen, changeLen)
	return store
}

// CreateIndexedStorage creates a store and puts its hash into the index and the heads.
func CreateIndexedStorage(t *testing.T, ss NodeStorage, payload spacestorage.SpaceStorageCreatePayload, hash string) (spaceId string) {
	t.Helper()
	ctx := context.Background()
	store, err := ss.CreateSpaceStorage(ctx, payload)
	require.NoError(t, err)
	// a background update of the index could come after what the test does next
	store.StateStorage().SetObserver(nil)
	require.NoError(t, store.StateStorage().SetHash(ctx, hash))
	require.NoError(t, ss.IndexSpace(ctx, store.Id(), true))
	require.NoError(t, store.Close(ctx))
	return store.Id()
}

// CutPower closes a store that was never checkpointed and puts back what a
// power loss leaves of it: store.db with only its first page. It returns the
// lost log.
func CutPower(t *testing.T, ss NodeStorage, spaceId string) (log []byte) {
	t.Helper()
	dbPath := filepath.Join(ss.StoreDir(spaceId), "store.db")
	page, err := os.ReadFile(dbPath)
	require.NoError(t, err)
	require.Len(t, page, 4096, "the store is checkpointed already")
	log, err = os.ReadFile(dbPath + "-wal")
	require.NoError(t, err)
	require.NoError(t, ss.ForceRemove(spaceId))
	require.NoFileExists(t, dbPath+"-wal")
	require.NoError(t, os.WriteFile(dbPath, page, 0o644))
	return log
}

func NewStorageCreatePayload(t *testing.T) spacestorage.SpaceStorageCreatePayload {
	keys, err := accountdata.NewRandom()
	require.NoError(t, err)
	masterKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	metaKey, _, err := crypto.GenerateRandomEd25519KeyPair()
	require.NoError(t, err)
	readKey := crypto.NewAES()
	meta := []byte("account")
	payload := spacepayloads.SpaceCreatePayload{
		SigningKey:     keys.SignKey,
		SpaceType:      "space",
		ReplicationKey: 10,
		SpacePayload:   nil,
		MasterKey:      masterKey,
		ReadKey:        readKey,
		MetadataKey:    metaKey,
		Metadata:       meta,
	}
	createSpace, err := spacepayloads.StoragePayloadForSpaceCreate(payload)
	require.NoError(t, err)
	return createSpace
}
