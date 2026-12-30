package nodestorage

import (
	"cmp"
	"errors"
	"os"
	"time"

	anystore "github.com/anyproto/any-store"
	"github.com/anyproto/any-store/anyenc"
	"github.com/anyproto/go-sqlite"
	"github.com/anyproto/go-sqlite/sqlitex"
)

// This file reads the stores that aren't open with SQLite directly, because any-store
// waits for a lock without a limit, and the start with it. It knows the tables of
// any-store v1 and the log of SQLite, and goes away when the space stores move to
// any-store v2.

// readClosedStore returns the hash that any-sync saved, "" if none yet, and whether the
// store is synced. The error is ErrStoreEmpty for a store without collections. Other
// errors prove nothing: the store can be of another version. store.db and the log stay
// as they are: a read-only connection keeps the log, but it would leave a new one next
// to a store without a log.
func readClosedStore(dbPath, spaceId string) (hash string, isSynced bool, err error) {
	if isSynced, err = isStoreSynced(dbPath); err != nil {
		return "", false, err
	}
	flags := sqlite.OpenReadOnly
	if isSynced {
		flags = sqlite.OpenReadWrite
	}
	conn, err := openClosedStore(dbPath, flags)
	if err != nil {
		return "", false, err
	}
	defer func() {
		if cErr := conn.Close(); err == nil {
			err = cErr
		}
	}()
	isEmpty, err := hasNoCollections(conn)
	if err != nil {
		return "", false, err
	}
	if isEmpty {
		return "", false, ErrStoreEmpty
	}
	// the collection and the keys of any-sync's statestorage
	hasState := false
	err = sqlitex.ExecuteTransient(conn, "SELECT data FROM _state_docs WHERE id = :id", &sqlitex.ExecOptions{
		Named: map[string]any{":id": new(anyenc.Arena).NewString(spaceId).MarshalTo(nil)},
		ResultFunc: func(stmt *sqlite.Stmt) error {
			data := make([]byte, stmt.ColumnLen(0))
			stmt.ColumnBytes(0, data)
			state, err := anyenc.Parse(data)
			if err != nil {
				return err
			}
			hash = cmp.Or(state.GetString("nh"), state.GetString("h"))
			hasState = true
			return nil
		},
	})
	if err == nil && !hasState {
		err = anystore.ErrDocNotFound
	}
	return hash, isSynced, err
}

// isStoreSynced reports whether a closed store has all of its data in store.db and on
// the disk: SQLite deletes the log only after a checkpoint that synced both. With
// synchronous=off it syncs nothing, and the kernel writes the data back a bit later.
// The log of a store that was moved away while it was open is somewhere else.
func isStoreSynced(dbPath string) (bool, error) {
	if _, err := os.Stat(dbPath); err != nil {
		return false, err
	}
	_, err := os.Stat(dbPath + "-wal")
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	return false, err
}

// isEmptyStore reports whether the db was read and has no collections. It doesn't
// change a store that has data: a read-only close leaves the log there.
func isEmptyStore(dbPath string) (empty bool, err error) {
	conn, err := openClosedStore(dbPath, sqlite.OpenReadOnly)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	return hasNoCollections(conn)
}

func openClosedStore(dbPath string, flags sqlite.OpenFlags) (conn *sqlite.Conn, err error) {
	if conn, err = sqlite.OpenConn(dbPath, flags); err != nil {
		return nil, err
	}
	// by default it would wait for a lock without a limit
	conn.SetBusyTimeout(time.Second)
	return conn, nil
}

// hasNoCollections doesn't count any-store's own tables: it makes them before it adds
// the first collection, so a power loss can leave them alone.
func hasNoCollections(conn *sqlite.Conn) (bool, error) {
	stmt, _, err := conn.PrepareTransient("SELECT count(*) FROM sqlite_master WHERE tbl_name NOT IN ('_system_collections', '_system_indexes')")
	if err != nil {
		return false, err
	}
	defer stmt.Finalize()
	others, err := sqlitex.ResultInt(stmt)
	return err == nil && others == 0, err
}
