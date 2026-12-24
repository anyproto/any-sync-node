package nodestorage

import (
	"fmt"
	"strings"
)

type configGetter interface {
	GetStorage() Config
}

type Config struct {
	Path         string `yaml:"path"`
	AnyStorePath string `yaml:"anyStorePath"`
	// AnyStoreSynchronous is the SQLite synchronous level of the space stores:
	// off, normal or full, in any case; empty means normal.
	//   - off: a power loss or a host crash can corrupt stores ("database disk
	//     image is malformed"), the busiest first, and the node may not notice it.
	//   - normal: the stores stay intact, but their last commits can be lost, up
	//     to a whole new space; only another copy of the space can bring them back.
	//   - full: a commit is on the disk when it returns, at the cost of a disk
	//     sync per commit.
	// SQLite's extra is not accepted: any-store runs in WAL mode, where extra
	// behaves as full. The index store keeps SQLite's default, full.
	AnyStoreSynchronous string `yaml:"anyStoreSynchronous"`
}

// defaultAnyStoreSynchronous is the space stores' synchronous level when
// AnyStoreSynchronous is empty.
const defaultAnyStoreSynchronous = "normal"

// anyStoreSynchronous returns the configured synchronous level in lower case,
// or the default when it is empty.
func (c Config) anyStoreSynchronous() (string, error) {
	if c.AnyStoreSynchronous == "" {
		return defaultAnyStoreSynchronous, nil
	}
	switch level := strings.ToLower(c.AnyStoreSynchronous); level {
	case "off", "normal", "full":
		return level, nil
	}
	return "", fmt.Errorf("storage.anyStoreSynchronous: invalid value %q, want off, normal or full", c.AnyStoreSynchronous)
}
