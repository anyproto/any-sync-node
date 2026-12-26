package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anyproto/any-sync/auth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewFromFile_StorageAnyStoreSynchronous(t *testing.T) {
	for _, tc := range []struct {
		yaml string
		want string
	}{
		{yaml: "", want: ""},
		// a YAML 1.1 boolean word, still decoded as the string it is
		{yaml: "  anyStoreSynchronous: off\n", want: "off"},
		{yaml: "  anyStoreSynchronous: normal\n", want: "normal"},
	} {
		path := filepath.Join(t.TempDir(), "config.yml")
		require.NoError(t, os.WriteFile(path, []byte("storage:\n  anyStorePath: anyDb\n"+tc.yaml), 0o644))
		c, err := NewFromFile(path)
		require.NoError(t, err)
		assert.Equal(t, tc.want, c.GetStorage().AnyStoreSynchronous)
	}
}

func TestNewFromFile_SampleConfigs(t *testing.T) {
	paths, err := filepath.Glob("../etc/configs/*.yml")
	require.NoError(t, err)
	for _, path := range append(paths, "../etc/any-sync-node.yml") {
		c, err := NewFromFile(path)
		require.NoError(t, err)
		// a node that copies a sample shouldn't get stores that a power loss corrupts
		assert.NotEqual(t, "off", strings.ToLower(c.GetStorage().AnyStoreSynchronous), path)
	}
}

func TestNewFromFile_Auth(t *testing.T) {
	for _, tc := range []struct {
		name string
		yaml string
		want auth.Config
	}{
		{
			name: "omitted",
			yaml: "storage:\n  anyStorePath: anyDb\n",
			want: auth.Config{},
		},
		{
			name: "explicit",
			yaml: "auth:\n  enforced: true\n  maxReceiptPeriod: 12h\n",
			want: auth.Config{
				Enforced:         true,
				MaxReceiptPeriod: 12 * time.Hour,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yml")
			require.NoError(t, os.WriteFile(path, []byte(tc.yaml), 0o644))
			c, err := NewFromFile(path)
			require.NoError(t, err)
			assert.Equal(t, tc.want, c.GetAuth())
		})
	}
}
