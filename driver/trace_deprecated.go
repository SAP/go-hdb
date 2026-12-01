//go:build (!go1.28 && !go_hdb_compat_go1_28) || (go1.28 && !go1.29 && go_hdb_compat_go1_28)

package driver

import (
	"flag"
	"strconv"
	"sync/atomic"
)

func setTrace(b *atomic.Bool, s string) error {
	v, err := strconv.ParseBool(s)
	if err == nil {
		b.Store(v)
	}
	return err
}

// SetupTraceFlags registers the -hdb.protTrace and -hdb.sqlTrace flags.
//
// Deprecated: use SetProtTrace and SetSQLTrace instead.
func SetupTraceFlags() {
	flag.BoolFunc("hdb.protTrace", "enabling hdb protocol trace", func(s string) error { return setTrace(&protTrace, s) })
	flag.BoolFunc("hdb.sqlTrace", "enabling hdb sql trace", func(s string) error { return setTrace(&sqlTrace, s) })
}

func init() { SetupTraceFlags() }
