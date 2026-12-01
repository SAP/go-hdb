//go:build !unit

package driver

import (
	"bytes"
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"testing"
	"text/template"
	"time"

	"github.com/SAP/go-hdb/driver/internal/profile"
)

// statsTemplate renders the driver Stats() summary printed at the end of the test run.
const statsTemplate = `{{define "time" -}}
{{printf "%10d" .Count}} {{printf "%12.1f" .Sum}}{{range .Buckets}}{{printf "%10d" .}}{{end -}}
{{end -}}
{{define "bounds" -}}{{range $k, $v := . -}}{{printf "%10.1f" $k}}{{end}}{{end -}}
openConnections        {{.OpenConnections}}
openTransactions       {{.OpenTransactions}}
openStatements         {{.OpenStatements}}
readBytes              {{.ReadBytes}}
writtenBytes           {{.WrittenBytes}}
sessionConnects        {{.SessionConnects}}
timeUnit               {{.TimeUnit}}
{{printf "%-12s" ""}}{{printf "%10s" "Count"}} {{printf "%12s" "Sum"}}{{template "bounds" .ReadTime.Buckets}}
{{printf "%-12s" "readTime"}}{{template "time" .ReadTime}}
{{printf "%-12s" "writeTime"}}{{template "time" .WriteTime}}
{{printf "%-12s" "authTime"}}{{template "time" .AuthTime}}
sqlTimes:
{{range $k, $v := .SQLTimes -}}
{{printf "  %-10s" $k}}{{template "time" $v}}
{{end}}
`

const (
	envDSN                = "GOHDBDSN"
	testGoHDBSchemaPrefix = "goHdbTest_"
)

var MT = MainTest{}

type MainTest struct {
	ctr     *Connector
	db      *sql.DB
	version *Version
}

// Connector returns the default Test Connector with the relevant test attributes set.
func (mt *MainTest) Connector() *Connector { return mt.ctr }

// DB returns the default test database with the relevant test attributes set.
func (mt *MainTest) DB() *sql.DB { return mt.db }

// Version returns the database version of the test database.
func (mt *MainTest) Version() *Version { return mt.version }

type dropKind int

func (dk dropKind) String() string {
	if dk < 0 || dk > dkSchemas {
		return fmt.Sprintf("%d: invalid drop kind", dk)
	}
	return fmt.Sprintf("%d: %s", dk, dropKindStr[dk])
}

const (
	dkNone dropKind = iota
	dkSchema
	dkSchemas
)

var dropKindStr = []string{
	"don't drop schema",
	"drop schema if test ran successfully",
	"drop all existing test schemas if test ran successfully (must not run while other tests are active)",
}

func (mt *MainTest) run(m *testing.M, schema string, dk dropKind) (int, error) {
	dsnStr, ok := os.LookupEnv(envDSN)
	if !ok {
		return 0, fmt.Errorf("environment variable %s not set", envDSN)
	}

	cfg, err := ParseDSNConfig(dsnStr)
	if err != nil {
		return 0, err
	}
	setupCtr, err := NewConfigConnector(cfg)
	if err != nil {
		return 0, err
	}

	db := sql.OpenDB(setupCtr) // use own db as 'drop schema' sometimes doesn't work for connections where the same schema is set
	defer db.Close()
	mt.version, err = mt.detectVersion(db)
	if err != nil {
		return 0, err
	}
	if err := mt.setup(db, schema); err != nil {
		return 0, err
	}

	// init default DB and default connector from the same parsed config:
	// the schema exists only after setup, so it cannot be part of the
	// initial configuration.
	cfg.DefaultSchema = schema         // important: set test schema! but after create schema
	cfg.PingInterval = 1 * time.Second // turn on connection validity check while resetting
	if mt.ctr, err = NewConfigConnector(cfg); err != nil {
		return 0, err
	}
	mt.db = sql.OpenDB(mt.ctr)
	defer mt.db.Close()
	mt.db.SetMaxIdleConns(25) // let's keep some more connections in the pool

	exitCode := m.Run()

	mt.db.Close() // close before teardown, so that schema can be dropped.

	if exitCode != 0 {
		dk = dkNone // do not drop schema in case of test execution error
	}
	if err := mt.teardown(db, schema, dk); err != nil {
		return exitCode, err
	}

	db.Close() // close before printing stats

	t := template.Must(template.New("stats").Parse(statsTemplate))
	b := new(bytes.Buffer)
	if err := t.Execute(b, stdHdbDriver.Stats()); err != nil {
		return exitCode, err
	}
	log.Printf("\n%s", b.String())

	return exitCode, nil
}

func (mt *MainTest) setup(db *sql.DB, schema string) error {
	return mt.createSchema(db, schema)
}

func (mt *MainTest) teardown(db *sql.DB, schema string, dk dropKind) error {
	numTables, err := mt.queryNumTablesInSchema(db, schema)
	if err != nil {
		return err
	}
	numProcs, err := mt.queryNumProcsInSchema(db, schema)
	if err != nil {
		return err
	}
	log.Printf("schema %s - #tables created: %d #procedures created: %d", schema, numTables, numProcs)

	switch dk {
	case dkNone:
		// nothing to do
	case dkSchema:
		if err := mt.dropSchema(db, schema); err != nil {
			return err
		}
		log.Printf("dropped schema %s", schema)
	case dkSchemas:
		schemas, err := mt.querySchemasPrefix(db, testGoHDBSchemaPrefix)
		if err != nil {
			return err
		}
		for _, schema := range schemas {
			if err := mt.dropSchema(db, schema); err != nil {
				return err
			}
			log.Printf("dropped schema %s", schema)
		}
		log.Printf("number of dropped schemas: %d", len(schemas))
	}
	return nil
}
func (mt *MainTest) detectVersion(db *sql.DB) (*Version, error) {
	conn, err := db.Conn(context.Background())
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	var version *Version
	if err := conn.Raw(func(driverConn any) error {
		version = driverConn.(Conn).HDBVersion()
		return nil
	}); err != nil {
		return nil, err
	}
	return version, nil
}

func (mt *MainTest) createSchema(db *sql.DB, schema string) error {
	_, err := db.ExecContext(context.Background(), "create schema "+strconv.Quote(schema))
	return err
}

func (mt *MainTest) dropSchema(db *sql.DB, schema string) error {
	_, err := db.ExecContext(context.Background(), fmt.Sprintf("drop schema %s cascade", strconv.Quote(schema)))
	return err
}

func (mt *MainTest) queryNumTablesInSchema(db *sql.DB, schema string) (int, error) {
	numTables := 0
	if err := db.QueryRowContext(context.Background(), "select count(*) from sys.tables where schema_name = ?", schema).Scan(&numTables); err != nil {
		return 0, err
	}
	return numTables, nil
}

func (mt *MainTest) queryNumProcsInSchema(db *sql.DB, schema string) (int, error) {
	numProcs := 0
	if err := db.QueryRowContext(context.Background(), "select count(*) from sys.procedures where schema_name = ?", schema).Scan(&numProcs); err != nil {
		return 0, err
	}
	return numProcs, nil
}

func (mt *MainTest) querySchemasPrefix(db *sql.DB, prefix string) ([]string, error) {
	names := make([]string, 0)

	rows, err := db.QueryContext(context.Background(), "select schema_name from sys.schemas where schema_name like ?", prefix+"_%")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var name string
	for rows.Next() {
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return names, nil
}

const (
	cpuProfileName = "test.cpuprofile"
	memProfileName = "test.memprofile"
)

func TestMain(m *testing.M) {
	log.SetFlags(log.Ldate | log.Ltime | log.Lshortfile)

	schema := flag.String("schema", string(RandomIdentifier(testGoHDBSchemaPrefix)), "database schema")
	dk := dkSchema
	flag.Func("drop", fmt.Sprintf("%s %s %s (default %d)", dkNone, dkSchema, dkSchemas, dkSchema), func(s string) error {
		i, err := strconv.Atoi(s)
		if err != nil {
			return err
		}
		if i < 0 || i > int(dkSchemas) {
			return fmt.Errorf("invalid dropKind %d", i)
		}
		dk = dropKind(i)
		return nil
	})
	flag.BoolFunc("protTrace", "enabling hdb protocol trace", func(s string) error {
		v, err := strconv.ParseBool(s)
		if err == nil {
			SetProtTrace(v)
		}
		return err
	})
	flag.BoolFunc("sqlTrace", "enabling hdb sql trace", func(s string) error {
		v, err := strconv.ParseBool(s)
		if err == nil {
			SetSQLTrace(v)
		}
		return err
	})

	if !flag.Parsed() {
		flag.Parse()
	}

	flag.Visit(func(f *flag.Flag) {
		if f.Name == cpuProfileName || f.Name == memProfileName {
			profile.Active = true
		}
	})

	exitCode, err := MT.run(m, *schema, dk)
	if err != nil {
		log.Fatal(err)
	}

	// detect go routine leaks (Go-version dependent implementation).
	detectGoroutineLeaks()

	os.Exit(exitCode)
}
