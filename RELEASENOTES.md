Release Notes
=============

## v1.24.0

### New features

- New `ConnectorConfig.AllowSCRAMSHA256` (default `false`); see the
  incompatible change below.
- Added [security notes](docs/SECURITY.md) documenting the threat model and
  the analysis of commonly raised concerns.

### Incompatible changes

- SCRAMSHA256 authentication is no longer offered by default; SCRAMPBKDF2SHA256
  is offered. Set `ConnectorConfig.AllowSCRAMSHA256` for servers or users
  supporting only SCRAMSHA256, otherwise authentication fails.

### Changes

- Fixed user switch (`WithUserSwitch`): user names with characters not
  permitted in HANA user names are rejected, double quotes in passwords are
  escaped.
- Fixed `Decompose` decimal arguments with an exponent outside the HANA
  decimal range; they are rejected with `ErrDecimalOutOfRange`.
- Fixed repeated lob data on a lob read reply without lob data.
- Corrupt protocol data consistently fails fast with a `corrupt frame:` panic.
- The `liblz4` compressor returns an error for empty or oversized buffers.
- The cached tenant database redirect is dropped on any failed connection.
- The protocol sniffer decodes sessions with negotiated compression in
  `liblz4` builds.
- Updated dependencies.

## v1.23.0

### Minor revisions

#### v1.23.4

- updated dependencies

#### v1.23.3

- updated Go toolchain to go1.27.5 / go1.26.12
- updated GitHub Actions workflows and Dependabot configuration

#### v1.23.2

- deprecated the `-hdb.protTrace` / `-hdb.sqlTrace` flags via the
  `go_hdb_compat_go1_28` bundle (still active); use `SetProtTrace` /
  `SetSQLTrace` instead ([#199](https://github.com/SAP/go-hdb/issues/199))

#### v1.23.1

- fixed the swapped `MtReadLob` / `MtWriteLob` constant names to match the wire
  message types defined in the SAP HANA SQL Command Network Protocol Reference;
  the numeric values are unchanged, so there is no behavior change
  ([#197](https://github.com/SAP/go-hdb/issues/197))
- added Kerberos (GSS-API) to the README authentication feature list

### New features

- Kerberos authentication via GSS-API. Set `ConnectorConfig.GSS` to a function
  returning a `gss.Initiator` and enable the `AuthGSS` method flag; the driver
  performs the HANA Kerberos handshake and the server maps the client principal
  to a database user (no username or password). The `gss` subpackage defines the
  `Initiator` interface — the application supplies the implementation wrapping
  its platform's GSS library, keeping the default build free of cgo and
  third-party dependencies. A reference implementation for Linux over the system
  `libgssapi_krb5` is included behind the `gssapi` build tag (`gss.NewInitiator`)
  for testing and as a known-correct example. See `driver/gss` and `tests/gss`.
  Kerberos/GSS-API support was requested in
  [#194](https://github.com/SAP/go-hdb/issues/194); this implementation is
  independent of that contribution.

### Tests

- Reworked the integration test rigs to run self-contained on Docker or Podman
  (a `runner` container builds and runs the test, so the host needs only a
  container engine). Fixed the LDAP rig for the current `osixia/openldap` image
  (bootstrap env, memberof overlay, listener port) and added a shared
  `tests/README.md` describing the common setup. The GSS rig (`tests/gss`) is
  new.

## v1.22.0

### Minor revisions

#### v1.22.2

- `ConnectorConfig.AuthMethods` restricts which authentication methods the
  driver offers to the server, as a bitset of the new `AuthBasic`, `AuthLDAP`,
  `AuthX509` and `AuthJWT` flags; the offered set is their intersection with the
  methods for which credentials are present. The zero value offers all methods,
  so existing configurations are unaffected. Kerberos (GSS-API) authentication
  is planned for a later release.

#### v1.22.1

- fixed the LDAP integration test to opt in to LDAP over unverified TLS via
  `ConnectorConfig.AllowLDAPWithoutVerifiedTLS`; the driver only offers LDAP
  authentication over verified TLS unless this is set

### New features

- A [deprecation and removal policy](docs/DEPRECATIONS.md) aligned with the Go
  release cycle: go-hdb supports the current and previous Go release. Each
  deprecation bundle is guarded by a `go_hdb_compat_go1_NN` build tag whose
  lifecycle flips with the Go release — compiled by default with an opt-out
  self-check, then opt-in, then removed. Build with
  `-tags go_hdb_compat_go1_28` to check whether your code still uses anything
  slated for removal. The current deprecated surface is listed in the generated
  [docs/DEPRECATED.md](docs/DEPRECATED.md).

### Deprecations

Nothing is removed in this release. The following are placed on the compat
scheme (default-on through Go 1.27, opt-in on Go 1.28, removed on Go 1.29):

- The deprecated connector surface, the `ScanLob*` helpers, and `Unregister`.
- `NullBytes`. `[]byte` is already null-aware — `database/sql` represents a SQL
  NULL as a nil `[]byte` — so the wrapper adds nothing. Scan into a plain
  `[]byte` (nil on NULL) or use `sql.Null[[]byte]`.

### Incompatible changes

- The scan type reported by `Rows.ColumnTypes()` for a nullable BYTES column is
  now `[]byte` instead of `driver.NullBytes`. Scanning is unaffected (a nullable
  BYTES column always scanned into a plain `[]byte`, nil on NULL); only the
  reflected `ColumnType.ScanType()` value changed.

### Changes

- updated dependencies

## v1.21.0

### Minor revisions

#### v1.21.1

- updated Go toolchain to go1.27.4 / go1.26.11
- updated dependencies
- extended `ConnectorConfig` documentation
- documented LOB scanning (destinations, nullable forms, streaming, and the
  legacy `Lob` / `NullLob` types) in the [LOB guide](docs/LOB.md);
  `Null[io.Writer]` now streams into a caller-supplied writer
- reduced LOB scan allocations

### New features

- `sqlscript` supports nested `BEGIN ... END` blocks and `CASE ... END`
  expressions, respecting escaped quotes and comments when splitting statements.

### Incompatible changes

- Go 1.27: `*Lob` and `*NullLob` implement `io.Writer` instead of
  `sql.Scanner`; their `Scan` methods are removed. They remain scan
  destinations. Embedded pointer fields must be initialized.
  Go 1.26 retains the Scanner API.
- Go 1.27: custom `sql.Scanner` methods take precedence over `io.Writer`
  and are honored on named string and byte-slice types. LOB values reach
  custom scanners as `[]byte`, or `nil` for SQL NULL.
- `sqlscript` preserves line endings. Comment removal now includes inline
  comments; `ScanFunc` with `comments=true` retains comments.

### Changes

- Fixed nil input handling, decimal conversion panics, and float-to-BIGINT
  bounds checks. Nil-aware `driver.Valuer` methods are now honored.
- Fixed Go 1.27 LOB string retention and repeated character-LOB scans.
- Malformed DSN query parameters are rejected; bulkbench redacts DSN passwords.
- TLS handshakes complete during connection setup, with a separate
  `DialTimeout` budget after TCP dialing.
- Updated dependencies and build checks.

## v1.20.0

### Minor revisions

#### v1.20.2

- the protocol sniffer (`cmd/sniffer`) no longer crashes the whole proxy when
  a single client sends a structurally corrupt protocol frame. Such a frame
  fails fast with a panic in the shared reader by design; the per-connection
  handler now recovers it, so only the offending connection is dropped and
  other proxied sessions are unaffected
- the switch-user `connect` statement password is now redacted in the protocol
  trace while redaction is enabled, matching the SQL trace. The sniffer does
  not parse SQL command text and therefore does not redact secrets contained in
  statements; it is a development and diagnostic tool (see its documentation)

#### v1.20.1

- transaction isolation level and access mode no longer leak past
  `Commit`/`Rollback` onto a reused connection. HANA keeps both as session
  state outlasting the transaction, so a read-only transaction could leave a
  pooled connection unable to write (`SQL error 129`) and a non-default
  isolation level could carry into later work. The connection is now restored
  to its pre-transaction state on commit and rollback (see
  [transaction handling](docs/TRANSACTION.md))
- updated dependencies

### New features

- new `ConnectorConfig.MinPBKDF2Rounds` / `MaxPBKDF2Rounds` bound the
  server-supplied PBKDF2 iteration count (defaults 15000 / 1000000), so a
  rogue server can neither downgrade key derivation nor force unbounded
  CPU cost
- new `ConnectorConfig.AllowLDAPWithoutVerifiedTLS` (default `false`); see
  the incompatible change below

### Security hardening

- a negative variable field length now fails fast as a corrupt frame
  instead of a raw slice-bounds panic escaping the part-decode recovery
- updated dependencies

### Incompatible changes

- LDAP authentication is no longer offered without verified TLS by
  default. LDAP does not authenticate the server and sends the password
  encrypted to a server-supplied key, so over an unverified connection
  (plain TCP or TLS with `InsecureSkipVerify`) a rogue server could
  select LDAP and recover the plaintext password. Set
  `AllowLDAPWithoutVerifiedTLS` to restore the previous behavior. Ordinary
  username/password connections are unaffected; SCRAM is still offered.

## v1.19.0

### Minor revisions

#### v1.19.3

- updated Go toolchain to go1.27.3 / go1.26.10
- updated dependencies

#### v1.19.2

- updated Go toolchain to go1.27.2 / go1.26.9

#### v1.19.1

- request-context cancellation sends `ALTER SYSTEM CANCEL SESSION` on a
  second connection and reuses settled sessions outside transactions
  (new `ConnectorConfig.CancelTimeout`, default 2s, `0` = legacy
  async-`DISCONNECT`); finished victims report their outcome
  (success, SQL error 139 - operation cancelled, or own error),
  otherwise `ctx.Err()`
- improved cancellation of procedure calls with table output parameters

### New features

- new exported `driver.ConnectorConfig` (`NewConnectorConfig`, `NewConfigConnector`)
  alongside the (now deprecated, still working) Connector getter/setter
  surface (see [config guide](docs/CONFIG.md)); invalid values are
  reported as errors, details in the guide
- two additional timeout settings: `ReadTimeout` and `WriteTimeout` join
  `DialTimeout` (the former `Timeout`), so establishment, socket reads,
  and socket writes can finally be budgeted independently (all default
  5 minutes via `NewConnectorConfig`; a DSN without the `timeout` key
  leaves all three at `0`, as before). Legacy `SetTimeout` and the DSN `timeout` key still set
  all three at once — existing behavior is unchanged
- per-statement slow-log trips: `SQLTraceConfig.ServerThreshold` and
  `TotalThreshold` log statements reaching either at `Warn` with client
  elapsed (`ms`) and, when reported by the server, server processing
  time (`serverMs`), both fractional milliseconds; per-connector
  `SQLTrace` / `ProtTrace` take over from the global trace flags for
  config-built connectors (see [config guide](docs/CONFIG.md) and
  [performance guide](docs/PERFORMANCE.md))
- updated dependencies

### Deprecations

Starting with v1.19.0:

- Connector getters and setters are deprecated; configure via
  `ConnectorConfig` fields, construct with `NewConfigConnector`, read back
  with `Connector.Config()` (see [config guide](docs/CONFIG.md))
- `Connector.WithDatabase` is deprecated; set `ConnectorConfig.DatabaseName`
  when constructing the connector

To find every affected call site, run `golangci-lint run` (`staticcheck`
`SA1019` is enabled by default) on your application.

### Incompatible changes

- `TCPKeepAlive()` now returns `0` instead of `15s`: the config
  constructor no longer prefills it. Getter-return change only — the old
  `15s` was already inert (masked by the default
  `TCPKeepAliveConfig{Enable: true}` per `net.Dialer`), so socket
  behavior is unchanged.
- Trace flags (`protTrace`/`sqlTrace`) now freeze when the connector's
  config is built instead of at connection creation; later toggles
  affect only configs built afterwards. The deprecated setters remain
  live and still affect their connector's future connections.
- `OpenConnector` (and `NewConfigConnector`) reject an empty host at
  construction; the deprecated `NewDSNConnector` still defers that
  failure to connect time, as before.
- Addendum, correcting the v1.18.0 note: with Go 1.28 the
  `driver.ScanLobBytes`, `driver.ScanLobString` and
  `driver.ScanLobWriter` stubs are removed — the Go 1.27 deprecated
  no-op stubs stay, the Go 1.28 file is gone, the Go 1.26
  implementations (`lob1.26.go`) are untouched. A missing symbol
  breaks the build at upgrade time with the compiler listing every
  call site.

## v1.18.0

### Minor revisions

#### v1.18.12
- code cleanups

#### v1.18.11
- connection reuse for stored procedures with table output parameters

#### v1.18.10
- code cleanups

#### v1.18.9
- fixed race condition on stored procedures with table output parameters
- hardened SCRAM and LDAP authentication handling
- hardened protocol validation
- sqlscript, sniffer and bulkbench improvements
- code cleanups

#### v1.18.8
- documentation and GitHub Actions badge updates

#### v1.18.7
- fixed panic on inout scalar procedure parameters

#### v1.18.6
- internal protocol encoder/decoder refactoring and code cleanups

#### v1.18.5
- cancelled or timed-out requests now terminate the server-side execution asynchronously
- sniffer tool overhaul
- protocol trace: masked authentication credentials in the output
- bulkbench: updated htmx to 4.0.0
- code cleanups

#### v1.18.4
- updated dependencies
- fixed decimal encoding of negative non-integer values
- hardened lob, sqlscript and authentication (SCRAM) handling
- improved spatial geometry encoding (GeoJSON, WKT)
- code cleanups

#### v1.18.3
- updated Go toolchain to go1.27.1 / go1.26.8
- updated dependencies

#### v1.18.2
- added DSN.Redacted returning the DSN with the password replaced by "xxxxx"
- cleanups

#### v1.18.1
- reworked datatype test suite
- added performance guide (PERFORMANCE.md) linked from README
- bulkbench: updated htmx to 2.0.10

### Major changes

- Added support for Go 1.27.
- Dropped support for Go language versions < Go 1.26.

- Starting with Go 1.27 lob values are scanned natively into `string`, `[]byte`
  and `io.Writer` based destinations. The functions `driver.ScanLobBytes`,
  `driver.ScanLobString` and `driver.ScanLobWriter` are no longer needed for
  scanning lob values.

  This is possible because Go 1.27 introduces the `driver.RowsColumnScanner`
  interface, which lets drivers scan directly into the user provided scan
  destination.

### Deprecations

- Starting with Go 1.27 the functions `driver.ScanLobBytes`,
  `driver.ScanLobString` and `driver.ScanLobWriter` are deprecated. They are kept
  as no-op stubs for compatibility.

### Incompatible changes

- Starting with Go 1.28 the functions `driver.ScanLobBytes`,
  `driver.ScanLobString` and `driver.ScanLobWriter` panic if called. Applications
  still using them need to adapt to the native lob scan into `string`, `[]byte`
  and `io.Writer` based destinations (supported since Go 1.27).
  (Superseded: per the v1.19.0 addendum above, the Go 1.28 stubs are
  removed, so affected call sites fail at build time instead of panicking.)

- The examples demonstrating the usage of `driver.ScanLobBytes`,
  `driver.ScanLobString` and `driver.ScanLobWriter` are build restricted to Go
  1.26 and earlier.

## v1.17.0

### Minor revisions

#### v1.17.6
- updated Go toolchain
- lob scan (go1.27): stream directly into embedded Lob / NullLob scan destinations

#### v1.17.5
- fixed issue in prometheus make

#### v1.17.4
- fixed a data corruption bug in the protocol reader
- updated Go toolchain
- updated dependencies

#### v1.17.3
- fixed typos in release notes and code comments

#### v1.17.2
- fixed s390x cross-compilation failure (MOVWBR illegal combination on package-level variable)

#### v1.17.1
- updated Go toolchain to go1.26.5 / go1.25.12
- updated dependencies
- prep for go1.27.0

### New features

- Added (HANA lz4) [compression](driver/compress/README.md) support.
- Added support for custom decimal types implementing the database/sql decimal
  Decompose / Compose interfaces for decimal and fixed columns (both parameter
  binding and scanning).

### Minor new features

- Extended CESU-8 transformer with [NumCharTransformer](driver/unicode/cesu8) interface for efficient LOB character counting (performance).
- Added `cesu8` pprof label to transformer for targeted CPU profiling.

### Incompatible changes

- The value provided by the driver for decimal and fixed columns is no longer a
  *big.Rat. Custom sql.Scanner implementations that type-assert the scanned
  value to *big.Rat need to be adapted (e.g. to use the database/sql decimal
  Compose interface). Code scanning into driver.Decimal / driver.NullDecimal is
  not affected.

Most go-hdb users shouldn't be affected by this incompatible change.

## v1.16.0

### Minor revisions

#### v1.16.13
- updated Go toolchain to go1.26.5 / go1.25.12
- updated dependencies
- prep for go1.27.0

#### v1.16.12
- updated Go toolchain to go1.26.4 / go1.25.11
- updated dependencies

#### v1.16.11
- fixed REUSE Compliance Check job name

#### v1.16.10
- updated GitHub Actions workflows

#### v1.16.9
- updated dependencies

#### v1.16.8
- updated Go toolchain to go1.26.3 / go1.25.10

#### v1.16.7
- enhanced DB connection error logging

#### v1.16.6
- security: exported `ProtTrace`/`SetProtTrace` to allow applications to disable protocol tracing regardless of command-line flags
- security: `DSNTLSInsecureSkipVerify` godoc warning added; `TLSPrms` unexported
- security: overflow guard added to result set and output parameter decoding (`math/bits.Mul`)

#### v1.16.5
- redacted password in SQL trace logs for switch user
- updated dependencies
- code cleanups

#### v1.16.4
- updated dependencies
- fixed typos

#### v1.16.3
- fixed typos
- fixed some minor bugs
- updated bulkbench UI dependencies (Pico CSS 2.1.1, htmx 2.0.8)

#### v1.16.2
- deleted test certificates
- cleanups

#### v1.16.1
- fixed typo

### Changes

- Added support for LDAP authentication (https://github.com/SAP/go-hdb/pull/159).

## v1.15.0

### Minor revisions

#### v1.15.4
- bumped github actions

#### v1.15.3
- updated dependencies
- added docstore enabled check to test

#### v1.15.2
- updated dependencies
- fixed LOB rowsAffected for HANA 4

#### v1.15.1
- updated dependencies
- extended docstore test
- fixed some minor issues

### Changes

- Added support for Go 1.26.
- Dropped support for Go language versions < Go 1.25.

## v1.14.0

### Minor revisions

#### v1.14.21 - v1.14.22
- fixed switchUser bug (https://github.com/SAP/go-hdb/pull/158)

#### v1.14.20
- updated dependencies

#### v1.14.19
- changed default dialer preference to "tcp4" until HANA cloud would fully support IPv6 (see https://github.com/SAP/go-hdb/issues/157)

#### v1.14.18
- updated dependencies

#### v1.14.17
- added support for simple anonymous blocks
- updated dependencies

#### v1.14.16
- prepare for go1.26
- updated dependencies

#### v1.14.15
- added certificate to certs folder (for details please see https://me.sap.com/notes/3397584)
- updated dependencies

#### v1.14.12 - v1.14.14
- updated dependencies

#### v1.14.11
- parallelize X509 test

#### v1.14.10
- fixed runtime error 'integer divide by zero' (https://github.com/SAP/go-hdb/pull/153)
- updated dependencies

#### v1.14.9
- updated dependencies
- added license file to prometheus module

#### v1.14.8
- support X.509 authentication with ECDSA and EdDSA (https://github.com/SAP/go-hdb/pull/125)

#### v1.14.6 - v1.14.7
- updated dependencies

#### v1.14.5
- fixed lob bug

#### v1.14.3 - v1.14.4
- updated dependencies

#### v1.14.2
- fixed race conditions

#### v1.14.1
- updated dependencies
- extended docstore test
- adapted linter config
- bstring type tests

### Changes

- Added support for Go 1.25.
- Dropped support for Go language versions < Go 1.24.

## v1.13.0

### Minor revisions

#### v1.13.12 - v1.13.13
- updated dependencies

#### v1.13.11
- go1.25 preparation

#### v1.13.10
- fixed UTF-8 check error (https://github.com/SAP/go-hdb/issues/147)

#### v1.13.9
- test code cleanups

#### v1.13.8
- fixed UTF-8 check error (https://github.com/SAP/go-hdb/issues/145)

#### v1.13.4 - v1.13.7
- updated dependencies

#### v1.13.3
- fixed synchronized refresh calls

#### v1.13.2
- fixed toolchain

#### v1.13.1
- performance improvements

### Changes

- Added support for Go 1.24.
- Dropped support for Go language versions < Go 1.23.

## v1.12.0

### Minor revisions

#### v1.12.12
- updated dependencies

#### v1.12.11
- go1.24 preparation

#### v1.12.10
- updated dependencies

#### v1.12.9
- fixed linter issues

#### v1.12.6 - v1.12.8
- updated dependencies

#### v1.12.5
- updated documentation

#### v1.12.4
- updated dependencies
- fixed README.md HANA client link

#### v1.12.3
- updated dependencies
- fixed linter issues

#### v1.12.2
- [fixed typo in test name](https://github.com/SAP/go-hdb/pull/139)

#### v1.12.1
- updated dependencies
- support for additional linter checks

### Changes

- Changed 'prometheus' into own go module to reduce dependencies on go-hdb.

## v1.11.0

### Minor revisions

#### v1.11.3
- fixed bug (panic) in sql trace output in case the sql trace is not switched on
- updated dependencies

#### v1.11.2
- fixed bug in converting integer arguments to HANA boolean type

#### v1.11.1
- fixed linter issues

### New features

- Added bulk insert via iterator (see example) for Go versions >= Go 1.23.0
- Added net.KeepAliveConfig to connector (TCPKeepAliveConfig)
  and enabled by default with default settings for Go versions >= Go 1.23.0

### Changes

- Added support for Go 1.23.
- Dropped support for Go language versions < Go 1.22.

## v1.10.0

### Minor revisions

#### v1.10.4
- fixed bug (panic) in go-hdb/driver/stmt.go function execCall on calling stored procedures with table output parameters without providing arguments (args)

#### v1.10.3
- updated dependencies

#### v1.10.2
- fixed race condition closing transactions

#### v1.10.1
- updated dependencies

### New features

- Added user switch on existing connection (see example).

## v1.9.0

### Minor revisions

#### v1.9.11
- fixed race conditions on canceled statement calls

#### v1.9.10
- updated dependencies
- avoid race conditions due to lob scans

#### v1.9.9
- updated dependencies
- added go1.23rc1 make

#### v1.9.8
- changed go-mod go version back to go1.21

#### v1.9.7
- fixed panic calling driver.DB.Close()
- updated dependencies

#### v1.9.6
- updated dependencies

#### v1.9.5
- replaced testing hook by context

#### v1.9.4
- removed dependency

#### v1.9.3
- switching SQL trace on / off including pooled connections

#### v1.9.2
- performance improvements
- fixed race conditions

#### v1.9.1
- performance improvements

### New features

- Added statement metadata (see example).
- Improved sql trace.

## v1.8.0

### Minor revisions

#### v1.8.30
- updated README root certificate sections

#### v1.8.29
- updated dependencies

#### v1.8.28
- restructured examples

#### v1.8.27
- added call procedure with input table example and test

#### v1.8.22 - v1.8.26
- updated dependencies
- source code cleanups
- performance improvements

#### v1.8.21
- experimental statement metadata

#### v1.8.20
- changed minimum Go version in go.mod to 1.21.0

#### v1.8.18 - v1.8.19
- updated dependencies

#### v1.8.17
- CWE-770 mitigation in bulkbench benchmark

#### v1.8.16
- fixed minimum Go version in go.mod to comply with the 1.N.P syntax (https://go.dev/doc/toolchain#version)

#### v1.8.15
- fixed sql value conversion for integers and floats

#### v1.8.14
- fixed race condition in writing metrics

#### v1.8.13
- updated dependencies
- source code cleanups

#### v1.8.12
- updated dependencies

#### v1.8.11
- fixed typo
- fixed SQL datatype in StructScanner

#### v1.8.10
- fixed regression on authentication refresh
- updated dependencies

#### v1.8.8 - v1.8.9
- updated dependencies

#### v1.8.7
- fixed github action issue

#### v1.8.4 - v1.8.6
- source code cleanups
- performance improvements
- updated dependencies

#### v1.8.3
- updated dependencies

#### v1.8.2
- fixed github actions & CodeQL toolchain issues

#### v1.8.1
- added toolchain

### Changes

- Added support for Go 1.22.
- Dropped support for Go language versions < Go 1.21.

### Incompatible changes

- None.

## v1.7.0

### Minor revisions

#### v1.7.12 - v1.7.13
- updated dependencies

#### v1.7.11
- updated github action versions

#### v1.7.10
- bulkbench fixes

#### v1.7.9
- go1.22 preparation

#### v1.7.8
- fixed issue closing connection before concurrent db calls are finalized

#### v1.7.7
- source code cleanups

#### v1.7.6
- updated dependencies
- bulkbench refresh

#### v1.7.5
- updated dependencies
- fixed issue starting go routines during driver initialization
  - https://github.com/SAP/go-hdb/issues/130
  - https://github.com/SAP/go-hdb/issues/131

#### v1.7.4
- performance improvements

#### v1.7.3
- updated dependencies
- test performance improvements

#### v1.7.1 - v1.7.2
- updated dependencies
- go1.22 preparation

### New features

- Added driver support for scanning database rows into Go structs.

## v1.6.0

### Minor revisions

#### v1.6.11
- fixed github actions

#### v1.6.10
- source code cleanups
- performance improvements

#### v1.6.9
- CESU8 decoding performance improvement
- added time unit to stats

#### v1.6.8
- updated dependencies
- source code cleanups

#### v1.6.6 - v1.6.7
- source code cleanups

#### v1.6.5
- fixed linter issues

#### v1.6.4
- updated dependencies
- fixed linter issues

#### v1.6.3
- updated dependencies

#### v1.6.2
- fixed sqlscript parsing bug
- updated dependencies

#### v1.6.1
- renamed sqlscript SplitFunc to ScanFunc

### New features

- Added experimental sqlscript package.

## v1.5.0

### Minor revisions

#### v1.5.6 - v1.5.10
- updated dependencies

#### v1.5.5
- fixed driver.OpenDB dial tcp: missing address

#### v1.5.4
- updated dependencies

#### v1.5.3
- performance improvements

#### v1.5.2
- fixed race condition in conn and stmt methods in case of context canceling

#### v1.5.1
- updated dependencies

### New features

- Added support for tenant database connection via tenant database name:
  - see new Connector method WithDatabase and
  - new DSN parameter DSNDatabaseName

## v1.4.0

### Minor revisions

#### v1.4.7
- updated dependencies

#### v1.4.6
- added go1.22 database/sql Null[T any] support

#### v1.4.5
- updated dependencies

#### v1.4.4
- source code cleanups

#### v1.4.3
- updated documentation

#### v1.4.2
- updated dependencies

#### v1.4.1
- fixed bug: connection retry in case refresh callback has new version
- updated dependencies

### Changes

- Added support for Go 1.21.
- Dropped support for Go language versions < Go 1.20.

### Incompatible changes

- None.

## v1.3.0

### Minor revisions

#### v1.3.16
- updated dependencies

#### v1.3.15
- fixed REUSE warnings

#### v1.3.14
- preparation of go1.21 release

#### v1.3.13
- updated dependencies

#### v1.3.12
- source code cleanups

#### v1.3.11
- fixed compiling bug due to incompatible changes in https://github.com/golang/exp/commit/302865e7556b4ae5de27248ce625d443ef4ad3ed

#### v1.3.10
- updated dependencies

#### v1.3.9
- fixed bug: deadlock if refresh is called concurrently

#### v1.3.8
- fixed bug: connection retry even in case refresh callback would not provide updates

#### v1.3.7
- fixed bug pinging the database too often on resetting a connection
- updated dependencies

#### v1.3.6
- source code cleanups

#### v1.3.5
- fixed authentication refresh issue when using more than one authentication method

#### v1.3.4
- updated dependencies
- slog go1.19 support

#### v1.3.3
- updated dependencies

#### v1.3.2
- updated dependencies
- connection attribute logger instance getter and setter available for Go 1.20

#### v1.3.1
- use slog LogAttrs to improve performance and provide context if available

### New features

go-hdb [slog](https://pkg.go.dev/golang.org/x/exp/slog) support. The slog package provides structured logging and replaces
the standard logging output including SQL and protocol traces.

### Incompatible changes

- Logging output format changes, including SQL and protocol trace.

Most go-hdb users shouldn't be affected by these incompatible changes.

## v1.2.0

### Minor revisions

#### v1.2.7
- updated dependencies

#### v1.2.6
- fixed bug in cesu8 encoding

#### v1.2.5
- updated dependencies
- fixed typo in constant

#### v1.2.4
- updated dependencies
- removed outdated utf8 code in cesu8 encoding

#### v1.2.3
- updated dependencies

#### v1.2.2
- updated dependencies
- pipx reuse check in Makefile
- use errors.Join for Go versions greater than 1.19

#### v1.2.1
- updated dependencies

This version is mainly about performance improvements and source code cleanups.

### Incompatible changes

- Package driver/sqltrace was removed. For enabling / disabling connection SQL trace please use driver method driver.SetSQLTrace instead.
- Flag hdb.protocol.trace was renamed to hdb.protTrace.

Most go-hdb users shouldn't be affected by these incompatible changes.

## v1.1.0

### Minor revisions

#### v1.1.7
- replaced build tag 'edan' by connector attribute EmptyDateAsNull

#### v1.1.6
- fixed https://github.com/SAP/go-hdb/issues/113

#### v1.1.5
- added build tag 'edan' to return NULL in case of empty dates for all data format versions
- removed old build tags from source code

#### v1.1.4
- performance improvements
- updated dependencies

#### v1.1.3
- updated dependencies

#### v1.1.2
- updated dependencies

#### v1.1.1
- fixed slice resize runtime error: slice bounds out of range

This version is mainly about performance improvements and source code cleanups.

### Changes

Formerly with a ping interval defined the driver pinged all open connections periodically. Now a ping
is executed only when an idle connection is reused and the time since the last connection access
is greater than the ping interval. This avoids keeping idle connections to the server alive, improves
performance and is a compatible change from a driver's usage perspective.

## v1.0.0

### Minor revisions

#### v1.0.9
- upgraded dependencies

#### v1.0.8
- test performance improvements

#### v1.0.7
- added implicit instantiation of NullLob and NullDecimal owned references in respective Scan methods

#### v1.0.6
- some minor performance improvements and additional test

#### v1.0.5
- fixed blob bulk sql statement issue

#### v1.0.4
- fixed panic in case of bulk sql statement execution error

#### v1.0.3
- fixed scan type for 'nullable' database fields

#### v1.0.2
- fixed go.mod Go version

#### v1.0.1
- added Go 1.20 Unwrap() to driver.Error()

### Incompatible changes

Removal of already deprecated driver.NullTime alias (please use sql.NullTime instead).

Bulk operations:
- The following bulk operations are no longer supported:
  - via query ("bulk insert ...")
  - via named arguments (Flush / NoFlush)
  - via 'many' supporting one and two dimensional slices, arrays
- Please use the following bulk operations instead:
  - via extended parameter list
  - via function argument

Stored procedures:
- Calling stored procedures with sql.Query methods are no longer supported.
- Please use sql.Exec methods instead and [sql.Rows](https://golang.org/pkg/database/sql/#Rows) for table output parameters.

### New features

- Stored procedures executed by sql.Exec with parameters do
  - support [named](https://pkg.go.dev/database/sql#Named) parameters and
  - support [out](https://pkg.go.dev/database/sql#Out) output parameters
  
- Custom types for reading Lobs

  Whereas string and []byte types are supported as Lob input parameters for output parameters and query results (scan) the driver.Lob type was needed.
  With the help of one of the following functions a string, []byte or io.Writer based custom type can now be used as well:
  - driver.ScanLobBytes
  - driver.ScanLobString
  - driver.ScanLobWriter

  Example:
  ```golang
  // BytesLob defines a []byte based data type for scanning Lobs.
  type BytesLob []byte
  // Scan implements the database.sql.Scanner interface.
  func (b *BytesLob) Scan(arg any) error { return driver.ScanLobBytes(arg, (*[]byte)(b)) }    
  ```
