# Security notes

This document records the driver's security model and the analysis of
security-relevant code paths that are commonly raised in reviews. Each note
describes the concern, the analysis and the resulting position, so a recurring
question can be answered by reference.

To report a vulnerability, follow the process in the repository's security
policy; do not open a public issue.

## Threat model

### Server and network

The driver talks to a HANA server over TCP, optionally protected by TLS.
Without verified TLS (`TLSConfig` set and `InsecureSkipVerify` false) the
driver cannot distinguish the real server from a man-in-the-middle, so a
network attacker can impersonate the server. Protection against impersonation
is the job of verified TLS, not of the wire protocol decoder.

Independent of TLS, the driver does not send secrets to a server it cannot
authenticate unless the application explicitly opts in (see
[S4](#s4-ldap-authentication-without-verified-tls)), and it bounds work a
server can request during authentication (see
[S1](#s1-pbkdf2-iteration-count)).

### Corrupt protocol data

Data received from the server is validated where it determines memory
access or allocation size. Two failure modes are distinguished deliberately:

- **Short read** - the buffer is shorter than a frame declares. The decoder
  raises an `encoding.ShortBufferError`, which the part decoder recovers into
  an error (`errShortRead`). The connection reports the error to the caller.
- **Structural corruption** - a value no valid server can send, such as a
  negative length or a length beyond the protocol maximum. The driver fails
  fast with an explicit panic whose message starts with `corrupt frame:`.
  Continuing on a corrupt protocol stream would only produce wrong results.

A `corrupt frame:` panic is intended behavior, not a defect. A defect is a
code path where corrupt data causes a *raw* runtime panic (index or slice out
of range) or an unbounded allocation instead.

The protocol sniffer (`cmd/sniffer`) recovers `corrupt frame:` panics per
proxied connection, so one corrupt client stream does not stop the proxy.

### Application input

Values passed by the application as query or statement arguments are the
application's responsibility. Converting them costs time and memory in
proportion to their size, as for any other data the application hands over.
The driver only guards against inputs whose conversion cost is out of
proportion to their size (see [S6](#s6-decimal-exponent-of-application-values)).

## Notes

### S1: PBKDF2 iteration count

*Concern:* During SCRAM-PBKDF2-SHA256 authentication the server supplies the
PBKDF2 iteration count. A very large count makes key derivation consume CPU
for minutes; a very small count weakens the derived key.

*Analysis:* The count is decoded in the authentication handshake and used for
key derivation without an upper bound before v1.20.0.

*Position:* Fixed in v1.20.0. `ConnectorConfig.MinPBKDF2Rounds` and
`MaxPBKDF2Rounds` bound the count (defaults 15000 / 1000000); a count outside
the bounds fails authentication. 15000 is the count observed from HANA
servers; 1000000 keeps a single derivation well under a second. The bounds
apply to SCRAMPBKDF2SHA256 only; see
[S17](#s17-scramsha256-authentication) for SCRAMSHA256.

### S2: Protocol frame length

*Concern:* The message header carries the length of the following data. A
negative or huge length could cause a panic or a multi-gigabyte allocation.

*Analysis:* `fillBuffer` and `fillBufferCompressed`
(`driver/internal/protocol/protocol.go`) check the declared lengths before
allocating: a length above `math.MaxInt32` or below the segment header size
is rejected.

*Position:* Fixed in v1.18.9. A length outside these bounds is structural
corruption and fails fast with a `corrupt frame:` panic (see
[Corrupt protocol data](#corrupt-protocol-data)). The remaining maximum of
2 GiB is the protocol's own limit.

### S3: Negative variable field length

*Concern:* Variable field lengths are decoded as signed integers. A negative
length passed the one-sided short-buffer check and caused a raw slice-bounds
panic that escaped the part decoder's recovery.

*Analysis:* The decoder primitives that slice by a length (`Bytes`, `Str`,
`Fixed`, `CESU8Bytes` in `driver/internal/protocol/encoding/decode.go`) are
the common point for all length sources.

*Position:* Fixed in v1.20.0. A negative length fails fast with a
`corrupt frame:` panic before the short-buffer check.

### S4: LDAP authentication without verified TLS

*Concern:* The server selects the authentication method from the methods the
client offers. LDAP authentication encrypts the password to an RSA key
supplied by the server and does not authenticate the server. A server
impersonator could select LDAP and recover the plaintext password.

*Analysis:* Before v1.20.0 the driver offered LDAP alongside SCRAM whenever a
password was configured, independent of the transport.

*Position:* Fixed in v1.20.0 (incompatible change). LDAP is offered only over
verified TLS unless `ConnectorConfig.AllowLDAPWithoutVerifiedTLS` is set.
`ConnectorConfig.AuthMethods` additionally restricts the offered methods.

### S5: Negative scale or precision in fixed-decimal metadata

*Concern:* Scale and precision of fixed-decimal columns and parameters come
from server metadata as signed 16-bit values. Negative values could reach
decimal decoding and encoding.

*Analysis:* A negative scale was already rejected explicitly in
`decodeFixed` and `convertRatToFixed`. A negative precision reached `exp10`
when converting an argument and caused a raw index-out-of-range panic.

*Position:* Fixed in v1.24.0. Both negative scale and
negative precision fail fast with a `corrupt frame:` panic. Precision is not
used when decoding values.

### S6: Decimal exponent of application values

*Concern:* Arguments implementing the `database/sql` decimal decomposition
interface (`Decompose`) supply a 32-bit exponent. Converting
`coefficient * 10^exponent` exactly computes a power of ten with up to 2^31
digits, and the most negative exponent overflowed on negation, causing a raw
index-out-of-range panic.

*Analysis:* The cost of the coefficient grows with its size, like any other
argument. The exponent is different: four bytes can request an arbitrarily
large computation.

*Position:* Fixed in v1.24.0. `decomposeToRat`
(`driver/internal/protocol/encoding/decimal.go`) rejects an exponent outside
the HANA decimal exponent range with `ErrDecimalOutOfRange`. This rejects the
rare in-range value whose coefficient offsets an out-of-range exponent; an
exact check would require expensive arithmetic on the coefficient.

### S7: Compressed packet without negotiated compression

*Concern:* Every message header carries an `isCompressed` flag, which the
reader honors per packet. Without a configured compressor (the default build,
or `ConnectorConfig.Compressor` set to nil) a packet with the flag set causes
a panic.

*Analysis:* Without a compressor the driver omits the compression connect
option, so a valid server never sends compressed packets on that connection.
A compressed packet there is a protocol violation.

*Position:* By design. The packet is structural corruption and fails fast with
a `corrupt frame:` panic (see [Corrupt protocol data](#corrupt-protocol-data));
the message was aligned in v1.24.0. A compressed packet whose header declares
no compressed bytes but a non-empty decompressed size is corrupt as well and
fails fast the same way (fixed in v1.24.0; before, it caused a raw
index-out-of-range panic in `liblz4` builds). Otherwise, with a compressor
configured, an invalid compressed payload is reported as a decompression
error.

### S8: User switch connect statement

*Concern:* `WithUserSwitch` switches the user of an open connection with the
SQL statement `connect <user name> password "<password>"`
(`switchUser` in `driver/session.go`). User name and password come from the
application (`SessionUser`) and are inserted into the statement text, so a
crafted value could change the statement (SQL injection).

*Analysis:* Verified against a HANA server:

- HANA accepts user names only unquoted, in `connect` as in `create user`;
  a quoted user name is a syntax error. An unquoted name is folded to upper
  case, the same as on login. Quoting is therefore not an option.
- HANA does not accept parameters in `connect` (`connect ? password ?` is a
  syntax error), so the statement text has to be built.
- Only one statement is executed: a second statement (`...; select ...`) is
  a syntax error. A crafted user name can therefore not execute other SQL; it
  can only change the connect statement itself, for example append its own
  `password` clause and comment out the rest
  (`<user> password "<password>" --`). The connect still requires valid
  credentials.
- The characters not permitted in user names are listed in the SAP HANA
  Security Guide (*Characters Not Permitted in User Names*). The server
  rejects them in `create user`, as well as tab and newline. `-` is permitted
  and part of the name even as `--`, which is not treated as a comment inside
  a name.
- Every change to the statement needs a new token inside the user name, which
  requires whitespace or one of the characters not permitted in user names.
- The password syntax allows an unquoted form, which differs from the
  identifier syntax, and a quoted form (`<special_identifier>`). Inside the
  quotes every character is part of the password; a double quote is escaped by
  doubling it. An unescaped double quote ended the password early: a valid
  password containing `"` failed, and a crafted password
  (`<password>" --`) could change the statement.

*Position:* Fixed in v1.24.0. `switchUser` rejects a user name containing a
character not permitted in user names, whitespace or a control character
before sending the statement, so the user name stays a single token. The
password is always sent quoted with embedded double quotes doubled, so it
stays a single token as well. The login on connection open is
not affected: there user name and credentials are exchanged in
authentication protocol fields, never as statement text.

### S9: Part length near the protocol maximum

*Concern:* The part header carries the part length as a signed 32-bit value.
A negative length, or a length near the protocol maximum plus padding, could
cause a panic, on 32-bit platforms through integer overflow.

*Analysis:* A negative length is structural corruption and fails fast with a
`corrupt frame:` panic (see [Corrupt protocol data](#corrupt-protocol-data)).
Segment and part counts are checked against the remaining buffer for every
header. Before v1.24.0, length and padding were added before the buffer check;
on 32-bit platforms a length within 7 bytes of the maximum overflowed and
caused a raw slice-bounds panic.

*Position:* Fixed in v1.24.0. `Reader.Parts`
(`driver/internal/protocol/protocol.go`) checks the length and the padding
separately against the remaining buffer and advances by each, so no addition
can overflow. A length beyond the buffer is reported as a short read.

### S10: Tenant database redirect

*Concern:* When a tenant database name is configured, the driver asks the
configured host for the host and port of the tenant database before
authentication, then connects and authenticates there. A server impersonator
could name a host of its choice and receive the authentication exchange.

*Analysis:* Asking before authentication is how the HANA multitenant redirect
works. With verified TLS the answer comes from the authenticated configured
host, and the redirected host is verified against the configured TLS server
name, not against the host name in the answer, so an impersonator needs a
certificate valid for that name. Without verified TLS a network attacker can
impersonate the configured host directly, so the redirect adds no capability
beyond the [threat model](#server-and-network). The driver caches the answer
per configured host and tenant database, so a forged answer could affect
subsequent connections.

*Position:* By design. Use verified TLS when connecting to a tenant database.
Since v1.24.0 the cached answer is used only after a successful connection and
is dropped on any failed connection, not only when the host is unreachable.

### S11: Authentication field length indicator

*Concern:* Fields of authentication replies start with a length indicator
byte that selects the size of the length that follows. An indicator value the
decoder does not expect could cause a panic.

*Analysis:* `Decoder.AuthVarFieldInd`
(`driver/internal/protocol/encoding/auth.go`) decodes the indicator. Before
v1.18.5 it accepted only a one-byte length and a big endian 2-byte length, and
any other indicator value caused a panic that was not recovered by the part
decoder.

*Position:* Fixed in v1.18.5. Every indicator value is decoded: a one-byte
length, a 2-byte or 4-byte length, or a big endian 2-byte length, as sent by
HANA servers. A decoded negative length fails fast with a `corrupt frame:`
panic (see [S3](#s3-negative-variable-field-length)); a length beyond the
buffer is reported as a short read.

### S12: Lob read integrity

*Concern:* Lob values are read in chunks, one request and reply per chunk.
A reply without the lob data part could make the driver reuse data of the
previous chunk. Decoded values that share a buffer which is reused later
could be overwritten, corrupting values of other rows.

*Analysis:* `readLob` (`driver/session1.27.go`, `driver/session1.26.go`)
decodes each reply into the same reply structure. Before v1.24.0 a reply
without a read lob reply part left the previous chunk in place, which was
written again, silently duplicating lob data. Decoded string and byte values
reference the read buffer without copying.

*Position:* Fixed in v1.24.0: a reply without a read lob reply part, and a
read lob reply with an unexpected argument count, fail fast
with a `corrupt frame:` panic (see [Corrupt protocol data](#corrupt-protocol-data)).
Values are not overwritten: since v1.17.4 every read uses a fresh buffer, and
since v1.21.0 the character set conversion of a char lob chunk runs once,
so scanning the same lob value again does not convert it twice.

### S13: Trace output

*Concern:* The protocol trace and the SQL trace write protocol data and
statements to the log. Credentials, session cookies, statement text and
argument values could end up in log files.

*Analysis:* Both traces are disabled by default and enabled only explicitly
(`ConnectorConfig.ProtTrace`, `ConnectorConfig.SQLTrace` or the corresponding
global flags). Since v1.18.5 credential fields are replaced by `xxxxx` in
trace output: SCRAM challenges, proofs and salt, JWT tokens, session cookies,
GSS tokens and the client certificate key. The password of the user switch
`connect` statement is replaced in both traces as well. LDAP fields are shown
in their encrypted form only. User names are shown cut to a maximum length;
statement text and argument values are shown in full.

*Position:* By design. The protocol trace shows what is sent and received;
statement text and argument values are what a trace is used to analyze, so
they are not redacted. Credentials are never needed for that and are always
redacted. Do not enable tracing where statements or arguments carry
sensitive data that must not be logged.

### S14: Unknown type code in metadata

*Concern:* Result and parameter metadata carry a type code per column or
parameter. A type code the driver does not know could cause a panic when
values are decoded or arguments are converted.

*Analysis:* The server sends only the type codes of the data format version
negotiated at connect, so an unknown type code is a protocol violation, not a
newer data type. Every dispatch on the type code (decoding result and output
parameter values, converting and encoding arguments, column scan types)
already failed fast with an explicit panic.

*Position:* By design. An unknown type code is structural corruption and fails
fast with a `corrupt frame:` panic (see
[Corrupt protocol data](#corrupt-protocol-data)); the messages were aligned in
v1.24.0. For a negative decimal scale see
[S5](#s5-negative-scale-or-precision-in-fixed-decimal-metadata).

### S15: Part argument count

*Concern:* The part header carries the number of arguments of the part as a
signed 16-bit value, or as a signed 32-bit value when the 16-bit value is -1.
Decoders allocate per argument before decoding the arguments, so a negative
count could cause a panic and a huge count an allocation many times the size
of the received data.

*Analysis:* Every argument of a part occupies at least one byte of the part
buffer, and every field value of a result row or parameter row at least one
byte as well. Before v1.24.0 the count was not checked: a negative count
caused a raw panic in several decoders, and a count up to 2^31 - 1 made them
allocate before reading the arguments, independent of the part length.

*Position:* Fixed in v1.24.0. `Reader.Parts`
(`driver/internal/protocol/protocol.go`) rejects a negative argument count
and an argument count larger than the part length, and the row decoders
reject rows times columns larger than the part length. Both fail fast with a
`corrupt frame:` panic (see [Corrupt protocol data](#corrupt-protocol-data)),
so allocations sized by argument counts are bounded by the received data.

### S16: Option value types

*Concern:* Option parts (connect options, topology, statement context,
transaction flags, client context) carry a type code per value. An unknown
type code, or a known option sent with a type different from the expected
one, could cause a panic.

*Analysis:* Before v1.19.1 option values were read with unchecked type
assertions, so a known option with an unexpected type caused a raw panic.
Since v1.19.1 the type is checked when the value is read. An unknown type
code already failed fast with an explicit panic. Formatting the topology
service type for trace output still used an unchecked type assertion.

*Position:* Fixed in v1.19.1, aligned in v1.24.0. An unknown option type code
and an option value of an unexpected type are structural corruption and fail
fast with a `corrupt frame:` panic (see
[Corrupt protocol data](#corrupt-protocol-data)). Trace output prints a
service type of an unexpected type as is.

### S17: SCRAMSHA256 authentication

*Concern:* With a password the driver offers the SCRAM methods
SCRAMPBKDF2SHA256 and SCRAMSHA256, and the server selects one of them.
SCRAMSHA256 derives the key with a single HMAC round. A server impersonator
could select it and test password guesses against the received client proof
offline at the cost of one HMAC per guess.

*Analysis:* The offered methods are ordered, so a HANA server supporting
SCRAMPBKDF2SHA256 selects it. The order does not bind an impersonator, which
can select any offered method. Offering SCRAMSHA256 therefore made the PBKDF2
iteration bound ([S1](#s1-pbkdf2-iteration-count)) ineffective against an
impersonator, and the offered SCRAM methods could only be enabled or disabled
together.

*Position:* Fixed in v1.24.0 (incompatible change). SCRAMSHA256 is offered only
if `ConnectorConfig.AllowSCRAMSHA256` is set, for servers or users not
supporting SCRAMPBKDF2SHA256. A SCRAMSHA256 final reply without a server
proof is accepted, as some servers do not send one. Verified TLS prevents
server impersonation in either case.

### S18: Server proof and authentication reply parts

*Concern:* SCRAM authentication lets the client verify that the server knows
the password (server proof). A server impersonator could send a reply without
a server proof, or a reply without the authentication part at all, and so
appear authenticated.

*Analysis:* The method-specific reply data, including the server proof, is
decoded from the authentication part of the reply. Before v1.18.4 the SCRAM
server proof was decoded but not verified. Before v1.24.0 a final reply
without an authentication part skipped the method-specific decoding, so the
login succeeded without the server proof check, and an initial reply without
an authentication part caused a nil pointer panic when sending the final
request. The client proof is sent before the server proof is received, so the
server proof does not protect it.

*Position:* Fixed in v1.18.4 (server proof verified) and v1.24.0 (a missing
authentication part fails fast with a `corrupt frame:` panic, see
[Corrupt protocol data](#corrupt-protocol-data)). A man-in-the-middle
relaying to the real server passes the server proof check; verified TLS is
the protection against server impersonation.

### S19: Transport encryption

*Concern:* The driver connects without TLS unless TLS is configured, so
statements, arguments, results and bearer credentials (JWT, session cookie)
are sent in clear text.

*Analysis:* TLS is used if `ConnectorConfig.TLSConfig` (or the corresponding
DSN parameters) is set. Whether TLS is required is configured on the server;
HANA Cloud accepts TLS connections only, while on-premise installations may
run without TLS. TLS without verification protects against eavesdropping but
not against server impersonation.

*Position:* By design. TLS is opt-in. Verified TLS (`TLSConfig` set with a
server name and trusted root certificates, `InsecureSkipVerify` false) is the
protection against eavesdropping and server impersonation, as assumed in the
[threat model](#server-and-network).

### S20: Result part order

*Concern:* A query or procedure call reply carries result metadata, result
set ID and result set parts. A result set or result set ID part received
before the result metadata could cause a panic.

*Analysis:* A HANA server sends the result metadata before the result set ID
and the result set. Before v1.24.0 a result set or result set ID part without
preceding result metadata caused a raw nil pointer panic when reading the
reply of a direct query or a procedure call.

*Position:* Fixed in v1.24.0. A result set or result set ID part without
preceding result metadata is structural corruption and fails fast with a
`corrupt frame:` panic (see [Corrupt protocol data](#corrupt-protocol-data)).
