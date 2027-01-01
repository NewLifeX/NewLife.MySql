# NewLife.MySql Changelog

Pure C# high-performance MySQL driver. Zero third-party dependencies, pipelined batch execution, and true async.

---

## v1.7.2027.0101 (2027-01-01)

### Refactoring and AOT Compatibility
- **Entity mapping without dynamic code**: Property assignment in `ReadModelsAsync<T>` now uses reflection and type conversion under NativeAOT/trimming, while JIT keeps the compiled-expression fast path; verified with `IsDynamicCodeSupported=False`
- **Schema trimming annotations**: Column-type flow now carries a targeted IL2072 suppression with its rationale, and the AOT smoke test asserts column types and values

### Bug Fixes
- **Localization registration on older target frameworks**: Adapt to the static-constructor path of the NewLife.Core 12.2 source generator so the main driver and EF6 register their tables automatically at module load on .NET Framework / netstandard; removed the duplicate ModuleInitializerAttribute shim from the EF6 project

### CI and Tooling
- Added the zstd analyzer gate, partial trim smoke test, and mobile trimming switch
- Fixed the case-insensitive false positive in the README coverage gate that treated the ordinary Spanish/Portuguese word `todo` as an unfinished marker

### Documentation and Collaboration
- Synchronized the AOT section across all 11 README languages; reorganized the ecosystem map and refreshed multilingual README and NuGet package copy

### Dependency Updates
- NewLife.Core upgraded to 12.2.2027.101
- Microsoft.SourceLink.GitHub upgraded to 11.0.101
- Microsoft.EntityFrameworkCore.Relational upgraded to 10.0.16 (net10.0) and 11.0.1 (net11.0); net6.0 6.0.36 and net8.0 8.0.34 verified as the latest stable versions
- ZstdSharp.Port upgraded to 0.9.1
- Test and sample projects: NewLife.XCode upgraded to 12.4.2026.1201, NewLife.UnitTest to 1.2.2026.1201, Microsoft.NET.Test.Sdk to 18.13.0, and xunit.runner.visualstudio to 4.0.2; Benchmark's MySqlConnector upgraded to 3.1.1
- BenchmarkDotNet 0.15.8, MySql.Data 26.10.0, EntityFramework 6.5.2, coverlet.collector 10.1.1, and xunit 2.9.3 verified as the latest stable versions

---

## v1.7.2026.1201 (2026-12-01)

> Supersedes v1.6.2026.1201, whose NewLife.Core dependency lagged behind the current ecosystem version. Features and package contents are identical to v1.6; only dependencies change.

### Dependency Updates
- NewLife.Core upgraded to 12.1.2026.1201
- Test and sample projects move to NewLife.XCode 12.3.2026.1129-beta0910: stable 12.3.2026.1024 does not implement the `Id` member that NewLife.Core 12.1 adds to `IManageUser`, and the pair throws `TypeLoadException` when loading `XCode.Membership.User`; this dependency is not part of the shipped packages

---

## v1.6.2026.1201 (2026-12-01)

### New Features
- **net11.0 target framework**: Adds `net11.0` while keeping all 8 TFMs from `net45` to `net11`, with matching CI SDK and AOT/smoke toolchains
- **Optional zstd package**: New `NewLife.MySql.Zstd` package (ZstdSharp.Port, MIT). Call `ZstdCompression.Use()` and set `CompressionAlgorithm=zstd`; the driver itself stays free of third-party dependencies
- **Multi-statements on by default**: `AllowMultiStatements` defaults to `true`, so `MySqlBatch`, stored-procedure OUT/INOUT parameters and `INSERT;SELECT LAST_INSERT_ID()` work out of the box; when explicitly disabled the driver uses `COM_SET_OPTION` and restores the session when the reader closes, and auto-increment ID passback is now complete
- **Idle pool cleanup**: Pools idle longer than `PoolExpireTime` (600 s by default) are retired, so long-running services no longer accumulate unused pools
- **Packets over 16 MB**: Normal packets split and reassemble across the 16 MB boundary; compressed reads support continuation frames
- **Microsecond precision**: Binary `DATETIME`/`TIME` keep microseconds instead of truncating fractional seconds
- **Certificate validation**: `SslMode=VerifyCA/VerifyFull/VerifyIdentity` now really validates the server certificate chain and host name

### Behavior Changes (Upgrade Notes)
- `AllowMultiStatements` now defaults to `true`. For security-sensitive workloads set `AllowMultiStatements=false` so the server rejects stacked statements
- The `SslMode` Verify family now validates certificates; misconfigured connections fail instead of silently degrading
- Closing a connection while its reader is still open no longer returns the connection to the pool, surfacing leaks that were previously hidden
- Sending more than 16 MB in compressed mode throws a clear exception; disable compression for sending or split the statement

### Security Hardening
- **SQL literal injection surface removed**: `String` parameters always go through escaping, and commands without parameters no longer rewrite user variables into placeholders
- **Parameter lexing and retries**: Placeholder replacement and reconnect retries both understand `ANSI_QUOTES` and executable comments, so pseudo-placeholders inside comments are left alone
- **Log redaction**: Command exceptions and protocol logs no longer expose sensitive content; oversized SQL is truncated to 4096 characters keeping both ends
- **Protocol and authentication**: Length checks on authentication responses, plus hardening of TLS handshakes, charset handling and packet-size limits

### Bug Fixes
- **[fix] Connections and transactions**: Fixed pool session pollution after `ChangeDatabase`, slot leaks on slow networks, batch commands not inheriting transaction and timeout settings, and transactions staying pending after failure; pool identity now uses a password digest to avoid key collisions
- **[fix] Binlog subscription**: Startup now takes a mutex gate and cleans up on failure, old sessions no longer overwrite a newer resume position, reconnects no longer spin or leak connections, and restart races plus event-loop cleanup were hardened
- **[fix] Reader and commands**: Corrected the `HasRows` contract and compression-state reuse, batch read behavior and metadata queries; prepared statements now respond to `CommandText` changes, large parameters grow on demand, and MariaDB session reset detection was fixed
- **[fix] Compression**: Empty payloads no longer rent zero-length buffers, length boundaries are tighter, and reads support continuation frames
- **[fix] Authentication**: Fixed login with an empty password and `caching_sha2` fast authentication
- **[fix] Timeouts**: Both the command-send phase and packet sending now honor `Timeout`, so blocked sends can be interrupted
- **[fix] EF Core**: Corrected type mapping and database/table name escaping; `MySqlDatabaseCreator` `Create`/`Delete`/`Exists` stay functional
- **[fix] Misc**: `TimeSpan` values outside MySQL `TIME` range now throw a clear exception, unopened/closed connections and readers without a current row throw clear exceptions, and adapter event arguments were corrected

### Performance
- **Row-by-row point queries match MySqlConnector**: A synchronous I/O fast path plus column metadata caching put single-row lookups on par with mainstream drivers
- **Pooled compressed sends**: The compressed send path uses a pooled output stream with chunked compression and falls back to direct writes when the payload is incompressible
- **Less repeated work**: Connection attributes are built once per process, and readers reuse packets instead of slicing per response
- **Steady memory**: `BuildExecutePacket` handles, reader packets and batch buffers are returned promptly, so long batch runs no longer accumulate memory

### Tests & Quality
- More than 100 new regression tests covering protocol parsing, TLS, compression, Binlog, connection pooling, batches, EF Core and multi-statements
- Several full re-audit rounds (the fourth through sixth) each drove fixes and new tests; the records live in the code audit document
- AOT, instruction-set and mobile smoke matrices now run reliably after environment fixes

### Documentation
- README's performance and selection comparison redone with refreshed MySqlConnector / MySql.Data measurements
- Competitive analysis and performance report trimmed to conclusion-first formats; the ecosystem map synced to 8 layers and 44 projects
- README documents `SslMode` certificate validation; migration guides correct outdated conclusions; the audit record notes the `ANSI_QUOTES` parameter-lexing change

### CI & Tooling
- NuGet publishing moved to Trusted Publishing (OIDC) with the `nugetKey` fallback retained
- New packet-slice check, plus a cross-platform path fix in the configuration-metadata check; CI pins `max_allowed_packet`
- Nightly scheduled tests disabled; AOT / architecture / mobile jobs aligned on trigger paths to avoid wasted runs

### Dependency Updates
- NewLife.Core upgraded to the stable 12.0.2026.1109
- Test and sample projects move to stable NewLife.XCode 12.3.2026.1024 and NewLife.UnitTest 1.1.2026.102
- `Doc/依赖版本.md` removed; dependency versions now live only in the csproj files and NuGet

---

## v1.5.2026.1024 (2026-10-24)

### New Features
- **OpenTelemetry tracing**: Built-in `ActivitySource` (source name `NewLife.MySql`) emitting Open / Execute / Commit / Rollback spans that follow the OpenTelemetry stable semantic conventions, with zero overhead when there are no subscribers
- **NativeAOT support**: `net8.0+` completes the trimming/AOT work with full metadata annotations and 0 IL warnings; a new `AotSmoke` project (26 scenarios) drives win-x64 / linux-x64 / linux-arm64 / linux-musl / LoongArch64 publish-and-run matrices
- **Runtime localization**: Adopts the NewLife.Core 12 compile-time word lists — 49 keys in the driver, 6 in EF6 and 4 in EF Core — covering 11 languages (Simplified/Traditional Chinese, Spanish, German, Japanese, French, Portuguese, Russian, Korean, Arabic), with automatic English fallback for missing translations; works under NativeAOT
- **Mobile smoke**: New Android/iOS smoke project and mobile CI verifying that the driver loads and executes core APIs on mobile platforms
- **Instruction-set matrix**: CI adds riscv64 / s390x smoke runs and a LoongArch64 observation job covering non-x64 publish-and-run paths
- **MySqlDataSource**: Public constructor and dependency-injection style usage restored; `CreateCommand` no longer throws `InvalidCastException`

### Bug Fixes
- **[fix] caching_sha2 full authentication over secure transport**: Fixed the `caching_sha2_password` full-authentication flow inside TLS / Unix Socket channels, with new unit tests
- **[fix] Pool slot leak**: Failed and close paths now return their slot; fixed false database-consistency detection after `ChangeDatabase` that could reuse a wrong connection
- **[fix] SchemaOnly / SingleRow**: `SQL_SELECT_LIMIT` session-variable semantics restored so behavior no longer drifts across executions
- **[fix] Localized runtime messages**: Corrected message argument order and missing keys; improved Arabic and Traditional Chinese translations
- **[fix] Typed reads and random packets**: Fixed intermittent random-packet failures and added typed-read, `DataAdapter` and CBOR coverage
- **[fix] EF Core provider**: Annotations completed alongside the trimming/AOT work; `MySqlDatabaseCreator` `Create`/`Delete`/`Exists` remain functional

### Performance
- Unit test suite is about 10× faster, with parallel-run flakiness eliminated
- Mobile and AOT smoke scenarios reuse connections, cutting connect overhead and timeout risk in integration tests

### Tests & Quality
- Test cases 905 → 929 (including AOT, mobile and localization); EF6 137 and EF Core 82 per target framework
- New assertions for data sources, async disposal, reconnect, array-bound batches and stored-procedure spans
- Test code no longer reflects over private members and depends on public APIs only

### Documentation
- README translated into 11 languages with new platform / architecture / mobile badges plus ecosystem map and team introduction
- New "AOT Compatibility Assessment", "Localization" and "Test Optimization" documents; feature list and competitive analysis kept in sync
- Migration guides add a NativeAOT comparison; zstd compression is explicitly deferred

### CI & Tooling
- Release pipeline aligned with NewLife.Core: publishes to both NuGet.org and GitHub Packages and creates a GitHub Release whose notes come from the matching ChangeLog section
- Localization scripts consolidated under `tools/` with stricter checks (word-list keys, README coverage, NuGet README sync)
- test / aot workflows narrowed to main branches plus related paths, with new platform matrices and localization gates

---

## v1.4.2026.0802 (2026-08-02)

### New Features
- **Apache Doris Compatibility**: Auto-detect Apache Doris analytical database, new `Doris` enum in `DatabaseType`
- **EF Core Database Creation**: `MySqlDatabaseCreator` implements `Create/Delete`, making `EnsureCreated` usable; `Exists` queries `information_schema.SCHEMATA` to avoid mis-detection from pooled stale connections
- **Value-Array Batch Binding**: New `ExecuteBatchValues`/`ExecuteBatchValuesAsync` on `MySqlCommand` for zero dictionary/parameter-object allocation in bulk imports

### Security
- **Packet Size Limit**: Enhanced packet size upper-bound detection to prevent OOM from malicious oversized packets

### Bug Fixes
- **[fix] Compression protocol overhaul**: `UseCompression=true` never actually worked; this release fixes 5 stacked defects (missing 4-byte plain frame header on compressed payload, DEFLATE→zlib matching MySQL protocol, unified compressed row reading, cross-packet fragmentation support, whole-chain compression) with new `CompressionTests` + `ZlibCodecTests`
- **[fix] Pool config pollution**: `CreatePool` clones connection string snapshot so `ChangeDatabase` can't corrupt shared pool config
- **[fix] `MySqlDataSource` public constructor**: was internal and unusable; also fixed `CreateCommand` InvalidCastException on `DbCommandWrapper` cast
- **[fix] Auto-reconnect restricted to read statements** (SELECT/SHOW/DESC/EXPLAIN); DML no longer retried to avoid duplicate writes
- **[fix] `SerializeValue` datetime uses InvariantCulture** to avoid invalid SQL literals from culture-specific separators
- **[fix] `MySqlCommand.Cancel()` throws NotSupportedException** instead of silent no-op
- **[fix] OwnerPacket Dispose on send paths** returns ArrayPool buffers, avoiding buffer leaks in batch scenarios

### Performance
- `ReadModelsAsync<T>` caches compiled property setter delegates, eliminating per-row reflection (10k-row entity mapping 6.93ms→6.66ms)
- Binary row reading reuses null_bitmap buffer, eliminating per-row allocation
- `GetOrdinal` column-name→index mapping cache, eliminating O(n) lookup and delegate allocation
- Compression send path pools MemoryStream + GetBuffer, eliminating two allocations per packet
- OwnerPacket Dispose on precompile/compression paths returns ArrayPool memory
- **Value-array bulk import**: `SqlClient` adds value-array batch core (`ExecuteStatementValuesAsync`); `MySqlBulkCopy` builds `Object?[]` per row, eliminating per-row `Dictionary` and parameter object allocations (~74.8% lower allocation for 100k rows); fixed `@name` not replaced with `?` causing NULL user-variable binding

### Architecture
- `MySqlCommand.DisposeAsync` truly asynchronously closes prepared statements instead of blocking Dispose on network IO
- `MySqlPool` synchronous lease rebuilds idle-over-threshold connections, consistent with async PING validation path

### Code Hygiene
- Cleaned empty if in `GetColumnsAsync`, dead comments in `MySqlFieldCodec`, indentation in `ExecuteBatch*Async`

---

## v1.3.2026.0702 (2026-07-02)

### New Features
- **Unix Socket**: Unix Domain Socket local connection support with zero TCP overhead on Linux
- **Compression Protocol**: zlib/zstd protocol-level compression to significantly reduce bandwidth
- **WebAuthn Authentication**: MySQL 8.4+ `authentication_webauthn` (FIDO2) passwordless authentication
- **MySqlBulkCopy**: Full `MySqlBulkCopy` bulk import API with DataTable / IDataReader data sources
- **DbDataSource**: New `MySqlDataSource` for dependency-injection-style data source management
- **Spatial Data Types**: MySQL Geometry type support with `MySqlGeometry` WKB wrapper
- **Aurora / CloudSQL Compatibility**: Auto-detect AWS Aurora and GCP Cloud SQL, enhanced cloud database support

### Connection Pool Enhancements
- **Lifetime Management**: New `ConnectionLifeTime` parameter for periodic connection recycling
- **Idle Validation**: New `ConnectionIdleTime` / `ValidationInterval` parameters for idle connection health checks
- **Configurable Parameters**: `MinPoolSize` / `MaxPoolSize` and other pool parameters fully configurable via connection string

### Schema Extensions
- **Extended Metadata**: Enhanced `GetSchema` with index, foreign key, and extended metadata queries

### Performance & Testing
- **Benchmark Refresh**: Re-ran all performance benchmarks with updated Pipeline(tx) batch DML data
- **Test Coverage**: Significant unit test additions covering core components and edge cases

### Bug Fixes
- **[fix]** Fixed read packet timeout during batch insert operations
- **[fix]** Fixed two existing test failures caused by connection pool refactoring

---

## v1.2.2026.0601 (2026-06-01)

### Tracing & Observability
- **ITracerFeature Support**: MySqlClientFactory implements ITracerFeature with Tracer enabled by default for enhanced observability
- **Secure Tracing**: MySqlPoolManager trace parameters minimized to Server/Database to prevent sensitive data leaks
- **Debug Tracing**: SqlClient.PingAsync adds tracing and exception logging in DEBUG mode for easier diagnostics

---

## v1.1.2026.0501 (2026-05-01)

### Connection Stability
- **Auto-Reconnect**: Automatic reconnect/retry on network disconnection for long-lived connections
- **Concurrency Fix**: Fixed MySqlConnection thread-safety issues and 3-byte integer read ordering
- **Empty Password**: Fixed NullReferenceException when connecting with an empty password

### Timeout Management
- **Command Timeout Inheritance**: MySqlCommand timeout auto-inherits from connection; DataReader read timeout is flexible
- **Timeout Recovery**: MySqlDataReader restores original timeout after reading, preventing side effects

### Connection & Resource Management
- **Buffer Reuse**: Optimized connection release to reuse protocol header buffers, reducing allocations
- **Database Switching**: Optimized database switching logic and resource cleanup on connection close
- **Server Info Cache**: Refactored MySqlPool server info cache to reduce redundant queries
- **Parameter Binding Refactor**: Refactored MySqlCommand parameter binding for better SQL parse compatibility
- **Protocol Packet Logging**: Added protocol packet send/receive logging for easier diagnostics

---

## v1.0 (2026-03-01)

### Features
- Full ADO.NET implementation: MySqlConnection, MySqlCommand, MySqlDataReader, MySqlParameter, MySqlTransaction
- MySQL client SSL/TLS secure connections
- Parameterized queries with named parameters and positional mapping
- Transaction commit, rollback, and auto-rollback
- Multi-statement and multi-result-set parsing
- GetSchema metadata queries for full ADO.NET compatibility
- MySqlDataAdapter with async operations and events
- Stored procedure parameter support
- .NET 6.0+ DbBatch API
- Server-side prepared statements (PrepareStatement) with binary parameter binding
- Pipeline batch execution for dramatically improved batch performance
- ChangeDatabase mechanism with SetDatabaseAsync API
- Client heartbeat to prevent connection timeout
- Read timeout control for MySQL client
- Async connection acquisition with heartbeat detection
- MySQL Binlog subscription and event parsing
- Full async/await: all core operations support async with CancellationToken
- EF Core Provider for full MySQL integration
- EF6 adapter layer with type mapping, migrations, etc.
- OceanBase and TiDB database auto-detection
- Multiple MySQL protocol commands via SqlClient
- Cross-platform: .NET Framework 4.5 / 4.6.1, .NET Standard 2.0 / 2.1, .NET 6.0 / 8.0 / 10.0

### Optimizations
- Buffer-optimized response packet parsing to reduce GC
- BufferedReader for streaming large packets
- Frame size limit on BufferedReader to avoid reading excess data
- SpanReader for improved protocol parsing efficiency
- Connection management and authentication flow optimizations
- SqlClient connection and memory management improvements
- WelcomeMessage handshake packet refactoring
- MySqlColumn field parsing refactoring for better reusability
- MySQL type system refactoring with BLOB/TEXT auto-mapping
- MySQL field codec refactoring for unified protocol parsing
- Response → ServerPacket rename and sync
- ServerPacket resource disposal to prevent memory leaks
- SqlClient protocol handling and error parsing optimizations
- Tracing on client open/close with exception logging
- Network stream reset to clean up unprocessed data
- Connection pool borrow: clear unread network stream data
- Configuration parameters prioritize cached pool variables
- SpanReader pass-by-ref fix and parameter packet construction simplification
- MySqlCommand parameter ordering and SQL parse compatibility
- Connection string assertion refactored to property-level validation
- NuGet package metadata and tags optimization

### Bug Fixes
- Fixed ReadZero causing password login failure
- Precise length reading to prevent incomplete data from network issues
- Convert.To*() replacement for direct type casts; fixed cross-type conversion in MySqlDataReader.GetXxx
- Fixed Bit type parsing
- Enabled ReadExactly for complete data reads

### Testing
- All unit tests passing
- Dynamic temporary tables for test isolation and robustness
- Enhanced Authentication testability with supplementary unit tests
- Concurrency isolation improvements and coverage increases
- Batch operation performance benchmarks
- Three-driver comparison and full-operation batch benchmarks
- Core component unit test additions

### Documentation
- Architecture documentation and user manual
- Consolidated documentation: feature descriptions in Readme.MD, design details in architecture docs
- Performance test documentation and benchmark sizing optimization

### Compatibility
- Zero third-party dependencies (only NewLife.Core)
- .NET Framework 4.5 through .NET 10 cross-platform support
