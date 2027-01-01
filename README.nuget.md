<!-- generated from README.md by tools/sync-readme-package.ps1; do not edit -->

# NewLife.MySql — Pure C# High-Performance MySQL Driver

[![AOT](https://github.com/NewLifeX/NewLife.MySql/actions/workflows/aot.yml/badge.svg?label=AOT)](https://github.com/NewLifeX/NewLife.MySql/actions/workflows/aot.yml)
![GitHub License](https://img.shields.io/github/license/NewLifeX/NewLife.MySql?logo=github)
![NuGet Downloads](https://img.shields.io/nuget/dt/NewLife.MySql?logo=nuget)
![NuGet](https://img.shields.io/nuget/v/NewLife.MySql?logo=nuget)
![NuGet prerelease](https://img.shields.io/nuget/vpre/NewLife.MySql?label=dev%20nuget&logo=nuget)
[![test](https://github.com/NewLifeX/NewLife.MySql/actions/workflows/test.yml/badge.svg?branch=master)](https://github.com/NewLifeX/NewLife.MySql/actions/workflows/test.yml)
[![locales](https://img.shields.io/badge/locales-11-2ea44f?logo=dotnet)](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/多语言本地化.md)
![platform](https://img.shields.io/badge/platform-Windows%20%7C%20Linux%20%7C%20macOS%20%7C%20Android%20%7C%20iOS-blue)
![arch](https://img.shields.io/badge/arch-x64%20%7C%20arm64%20%7C%20loongarch64%20%7C%20riscv64%20%7C%20s390x-orange)
[![contributors](https://img.shields.io/github/contributors/NewLifeX/NewLife.MySql?logo=github)](https://github.com/NewLifeX/NewLife.MySql/graphs/contributors)


<!-- lang:start -->
🌐 [简体中文](https://github.com/NewLifeX/NewLife.MySql/blob/master/README.zh-CN.md) | [繁體中文](https://github.com/NewLifeX/NewLife.MySql/blob/master/README.zh-TW.md) | [Español](https://github.com/NewLifeX/NewLife.MySql/blob/master/README.es.md) | [Deutsch](https://github.com/NewLifeX/NewLife.MySql/blob/master/README.de.md) | [日本語](https://github.com/NewLifeX/NewLife.MySql/blob/master/README.ja.md) | [Français](https://github.com/NewLifeX/NewLife.MySql/blob/master/README.fr.md) | [Português](https://github.com/NewLifeX/NewLife.MySql/blob/master/README.pt.md) | [Русский](https://github.com/NewLifeX/NewLife.MySql/blob/master/README.ru.md) | [한국어](https://github.com/NewLifeX/NewLife.MySql/blob/master/README.ko.md) | [العربية](https://github.com/NewLifeX/NewLife.MySql/blob/master/README.ar.md)
<!-- lang:end -->

**NewLife.MySql** is a pure C# MySQL client driver from the NewLife team. Built on the standard ADO.NET interfaces, it implements the MySQL protocol layer (Protocol Version 10) directly over TCP. It depends only on `NewLife.Core`, with **zero third-party dependencies**, **true end-to-end async**, and an **MIT license** for worry-free commercial use.

Its **Pipelined Batch Execution** (Pipeline) cuts 1,000-row batch writes from 2,473 ms to 70 ms in local tests (35× vs a row-by-row autocommit baseline); the gain grows with batch size and network latency, making it a good fit for bulk data operations and domestic (信创) replacement scenarios.

---

## Design Goals

| Goal | Description |
|------|------|
| **Lightweight and minimal** | Only standard ADO.NET CRUD, transactions, parameterized queries, stored procedures, and batch operations |
| **High performance** | Zero extra memory allocations (`ArrayPool` / `OwnerPacket`), true async I/O, pipelined batch execution |
| **Pure domestic (Chinese) stack** | Core code is fully self-controlled under the MIT license with no copyleft obligations, suitable for 信创 environments |
| **Big-data friendly** | Dictionary parameter sets / array binding / pipelining / multi-row VALUES / DbBatch, covering everything from tens of thousands to millions of rows |
| **Broad compatibility** | `net45` ~ `net11` across all versions, MySQL 5.x ~ 9.0+, compatible with OceanBase / TiDB / Doris / Aurora / CloudSQL, and NativeAOT support on `net8.0+` |

## Core Features

| Feature | Description |
|------|------|
| Connection management | MySQL 5.x / 8.0 / 9.0+, multiple authentication methods: `mysql_native_password` + `caching_sha2_password` + `authentication_webauthn` |
| Unix Socket | Supports Unix Domain Socket local connections with zero TCP overhead |
| Compression protocol | Supports zlib compressed transport (`UseCompression`) and optional zstd via the `NewLife.MySql.Zstd` package |
| Query execution | `ExecuteReader` / `ExecuteScalar` / `ExecuteNonQuery`, complete ADO.NET interfaces |
| Parameterized queries | Client-side parameter substitution with `@parameter-name` syntax and automatic escaping to prevent injection |
| Prepared statements | `Prepare()` uses the `COM_STMT_PREPARE` binary protocol, with an optional global `UseServerPrepare` switch |
| Batch operations | `ExecuteBatch` / `ExecuteArrayBatch` / pipelining / multi-row VALUES / DbBatch / `MySqlBulkCopy` |
| Pipelined execution | `Pipeline=true` sends in batch and receives in batch, with only one network round trip: 35× for 1,000-row batches in local tests; the gain grows with batch size and network latency |
| Transactions | `BeginTransaction` / `Commit` / `Rollback`, four isolation levels, automatic rollback |
| Stored procedures | `CommandType.StoredProcedure`, supports IN/OUT parameters |
| SSL/TLS | `SslMode=Preferred/Required`, supports TLS 1.2/1.3 |
| Connection pooling | Enabled by default, pooled per connection string, configurable lifetime and idle validation, automatic health checks and recycling |
| Async methods | Full-chain `async/await`: `OpenAsync` / `ExecuteReaderAsync` / `ReadAsync`, etc. |
| Schema queries | Metadata such as Tables / Columns / Indexes / Databases, plus extended index/foreign-key queries |
| DbDataSource | .NET 7+ style `MySqlDataSource`, supports dependency injection |
| Tracing | Built-in `ActivitySource` instrumentation (source name `NewLife.MySql`), emitting Open / Execute / Commit / Rollback spans that follow the OpenTelemetry stable semantic conventions, with zero overhead when there are no subscribers |
| DbBatch | .NET 6+ standard ADO.NET batch API |
| Spatial data | MySQL Geometry types, `MySqlGeometry` WKB wrapper |
| EF Core | Supported through the separate `NewLife.MySql.EntityFrameworkCore` package |
| XCode integration | Auto-registered through `MySqlClientFactory`, seamlessly integrating with the XCode ORM |

---

## Highlights

### 🚀 Pipelined Batch Execution (Pipeline)

An innovative pipelined mode based on the `COM_STMT_PREPARE + COM_STMT_EXECUTE` binary protocol:

- **Phase 1**: Build and send all EXECUTE packets in batch, flushing only the last packet
- **Phase 2**: Read all OK/Error responses in order in batch, accumulating the affected row count
- The TCP stack coalesces small packets (Nagle algorithm), so there is only one network round trip

**Measured data** (.NET 10 + MySQL 8.0.26 localhost, pipelining + transaction vs row-by-row autocommit baseline):

| Scenario | Row-by-row baseline | Pipeline(tx) | Speedup |
|------|------:|------:|------:|
| 100-row INSERT | 244ms | 20ms | 12.2× |
| 1,000-row INSERT | 2,473ms | 70ms | **35.3×** |

**Three-driver performance data** (10,000-row batch operations):

| Operation | NewLife Pipeline + array binding (tx) | MySql.Data prepared loop (tx) | MySqlConnector prepared loop (tx) |
|------|------:|------:|------:|
| INSERT | 814ms | 1,089ms | 1,135ms |
| UPDATE | 856ms | 1,151ms | 1,196ms |
| DELETE | 816ms | 1,091ms | 1,126ms |

> Thousands of rows already achieve a **35×** speedup on a local LAN; the benefit grows with batch size and network latency. MySql.Data and MySqlConnector have no equivalent array-binding/pipelined batch API, so their figures use a prepared-statement loop inside a transaction; `MySqlBatch`/`AllowBatch` multi-statement paths were not part of this test. See the [Performance Test Report](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/性能测试报告.md) for detailed data and methodology.

### 📊 Read Path and Trade-offs

**Read-path performance** (10,000 rows, ms, lower is better; NewLife uses the driver's built-in `ReadTableAsync`/`ReadModelsAsync`, while the other two go through the same NewLife `DbTable` helper over their ADO.NET readers):

| Scenario | NewLife | MySql.Data | MySqlConnector | Note |
|------|------:|------:|------:|------|
| BulkRead | **6.61** | 9.11 | 6.98 | 5% lower than MySqlConnector, 27% lower than MySql.Data |
| DbTable fill | **6.67** | 22.34 | 6.95 | 4% lower than MySqlConnector, 70% lower than MySql.Data |
| Entity mapping (ReadModels) | **6.72** | 24.38 | 10.01 | 33% lower than MySqlConnector, 72% lower than MySql.Data |
| Row-by-row point query | 1,181 | 1,374 | **1,141** | 3.5% higher than MySqlConnector, 14% lower than MySql.Data |

> MySqlConnector is a mature, high-performance driver and a strong general-purpose choice; these numbers come from one local environment and should be validated against your own schema and network. Full methodology: [Performance Test Report](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/性能测试报告.md).

**Choosing a driver**

| If your priority is... | Suggested driver |
|------|------|
| High-volume batch DML, built-in entity materialization, net45 targets, or domestic database adaptation | NewLife.MySql |
| The broadest community and ORM/tooling ecosystem, with excellent all-round performance | MySqlConnector |
| Oracle commercial support and official certification | MySql.Data |

All three drivers are suitable for production. Benchmark differences depend on hardware, network, schema, and workload.

### 🔧 Six Batch Operation Options

| Option | API | Use case |
|------|-----|---------|
| Dictionary parameter sets | `ExecuteBatch` | Dynamic parameters supplied by a collection |
| Value array binding | `ExecuteBatchValues` | Bulk import (`MySqlBulkCopy` internals), zero dictionary/parameter object allocations |
| Array binding | `ExecuteArrayBatch` | Large-volume DML, Oracle style |
| Pipelining | `Pipeline=true` | Tens of thousands / hundreds of thousands of rows, cross-data-center |
| Multi-row VALUES | Concatenated SQL | Pure INSERT batches |
| DbBatch (.NET 6+) | `CreateBatch` | Mixed batches of different SQL statements |

### 🛡️ Zero Third-Party Dependencies

Depends only on `NewLife.Core` (also from the NewLife team) under the MIT license with no copyleft obligations. It is suitable for commercial use, 信创 environments, and scenarios with strict security audits.

### ⚡ Extreme Performance Optimizations

- `ArrayPool<T>` + `OwnerPacket` for zero extra allocations
- Fully pooled `Pool.StringBuilder` / `Pool.MemoryStream`
- Full-chain `async/await`, with no `sync-over-async` anti-pattern
- Lean protocol parsing that reads only the necessary fields

### 🌐 Broad Compatibility

- **Frameworks**: `net45` / `net461` / `netstandard2.0` / `netstandard2.1` / `net6.0` / `net8.0` / `net10.0` / `net11.0`
- **NativeAOT**: `net8.0+` supports trimming and NativeAOT (`IsAotCompatible`, with an `AotSmoke` smoke test and a CI RID + trim-mode matrix for regression protection; required win-x64 / linux-x64 / linux-arm64; partial/full trim and LoongArch linux-la64 are covered during an observation period), see [AOT Compatibility Assessment](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/AOT兼容性评估.md)
- **MySQL**: 5.5 ~ 9.0+, `mysql_native_password` + `caching_sha2_password`
- **Compatible databases**: OceanBase, TiDB, Doris (auto-detect), Aurora / CloudSQL (cloud databases), MariaDB (basic)
- **Conditional compilation**: automatically selects the optimal implementation per framework

---

## Feature Comparison

All three drivers are actively maintained and production-ready. "—" means no built-in equivalent, not a defect. Capabilities were checked against each project's source and documentation (2026-11).

| Feature | NewLife.MySql | MySqlConnector | MySql.Data (Oracle) |
|------|:---:|:---:|:---:|
| **Maintainer / community** | NewLife team, focused ecosystem | Open-source community, broad adoption | Oracle, commercial support |
| **License** | **MIT** | MIT | GPLv2 + FOSS exception, or commercial license |
| **Package dependencies** | **1** (NewLife.Core) | 1~4 (varies by target) | 5~6 |
| **Target frameworks** | net45~net11 | net462~net11 | net462~net11 |
| **True async I/O** | ✅ | ✅ | ✅ (8.0.33+) |
| **Pipelined prepared-statement batch** | ✅ `Pipeline` + array binding | — (`MySqlBatch` concatenates commands) | — (`AllowBatch` multi-statement) |
| **Dictionary parameter-set batch** | ✅ | — | — |
| **Array-bound batch** | ✅ | — | — |
| **DbBatch (.NET 6+)** | ✅ | ✅ | — |
| **DbDataSource (.NET 7+)** | ✅ | ✅ | — |
| **DataAdapter** | ✅ | ✅ (sync only) | ✅ |
| **Bulk import** | ✅ MySqlBulkCopy | ✅ MySqlBulkCopy | ✅ MySqlBulkLoader |
| **WebAuthn authentication** | ✅ | — | ✅ |
| **Unix socket** | ✅ | ✅ | ✅ |
| **Compression** | ✅ zlib + optional zstd | ✅ zlib; zstd on .NET 11 | ✅ zlib |
| **OpenTelemetry tracing** | ✅ built-in | ✅ built-in | ✅ separate package (8.1+) |
| **EF Core / EF6** | ✅ both, self-developed | ✅ EF Core via Pomelo | ✅ official |
| **NativeAOT (net8.0+)** | ✅ | ✅ | — |
| **XCode ORM integration** | ✅ | — | — |
| **Domestic DB auto-detection (OceanBase/TiDB/Doris)** | ✅ | — (works as MySQL-compatible) | — (works as MySQL-compatible) |

> Dependency counts come from NuGet metadata (2026-11). Fewer dependencies reduce audit surface; more dependencies may bring additional capabilities. For the complete feature and architecture analysis, see [Architecture](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/架构设计.md) and [Competitor Analysis](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/竞品分析报告.md).

---

## Installation

```shell
dotnet add package NewLife.MySql
```

```xml
<PackageReference Include="NewLife.MySql" Version="1.0.*" />
```

For zstd compression, also install the optional package and select the algorithm:

```shell
dotnet add package NewLife.MySql.Zstd
```

```csharp
using NewLife.MySql.Zstd;
ZstdCompression.Use();
```

```
UseCompression=true;CompressionAlgorithm=zstd
```

---

## Quick Start

### Connection String

```
Server=localhost;Port=3306;Database=mydb;User Id=root;******;
```

| Parameter | Aliases | Default | Description |
|------|------|--------|------|
| Server | DataSource, Data Source | - | Server address |
| Port | - | 3306 | Port number |
| Database | - | - | Database name |
| UserID | Uid, User Id, User | - | Username |
| Password | Pass, Pwd | - | Password |
| ConnectionTimeout | Connection Timeout | 15 | Connection timeout (seconds) |
| CommandTimeout | Default Command Timeout | 30 | Command timeout (seconds) |
| SslMode | Ssl Mode | Preferred | SSL mode (None/Preferred/Required/VerifyCA/VerifyFull/VerifyIdentity) |
| UseServerPrepare | Use Server Prepare | false | Global server-side prepare switch |
| Pipeline | Pipelining | false | Pipelined execution switch |

### Opening a Connection

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=mydb;User Id=root;******;");
conn.Open();
// The connection is closed automatically and returned to the pool when the using scope ends
```

### Querying a Result Set

```csharp
using var conn = new MySqlConnection(connStr);
conn.Open();

using var cmd = new MySqlCommand(conn, "SELECT id, name, age FROM users WHERE age > 18");
using var reader = cmd.ExecuteReader();

while (reader.Read())
{
    var id = reader.GetInt64(0);
    var name = reader.GetString(1);
    var age = reader.GetInt64(2);
    Console.WriteLine($"{id}: {name}, {age}");
}
```

### Querying a Scalar

```csharp
using var cmd = new MySqlCommand(conn, "SELECT COUNT(*) FROM users");
var count = cmd.ExecuteScalar();
```

### Executing DML

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES('Tom', 25)");
var affectedRows = cmd.ExecuteNonQuery();

// Shortcut
var rows = conn.ExecuteNonQuery("DELETE FROM logs WHERE created < '2024-01-01'");
```

---

## Parameterized Queries

Use the `@parameter-name` syntax to bind parameters; values are escaped automatically to prevent injection:

```csharp
using var cmd = new MySqlCommand(conn, "SELECT * FROM users WHERE name = @name AND age > @age");
cmd.Parameters.AddWithValue("name", "Tom");
cmd.Parameters.AddWithValue("age", 18);

using var reader = cmd.ExecuteReader();
while (reader.Read())
{
    Console.WriteLine(reader.GetString(0));
}
```

```csharp
// Parameterized insert
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age, created) VALUES(@name, @age, @dt)");
cmd.Parameters.AddWithValue("name", "Alice");
cmd.Parameters.AddWithValue("age", 30);
cmd.Parameters.AddWithValue("dt", DateTime.Now);
cmd.ExecuteNonQuery();
```

```csharp
// Passing NULL values
cmd.Parameters.AddWithValue("email", DBNull.Value);
```

**Supported parameter types**:

| .NET Type | SQL Literal Example |
|-----------|---------------|
| `String` | `'hello'` (special characters escaped automatically) |
| `Int32` / `Int64` and other numeric types | `42` |
| `Boolean` | `1` or `0` |
| `DateTime` | `'2025-07-01 12:30:00'` |
| `Byte[]` | `X'CAFE'` |
| `MySqlGeometry` | WKB-format geometry data |
| `Guid` | `'01234567-89ab-cdef-...'` |
| `Enum` | Converted to a number |
| `null` / `DBNull.Value` | `NULL` |

---

## Transactions

```csharp
using var conn = new MySqlConnection(connStr);
conn.Open();

using var tr = conn.BeginTransaction();
try
{
    conn.ExecuteNonQuery("INSERT INTO orders(product, qty) VALUES('Widget', 10)");
    conn.ExecuteNonQuery("UPDATE inventory SET qty = qty - 10 WHERE product = 'Widget'");
    tr.Commit();
}
catch
{
    tr.Rollback();
    throw;
}
```

Four isolation levels are supported: `ReadUncommitted` / `ReadCommitted` / `RepeatableRead` (default) / `Serializable`

```csharp
using var tr = conn.BeginTransaction(IsolationLevel.ReadCommitted);
```

If a transaction is disposed without being committed or rolled back, it rolls back automatically.

---

## Stored Procedures

```csharp
using var cmd = new MySqlCommand { Connection = conn, CommandType = CommandType.StoredProcedure };
cmd.CommandText = "my_proc";
cmd.Parameters.AddWithValue("p_id", 1);

var outParam = new MySqlParameter { ParameterName = "p_result", Direction = ParameterDirection.Output };
cmd.Parameters.Add(outParam);

cmd.ExecuteNonQuery();
var result = outParam.Value; // Output parameter value
```

---

## Prepared Statements

Use `Prepare()` to compile the SQL on the server; subsequent executions use the binary protocol:

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES(@name, @age)");
cmd.Parameters.AddWithValue("name", "Tom");
cmd.Parameters.AddWithValue("age", 25);

cmd.Prepare(); // Server-side prepare

cmd.ExecuteNonQuery(); // First execution

// Execute again after changing parameters (no recompilation needed)
cmd.Parameters[0].Value = "Jerry";
cmd.Parameters[1].Value = 30;
cmd.ExecuteNonQuery();
```

You can also enable it globally through the connection string, so that every parameterized query uses the binary protocol automatically:

```
UseServerPrepare=true;
```

---

## Batch Operations

### Option A: Dictionary Parameter Sets

Execute the same SQL with multiple sets of parameters bound; prepared internally and automatically:

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES(@name, @age)");
cmd.Parameters.AddWithValue("name", "");
cmd.Parameters.AddWithValue("age", 0);

var paramSets = new List<IDictionary<String, Object?>>
{
    new Dictionary<String, Object?> { ["name"] = "Alice", ["age"] = 25 },
    new Dictionary<String, Object?> { ["name"] = "Bob", ["age"] = 30 },
    new Dictionary<String, Object?> { ["name"] = "Charlie", ["age"] = 22 },
};
var totalAffected = cmd.ExecuteBatch(paramSets);
// or await cmd.ExecuteBatchAsync(paramSets);
```

### Option B: Array Binding (Oracle style)

Set parameter values to arrays and specify the execution count:

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES(@name, @age)");
cmd.Parameters.AddWithValue("name", new[] { "Alice", "Bob", "Charlie" });
cmd.Parameters.AddWithValue("age", new[] { 25, 30, 22 });

var totalAffected = cmd.ExecuteArrayBatch(3);
// or await cmd.ExecuteArrayBatchAsync(3);
```

### Option C: Pipelined Execution

Enable `Pipeline=true` in the connection string to send in batch and receive in batch with only one network round trip:

```csharp
var connStr = "Server=localhost;Database=mydb;User Id=root;******;Pipeline=true;";
using var conn = new MySqlConnection(connStr);
conn.Open();

using var cmd = new MySqlCommand(conn, "UPDATE users SET age=@age WHERE name=@name");
cmd.Parameters.AddWithValue("age", agesArray);    // Int32[10000]
cmd.Parameters.AddWithValue("name", namesArray);   // String[10000]
var totalAffected = cmd.ExecuteArrayBatch(10000);
```

Pipelining works for INSERT / UPDATE / DELETE and can be combined with dictionary parameter sets or array binding. The higher the network latency (for example, across data centers), the greater the benefit.

### Option D: Multi-row VALUES

```csharp
var sql = "INSERT INTO users(name, age) VALUES('Alice', 25), ('Bob', 30), ('Charlie', 22)";
conn.ExecuteNonQuery(sql);
```

### Option E: DbBatch API (.NET 6+)

```csharp
var batch = conn.CreateBatch();
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X1', 10)"));
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X2', 20)"));
batch.BatchCommands.Add(new MySqlBatchCommand("UPDATE users SET age = age + 1 WHERE name = 'X1'"));

using var reader = batch.ExecuteReader();
```

---

## EF Core Support

The `NewLife.MySql.EntityFrameworkCore` package provides an EF Core database provider supporting .NET 6 / .NET 8 / .NET 10 / .NET 11.

```shell
dotnet add package NewLife.MySql.EntityFrameworkCore
```

```csharp
public class AppDbContext : DbContext
{
    public DbSet<User> Users { get; set; } = null!;

    public AppDbContext(DbContextOptions<AppDbContext> options) : base(options) { }

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<User>(entity =>
        {
            entity.ToTable("users");
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Name).HasMaxLength(100).IsRequired();
        });
    }
}

var options = new DbContextOptionsBuilder<AppDbContext>()
    .UseMySql("Server=localhost;Database=mydb;User Id=root;******;")
    .Options;

using var context = new AppDbContext(options);
```

**Supported features**:

| Feature | Description |
|------|------|
| Type mapping | Int / Long / String / DateTime / Decimal / Guid / Boolean / Byte[] |
| Query translation | LINQ → MySQL syntax (backticks, LIMIT/OFFSET) |
| Method translation | Contains / StartsWith / EndsWith / ToUpper / ToLower / Trim / Replace / Substring / Length |
| Member translation | DateTime.Year / Month / Day / Hour / Minute / Second |
| Migration support | CreateTable / AlterColumn / AddColumn / DropColumn / RenameTable / CreateIndex / DropIndex |
| Value generation strategy | AUTO_INCREMENT identity primary keys |

---

## SSL/TLS Encrypted Connections

```csharp
// Encrypt if the server supports it, otherwise use plaintext
var connStr = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Preferred;";

// Require encryption; throw if the server does not support it
var connStr2 = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Required;";
```

| SslMode | Behavior |
|---------|------|
| `None` / `Disabled` | Do not use SSL |
| `Preferred` | Prefer encryption, fall back to plaintext if unsupported (default) |
| `Required` | Force encryption |
| `VerifyCA` / `VerifyFull` / `VerifyIdentity` | Verify certificate chain and host name; throw on mismatch |

---

## Schema Information Queries

```csharp
var databases = conn.GetSchema("Databases");  // Database list
var tables = conn.GetSchema("Tables");         // Table list
var columns = conn.GetSchema("Columns");       // Column information
var indexes = conn.GetSchema("Indexes");       // Index information
```

---

## Async Methods

All core operations support asynchronous versions:

```csharp
using var conn = new MySqlConnection(connStr);
await conn.OpenAsync();

using var cmd = new MySqlCommand(conn, "SELECT * FROM users");
using var reader = await cmd.ExecuteReaderAsync();

while (await reader.ReadAsync())
{
    Console.WriteLine(reader.GetString(0));
}
```

---

## Tracing (OpenTelemetry)

The driver has built-in `ActivitySource` instrumentation (source name `NewLife.MySql`), emitting four kinds of spans: `Open` (connection), `Execute` (command, covering the reader lifetime), `Commit` / `Rollback` (transactions). Attributes follow the OpenTelemetry stable database semantic conventions (`db.system.name` / `db.query.text` / `server.address` / `error.type`, etc.). The OpenTelemetry SDK is supplied by the consumer; the driver adds no dependencies:

```csharp
using var tracerProvider = Sdk.CreateTracerProviderBuilder()
    .AddSource("NewLife.MySql")
    .AddOtlpExporter()
    .Build();
```

- **Scope**: `net6.0` and above; on lower versions and with no subscribers it is a zero-overhead no-op
- **Privacy note**: `db.query.text` records the command text; prefer parameterized queries so literals do not enter telemetry

---

## Connection Pool

The connection pool is enabled by default with no extra configuration needed. Each unique connection string maps to its own independent pool.

- Connections are taken from the pool automatically when opened
- Connections are returned automatically when closed (the TCP connection is not dropped)
- Invalid connections are removed automatically
- New connections are created on demand
- **Automatic reconnect after network disconnection**: retries automatically when a dropped connection is detected, improving stability in long-lived scenarios

### Connection Pool Parameters

| Parameter | Default | Description |
|------|--------|------|
| MinPoolSize | 0 | Minimum number of connections |
| MaxPoolSize | 100 | Maximum number of connections |
| ConnectionLifeTime | 0 | Connection lifetime (seconds); 0 means never expire |
| ConnectionIdleTime | 300 | Idle timeout (seconds); connections are reclaimed after it elapses |
| ValidationInterval | 30 | Idle validation interval (seconds) |
| PoolExpireTime | 600 | Idle expiration for the whole pool (seconds); `0` disables cleanup |

```csharp
var connStr = "Server=localhost;Database=mydb;...;MinPoolSize=5;MaxPoolSize=50;ConnectionLifeTime=3600;";
```

---

## XCode ORM Integration

Auto-registered as the MySQL driver for XCode through `MySqlClientFactory`:

```csharp
using XCode.DataAccessLayer;

DAL.AddConnStr("mysql", "Server=localhost;Database=mydb;User Id=root;******;", null, "MySql");

var dal = DAL.Create("mysql");
var tables = dal.Tables;
```

---

## Switching Databases

### ChangeDatabase (recommended)

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=db1;...");
conn.Open();
conn.ChangeDatabase("db2"); // Internally Close + Reopen
```

> ⚠️ Switching in the middle of a transaction is not supported (the transaction is lost); create an independent connection for each database.

### SqlClient.SetDatabaseAsync (low-level API)

```csharp
await conn.Client.SetDatabaseAsync("information_schema"); // COM_INIT_DB
```

Does not close the connection; only switches the server-side current database, suitable for temporary query scenarios.

---

## OceanBase / TiDB Support

The driver detects the database type automatically from the version string in the handshake packet; the connection method is exactly the same as for MySQL:

```csharp
// OceanBase
var connStr = "Server=oceanbase-host;Port=2881;Database=test;User Id=root;******;";
using var conn = new MySqlConnection(connStr);
conn.Open();
Console.WriteLine($"Database type: {conn.DatabaseType}");  // OceanBase

// TiDB
var connStr2 = "Server=tidb-host;Port=4000;Database=test;User Id=root;******;";
using var conn2 = new MySqlConnection(connStr2);
conn2.Open();
Console.WriteLine($"Database type: {conn2.DatabaseType}");  // TiDB
```

Basic SQL, transactions, parameterized queries, and batch operations are all compatible.

---

## Target Frameworks

| Framework | Description |
|------|------|
| `net45` / `net461` | .NET Framework, compatible with legacy projects |
| `netstandard2.0` / `netstandard2.1` | Cross-platform compatibility, supports async Dispose |
| `net6.0` | Additionally supports the DbBatch API |
| `net10.0` / `net11.0` | Latest .NET, optimal performance |

---

## NativeAOT Deployment

With the `net8.0+` target frameworks, the driver has passed real NativeAOT publish validation (local measurements and CI on win-x64 and linux-x64; all 27 smoke scenarios passed with 0 ILC warnings and the entity mapping path runs with `IsDynamicCodeSupported=False`). Publishing native binaries requires **no caller-side patches**; CI continuously guards against regressions across a RID matrix (win-x64 / linux-x64 / linux-arm64 / win-arm64 / osx-x64 / osx-arm64 / musl, plus a QEMU-emulated smoke test for LoongArch linux-la64) and across trim modes (`TrimMode=partial` and `full`; observation period for the latter two groups):

```xml
<PropertyGroup>
  <PublishAot>true</PublishAot>
</PropertyGroup>
```

```powershell
dotnet publish -c Release -r linux-x64
```

| Item | Content |
|------|------|
| Scope | `net8.0+`; `net6.0` requires an experimental switch, and earlier frameworks are not supported |
| Verified capabilities | Connection/authentication (including handshake connection attributes), sync and async queries, server-side prepare, batch (dictionary/array/value-array/pipelined), transactions, stored procedures, Schema metadata, DbDataSource, DataAdapter, MySqlBulkCopy, compression protocol, binlog subscription, tracing |
| Notes | The `MySqlDataAdapter` Fill/FillSchema/Update family carries `RequiresUnreferencedCode` annotations (matching `DbDataAdapter`); trimmed applications declare the preservation responsibility at the call site per System.Data semantics. Entity mapping (`ReadModelsAsync<T>`) branches at runtime: `Expression.Compile` on JIT, reflection on NativeAOT/trimmed builds — neither path needs the interpreter |
| Trimming modes | Apart from full-trim NativeAOT, `PublishTrimmed=true` with the .NET 8 default `TrimMode=partial` is verified (no IL warnings, smoke passes); see the `native-smoke-trim` CI job |
| Mobile | iOS enforces AOT and Android store publishing trims by default; the `MobileSmoke` sample can be run with `-p:MobileSmokeLinkMode=SdkOnly` to exercise real linker trimming |
| Detailed assessment | [AOT Compatibility Assessment](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/AOT兼容性评估.md) |

---

## Notes

1. **MySQL version**: 5.x and above supported, 8.0+ recommended
2. **Character encoding**: UTF-8 by default
3. **ChangeDatabase**: implemented via Close/Reopen; switching in the middle of a transaction is not supported, so use an independent connection
4. **Pipelined execution**: only for batch DML operations, not for SELECT queries

---

## Related Documentation

| Document | Description |
|------|------|
| [Requirements](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/需求文档.md) | Vision, core goals, feature directions |
| [Feature List](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/功能清单.md) | Three-dimensional status tracking of implementation/testing/comments |
| [Architecture](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/架构设计.md) | Architecture overview, protocol implementation, technology choices, design decisions, driver comparison |
| [Performance Test Report](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/性能测试报告.md) | Detailed benchmark data for batch writes and read paths |
| [Competitor Analysis](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/竞品分析报告.md) | Capability, positioning, strengths and gaps vs MySqlConnector and MySql.Data |
| [Changelog (中文)](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/ChangeLog.md) | Chinese release changelog |
| [Changelog (EN)](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/ChangeLog.en.md) | English release changelog |
| [简体中文 README](https://github.com/NewLifeX/NewLife.MySql/blob/master/README.zh-CN.md) | Chinese documentation, maintained in the same batch as this English version |
| [Migration Guide: MySql.Data → NL](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/迁移指南_MySqlData.md) | Steps and notes for migrating from the Oracle official driver |
| [Migration Guide: MySqlConnector → NL](https://github.com/NewLifeX/NewLife.MySql/blob/master/Doc/迁移指南_MySqlConnector.md) | Steps and notes for migrating from the mainstream community driver |

## Ecosystem Map

The NewLife ecosystem is layered by dependency, and each project is versioned and released independently. The map below is identical, word for word, in every NewLife repository; each project links to its code repository and its corresponding NuGet package.

| Project | What it does | Downloads |
| --- | --- | --- |
| **Foundation** | | |
| [NewLife.Core](https://github.com/NewLifeX/X) | Core foundation of the NewLife ecosystem: logging, configuration, caching, networking, serialization, scheduling, and APM tracing in one library, built for high performance and low allocations. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Core?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Core) |
| [NewLife.XCode](https://github.com/NewLifeX/NewLife.XCode) | High-performance .NET data middleware: multi-level caching, automatic sharding and partitioning, and strongly typed queries handle single tables with tens of billions of rows, across dozens of databases. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCode?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCode) |
| [NewLife.Net](https://github.com/NewLifeX/NewLife.Net) | High-performance .NET networking library with TCP/UDP and SRMP support, measured at 1.77M pps and 4M long-lived connections on a single machine. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Net?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Net) |
| [NewLife.Remoting](https://github.com/NewLifeX/NewLife.Remoting) | Unified .NET remote communication framework: SRMP, HTTP, and WebSocket carry RPC, streaming push, device command dispatch, and automatic updates. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Remoting?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Remoting) |
| [NewLife.Agent](https://github.com/NewLifeX/NewLife.Agent) | Cross-platform service framework for long-running .NET applications: install your program as a system service and get start/stop, monitoring, restart, and self-healing in one place. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Agent?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Agent) |
| [NewLife.Templates](https://github.com/NewLifeX/NewLife.Zero) | `dotnet new` template set for NewLife projects, covering admin dashboards, WebApi, data layers, background jobs, system daemons, and network services. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Templates?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Templates) |
| **Data Storage & Messaging** | | |
| [NewLife.Redis](https://github.com/NewLifeX/NewLife.Redis) | High-performance .NET Redis client with microsecond latency, built-in connection pooling and message queues, and support for Alibaba Cloud, Tencent Cloud, and Huawei Cloud Redis. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Redis?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Redis) |
| [NewLife.RocketMQ](https://github.com/NewLifeX/NewLife.RocketMQ) | Pure managed .NET RocketMQ client supporting both Remoting and gRPC, with zero third-party dependencies and compatibility with Apache RocketMQ and several cloud message queues. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.RocketMQ?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.RocketMQ) |
| [NewLife.MQTT](https://github.com/NewLifeX/NewLife.MQTT) | MQTT implementation with zero third-party dependencies: one package provides both client and broker, covers 3.1 through 5.0, and includes clustering, bridging, and a rules engine. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MQTT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MQTT) |
| [NewLife.NovaDb](https://github.com/NewLifeX/NewLife.NovaDb) | Pure C# hybrid database that runs embedded or networked: one engine combines relational, time-series, message-queue, and key-value storage, and backup or migration is as simple as copying a folder. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.NovaDb?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.NovaDb) |
| [NewLife.MySql](https://github.com/NewLifeX/NewLife.MySql) | Pure C# MySQL ADO.NET driver with zero third-party dependencies: pipelined batch writes and end-to-end async boost throughput, and it supports XCode and EF. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MySql?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MySql) |
| [NewLife.TDengine](https://github.com/NewLifeX/NewLife.TDengine) | Pure C# TDengine ADO.NET driver that selects REST, WebSocket, or native RPC by address; the first two need no native library on the machine. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.TDengine?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.TDengine) |
| [NewLife.Presto](https://github.com/NewLifeX/NewLife.Presto) | Pure C# ADO.NET driver with zero third-party dependencies: one package works with PrestoDB and Trino, is optimized for XCode first, and supports read-only EF Core and EF6. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Presto?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Presto) |
| **Web & Distributed** | | |
| [NewLife.Cube](https://github.com/NewLifeX/NewLife.Cube) | Rapid admin-backend infrastructure for .NET: define an entity and get a management console with user permissions and standard APIs, plus built-in SSO, an OAuth server, and multi-tenancy. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube) |
| [NewLife.Cube.Vue](https://github.com/NewLifeX/NewLife.Cube/tree/master/NewLife.Cube.Vue) | Cube's Vue 3 + Element Plus front-end skin: once the backend defines controllers and field metadata, you get working CRUD pages, with partial overrides and micro-frontend assembly. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.Vue?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.Vue) |
| [NewLife.Cube.React](https://github.com/NewLifeX/NewLife.Cube.React) | Cube's React 19 + Ant Design 6 front-end skin: list and form pages are generated from backend field metadata, and adding the package alongside NewLife.Cube delivers a complete admin console. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.React?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.React) |
| [Stardust](https://github.com/NewLifeX/Stardust) | Brings service discovery, configuration, monitoring, deployment, and gateways for distributed applications into one platform; applications join with two lines of code and nodes with one agent. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Stardust?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Stardust) |
| [AntJob](https://github.com/NewLifeX/AntJob) | Pure .NET distributed task scheduling and real-time data computation platform: large jobs split into parallel shards, failures retry automatically, and the business side only writes a Handler. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AntJob?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AntJob) |
| **AI, UI & Vision** | | |
| [NewLife.AI](https://github.com/NewLifeX/NewLife.AI) | Open-source AI foundation for .NET: a unified IChatClient interface connects to 47 model providers and offers function calling, MCP, multimodal, and multi-agent capabilities. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AI) |
| [ChatAI](https://github.com/NewLifeX/NewLife.AI/tree/master/NewLife.ChatAI) | Open-source standard web chat system and AI gateway built on NewLife.AI: multi-model chat, skills, and usage management, deployable standalone or embeddable in ASP.NET Core. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ChatAI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ChatAI) |
| [NewLife.Imaging](https://github.com/NewLifeX/NewLife.Imaging) | Pure managed .NET imaging foundation: multi-format encoding and decoding, pixel processing, and 2D rendering without system graphics components, with NativeAOT support. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Imaging?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Imaging) |
| [NewLife.UI](https://github.com/NewLifeX/NewLife.UI) | Cross-platform UI framework for industrial HMI, monitoring dashboards, and Xinchuang (domestic IT) office systems: pure managed UI trees, layout, styling, and input routing, preferring native bridges with self-drawing as fallback. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UI) |
| [NewLife.Vision](https://github.com/NewLifeX/NewLife.Vision) | Vision understanding library for .NET: turns pixels into searchable, decision-ready text, barcode, object, and face results, with swappable recognition engines. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Vision?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Vision) |
| [NewLife.ML](https://github.com/NewLifeX/NewLife.ML) | Tabular and streaming-data machine learning for .NET: load, train, save, and predict turn business tables into deployable models, while ONNX lets you reuse externally trained models. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ML?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ML) |
| **Industrial & IoT** | | |
| [NewLife.IoT](https://github.com/NewLifeX/NewLife.IoT) | IoT standard library: unified driver interfaces, thing models, and transport contracts decouple IoT platforms from hardware drivers, and common serial, TCP, and HTTP drivers are included. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IoT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IoT) |
| [NewLife.Modbus](https://github.com/NewLifeX/NewLife.Modbus) | Industrial Modbus protocol library with both master and slave, covering 19 function codes and TCP/UDP/RTU/ASCII transports, and merging contiguous addresses into batch reads. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Modbus?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Modbus) |
| [NewLife.Siemens](https://github.com/NewLifeX/NewLife.Siemens) | Siemens S7 protocol library: pure managed access to S7-200 through S7-1500, DB and I/O area read/write, a built-in PLC simulator, and it works as a standard IoT driver. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Siemens?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Siemens) |
| [NewLife.Omron](https://github.com/NewLifeX/NewLife.Omron) | Omron PLC protocol library: FINS/TCP, FINS/UDP, and HostLink cover Ethernet and serial models, with zero-dependency memory-area read/write and device monitoring. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Omron?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Omron) |
| [NewLife.Melsec](https://github.com/NewLifeX/NewLife.Melsec) | Mitsubishi PLC communication library: serial FxLinks plus MC and SLMP Ethernet frames cover FX, Q, and iQ-R series; pure managed with no commercial licensed library required. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Melsec?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Melsec) |
| [NewLife.Schneider](https://github.com/NewLifeX/NewLife.Schneider) | Schneider PLC communication driver: uses Modbus TCP to resolve native addresses such as %MW, %M, %I, and %QW, hiding protocol details behind tag-style reads and writes and automatic type conversion. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Schneider?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Schneider) |
| [NewLife.OPC](https://github.com/NewLifeX/NewLife.OPC) | OPC UA and OPC DA protocol driver: unifies both kinds of OPC servers behind the IoT point read/write interface, returning values with quality codes and timestamps for process control and manufacturing data acquisition. | [![OPC UA](https://img.shields.io/nuget/dt/NewLife.OpcUa?style=flat-square&logo=nuget&label=OPC%20UA)](https://www.nuget.org/packages/NewLife.OpcUa) [![OPC DA](https://img.shields.io/nuget/dt/NewLife.OpcDa?style=flat-square&logo=nuget&label=OPC%20DA)](https://www.nuget.org/packages/NewLife.OpcDa) |
| [NewLife.BACnet](https://github.com/NewLifeX/NewLife.BACnet) | BACnet/IP building-automation protocol stack: pure managed device discovery, property read/write, COV change subscriptions, and alarm handling, with both client and server roles and usable as an IoT platform driver. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.BACnet?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.BACnet) |
| [NewLife.LoRa](https://github.com/NewLifeX/NewLife.LoRa) | Full LoRaWAN network and application server stack in pure C#: connects Semtech gateways and handles OTAA/ABP joining, Class A/C downlink scheduling, and data persistence. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.LoRa?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.LoRa) |
| [ZeroIoT](https://github.com/NewLifeX/ZeroIoT) | Lightweight IoT platform and edge gateway: collects device data southbound through NewLife.IoT drivers, reports and receives control northbound over HTTP/MQTT, and works as a scaffold for custom platforms. | — |
| **Vehicle Telematics** | | |
| [NewLife.JT808](https://github.com/NewLifeX/NewLife.JT808) | End-to-end JT/T 808 vehicle positioning and monitoring: covers the 2011, 2013, and 2019 protocol versions with 70+ message bodies, plus a TCP gateway, web management, and consumer services. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT808?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT808) |
| [NewLife.JT809](https://github.com/NewLifeX/NewLife.JT809) | JT/T 809 platform-to-platform interconnect protocol: client and server for upper- and lower-level transport regulators, link encryption, and business messages from the 2011, 2013, and 2019 versions. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT809?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT809) |
| [NewLife.JT1078](https://github.com/NewLifeX/NewLife.JT1078) | JT/T 1078 in-vehicle video protocol: parses RTP and remuxes to FLV/fMP4, with TCP and UDP ingestion, HTTP/WebSocket live streaming, and recorded video playback. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT1078?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT1078) |
| **Domain Components** | | |
| [NewLife.Office](https://github.com/NewLifeX/NewLife.Office) | Open-source office document library for .NET with zero external dependencies: reads and writes Excel, Word, PPT, PDF, and more, and offers structural snapshots and anchor patches for AI editing. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Office?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Office) |
| [NewLife.Audio](https://github.com/NewLifeX/NewLife.Audio) | Cross-platform audio processing library for .NET: pure managed implementations where possible for codecs, DSP, speech preprocessing, and container I/O, with freely composable signal chains. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Audio?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Audio) |
| [NewLife.Video](https://github.com/NewLifeX/NewLife.Video) | A .NET video library for IoT surveillance and real-time streaming: frame-level APIs organize codecs, containers, and stream publishing, covering ONVIF, GB/T 28181, and other video scenarios. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Video?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Video) |
| [NewLife.Map](https://github.com/NewLifeX/NewLife.Map) | One IMap interface unifies Baidu, AMap, Tencent, Tianditu, and other geographic services, with coordinate conversion and multi-key circuit breaking built in, so switching providers needs no code changes. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Map?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Map) |
| [NewLife.IP](https://github.com/NewLifeX/NewLife.IP) | Server-side IPv4 geolocation library: offline lookups use memory-mapped binary search to avoid loading the whole table, online lookup is optional and cached, and data files update automatically. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IP?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IP) |
| [NewLife.Holiday](https://github.com/NewLifeX/NewLife.Holiday) | Offline Chinese holiday library for attendance, scheduling, and billing: built-in holiday and adjusted-workday data for past years, projections for future years, plus the lunar calendar and 24 solar terms. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Holiday?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Holiday) |
| **Tools & Products** | | |
| [CrazyCoder](https://github.com/NewLifeX/XCoder) | Cross-platform offline toolbox for developers and operators: code generation, network and industrial device debugging, encryption, regular expressions, text processing, and other everyday tools. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCoder?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCoder) |
| [NewLife.UnitTest](https://github.com/NewLifeX/NewLife.UnitTest) | xUnit test ordering library: run tests in source order or assign priority with the TestOrder attribute, so cases with dependencies execute as intended. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UnitTest?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UnitTest) |
| [XProxy](https://github.com/NewLifeX/XProxy) | Proxy server host: NAT port forwarding plus HTTP forward and reverse proxying in one process, installable as a system service, with hot configuration reload and NativeAOT support. | — |
| [GitCandy](https://github.com/NewLifeX/GitCandy) | Self-hosted Git platform out of the box: public and private repositories, team and personal permission levels, code browsing, Blame review, and operation auditing. | — |
| [LuckyClover](https://github.com/NewLifeX/LuckyClover) | .NET runtime installer that can start from an older host: automatically selects LTS/STS by OS and installs silently, covering older Windows and Linux. | — |

> Badges show each project's primary NuGet package; for OPC, the UA and DA packages are shown side by side. Other theme, extension, and satellite packages are on their NuGet pages. Additional components not listed here (Office extensions, protocol drivers, skins, and more) are available under the [NewLifeX organization](https://github.com/NewLifeX) and on [newlifex.com](https://newlifex.com).

## Team

<img src="https://newlifex.com/logo.png" width="48" align="right" alt="NewLife" />

Founded in 2002, the NewLife team has spent more than two decades focused on the .NET, IoT, and AI technology ecosystem, leads nearly 100 open-source projects (48 of them core projects in this map), and lives by the motto "learning has no seniority — mastery earns respect".

Its open-source projects span power, logistics and express delivery, healthcare, automotive electronics, industrial control, education, cross-border e-commerce, enterprise management, internet, big data, and Xinchuang (domestic IT innovation), providing integrated software and hardware solutions for these industries.

Open-source components have been downloaded <!--nuget-total:start-->6.97M<!--nuget-total:end--> times from NuGet (ecosystem-wide, as of 2026-12).

Website: https://newlifex.com · Open source organization: https://github.com/NewLifeX · NuGet: https://www.nuget.org/profiles/newlife

<details>
<summary>WeChat Official Account: 智能大石头 (scan to follow)</summary>

![智能大石头](https://newlifex.com/stone.jpg)

</details>

## License

This project is licensed under the [MIT](https://github.com/NewLifeX/NewLife.MySql/blob/master/LICENSE) license.
