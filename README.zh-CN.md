# NewLife.MySql — 纯国产高性能 MySQL 驱动

[![AOT](https://github.com/NewLifeX/NewLife.MySql/actions/workflows/aot.yml/badge.svg?label=AOT)](https://github.com/NewLifeX/NewLife.MySql/actions/workflows/aot.yml)
![GitHub License](https://img.shields.io/github/license/NewLifeX/NewLife.MySql?logo=github)
![NuGet Downloads](https://img.shields.io/nuget/dt/NewLife.MySql?logo=nuget)
![NuGet](https://img.shields.io/nuget/v/NewLife.MySql?logo=nuget)
![NuGet prerelease](https://img.shields.io/nuget/vpre/NewLife.MySql?label=dev%20nuget&logo=nuget)
[![test](https://github.com/NewLifeX/NewLife.MySql/actions/workflows/test.yml/badge.svg?branch=master)](https://github.com/NewLifeX/NewLife.MySql/actions/workflows/test.yml)
[![locales](https://img.shields.io/badge/locales-11-2ea44f?logo=dotnet)](Doc/多语言本地化.md)
![platform](https://img.shields.io/badge/platform-Windows%20%7C%20Linux%20%7C%20macOS%20%7C%20Android%20%7C%20iOS-blue)
![arch](https://img.shields.io/badge/arch-x64%20%7C%20arm64%20%7C%20loongarch64%20%7C%20riscv64%20%7C%20s390x-orange)
[![contributors](https://img.shields.io/github/contributors/NewLifeX/NewLife.MySql?logo=github)](https://github.com/NewLifeX/NewLife.MySql/graphs/contributors)


<!-- lang:start -->
🌐 [English](README.md) | [繁體中文](README.zh-TW.md) | [Español](README.es.md) | [Deutsch](README.de.md) | [日本語](README.ja.md) | [Français](README.fr.md) | [Português](README.pt.md) | [Русский](README.ru.md) | [한국어](README.ko.md) | [العربية](README.ar.md)
<!-- lang:end -->

**NewLife.MySql** 是新生命团队出品的纯国产 MySQL 客户端驱动，基于 ADO.NET 标准接口，直接通过 TCP 实现 MySQL 协议层（Protocol Version 10）。仅依赖 `NewLife.Core`，**零第三方依赖**、**全链路真异步**、**MIT 协议商用无忧**。

独创的**管道化批量执行**（Pipeline）在本机实测中把 1,000 行批量写入从 2,473ms 降到 70ms（相对逐行自动提交基线 35×）；批量越大、网络延迟越高，收益越明显，适合大数据批量操作与信创国产化替代场景。

> ℹ️ 本中文版与 [English README](README.md) 同批维护。

---

## 设计目标

| 目标 | 说明 |
|------|------|
| **轻量极简** | 只做 ADO.NET 标准的增删改查、事务、参数化查询、存储过程和批量操作 |
| **高性能** | 零额外内存分配（`ArrayPool` / `OwnerPacket`）、真异步 IO、管道化批量执行 |
| **纯国产** | 核心代码完全自主可控，MIT 许可、无 copyleft 义务，适合信创环境 |
| **大数据友好** | 字典参数集 / 数组绑定 / 管道化 / 多行 VALUES / DbBatch，覆盖万级到百万级行 |
| **广泛兼容** | `net45` ~ `net11` 全版本，MySQL 5.x ~ 9.0+，兼容 OceanBase / TiDB / Doris / Aurora / CloudSQL，`net8.0+` 支持 NativeAOT |

## 核心功能

| 功能 | 说明 |
|------|------|
| 连接管理 | MySQL 5.x / 8.0 / 9.0+，`mysql_native_password` + `caching_sha2_password` + `authentication_webauthn` 多认证 |
| Unix Socket | 支持 Unix Domain Socket 本地连接，零 TCP 开销 |
| 压缩协议 | 支持 zlib 压缩传输（`UseCompression`）；安装可选包 `NewLife.MySql.Zstd` 后支持 zstd |
| 查询执行 | `ExecuteReader` / `ExecuteScalar` / `ExecuteNonQuery`，完整 ADO.NET 接口 |
| 参数化查询 | 客户端参数替换，`@参数名` 语法，自动转义防注入 |
| 预编译语句 | `Prepare()` 走 `COM_STMT_PREPARE` 二进制协议，可选 `UseServerPrepare` 全局开关 |
| 批量操作 | `ExecuteBatch` / `ExecuteArrayBatch` / 管道化 / 多行 VALUES / DbBatch / `MySqlBulkCopy` |
| 管道化执行 | `Pipeline=true` 批量发送后批量接收，网络往返仅一次；本机实测千级行 35×，批量越大、网络延迟越高收益越明显 |
| 事务支持 | `BeginTransaction` / `Commit` / `Rollback`，四种隔离级别，自动回滚 |
| 存储过程 | `CommandType.StoredProcedure`，支持 IN/OUT 参数 |
| SSL/TLS | `SslMode=Preferred/Required`，支持 TLS 1.2/1.3 |
| 连接池 | 默认开启，按连接字符串分池，可配置存活期与空闲验活，自动健康检查与回收 |
| 异步方法 | 全链路 `async/await`，`OpenAsync` / `ExecuteReaderAsync` / `ReadAsync` 等 |
| Schema 查询 | Tables / Columns / Indexes / Databases 等元数据，扩展索引/外键查询 |
| DbDataSource | .NET 7+ 风格 `MySqlDataSource`，支持依赖注入 |
| 链路追踪 | 内置 `ActivitySource` 埋点（`AddSource("NewLife.MySql")`），输出 Open / Execute / Commit / Rollback 跨度，遵循 OpenTelemetry 稳定语义约定，无订阅时零开销 |
| DbBatch | .NET 6+ ADO.NET 标准批量 API |
| 空间数据 | MySQL Geometry 类型，`MySqlGeometry` WKB 封装 |
| EF Core | 通过 `NewLife.MySql.EntityFrameworkCore` 独立包支持 |
| XCode 集成 | 通过 `MySqlClientFactory` 自动注册，无缝对接 XCode ORM |

---

## 亮点特性

### 🚀 管道化批量执行（Pipeline）

独创的管道化模式，基于 `COM_STMT_PREPARE + COM_STMT_EXECUTE` 二进制协议：

- **Phase 1**：批量构建并发送所有 EXECUTE 包，仅最后一个包 Flush
- **Phase 2**：按顺序批量读取所有 OK/Error 响应，累加影响行数
- TCP 协议栈合并小包（Nagle 算法），网络往返仅一次

**实测数据**（.NET 10 + MySQL 8.0.26 本机，管道化+事务 vs 逐行自动提交基线）：

| 场景 | 逐行基线 | Pipeline(tx) | 加速比 |
|------|------:|------:|------:|
| 100 行 INSERT | 244ms | 20ms | 12.2× |
| 1,000 行 INSERT | 2,473ms | 70ms | **35.3×** |

**三驱动性能数据**（10,000 行批量操作）：

| 操作 | NewLife 管道+数组绑定（事务） | MySql.Data 预编译循环（事务） | MySqlConnector 预编译循环（事务） |
|------|------:|------:|------:|
| INSERT | 814ms | 1,089ms | 1,135ms |
| UPDATE | 856ms | 1,151ms | 1,196ms |
| DELETE | 816ms | 1,091ms | 1,126ms |

> 本机内网千级行已达 **35×** 加速，批量越大、网络延迟越高收益越明显。MySql.Data / MySqlConnector 没有等价的数组绑定/管道化批量 API，表中竞品数据为事务内预编译语句逐行执行；`MySqlBatch` / `AllowBatch` 多语句路径未纳入本项对比。详细数据与口径参见 [性能测试报告](Doc/性能测试报告.md)。

### 📊 读取路径与选型权衡

**读取性能**（10,000 行，ms，越小越好；NewLife 使用驱动内置的 `ReadTableAsync` / `ReadModelsAsync`，另外两个驱动通过同一个 NewLife `DbTable` 辅助类读取其 ADO.NET DataReader）：

| 场景 | NewLife | MySql.Data | MySqlConnector | 说明 |
|------|------:|------:|------:|------|
| 批量读取（BulkRead） | **6.61** | 9.11 | 6.98 | 较 Connector 低 5%，较 MySql.Data 低 27% |
| DbTable 填充 | **6.67** | 22.34 | 6.95 | 较 Connector 低 4%，较 MySql.Data 低 70% |
| 实体映射（ReadModels） | **6.72** | 24.38 | 10.01 | 较 Connector 低 33%，较 MySql.Data 低 72% |
| 逐行点查 | 1,181 | 1,374 | **1,141** | 较 Connector 高 3.5%，较 MySql.Data 低 14% |

> MySqlConnector 是成熟的高性能驱动，也是通用场景的优秀选择；以上数据来自单台本机环境，请以自己的表结构和网络复测为准。完整口径见 [性能测试报告](Doc/性能测试报告.md)。

**如何选择**

| 如果你的首要诉求是… | 建议选择 |
|------|------|
| 大批量 DML、驱动内置实体映射、net45 目标框架或国产数据库适配 | NewLife.MySql |
| 最大的社区与 ORM/工具生态、优秀的全场景性能 | MySqlConnector |
| Oracle 商业支持与官方认证 | MySql.Data |

三个驱动都适合生产环境；基准差异取决于硬件、网络、表结构与负载，建议按实际场景复测。

### 🔧 六种批量操作方案

| 方案 | API | 适用场景 |
|------|-----|---------|
| 字典参数集 | `ExecuteBatch` | 动态参数，参数来自集合 |
| 值数组绑定 | `ExecuteBatchValues` | 批量导入（`MySqlBulkCopy` 内部），零字典/参数对象分配 |
| 数组绑定 | `ExecuteArrayBatch` | 大批量 DML，Oracle 风格 |
| 管道化 | `Pipeline=true` | 万级/十万级行，跨机房 |
| 多行 VALUES | 拼接 SQL | 纯 INSERT 批量 |
| DbBatch (.NET 6+) | `CreateBatch` | 不同 SQL 混合批量 |

### 🛡️ 零第三方依赖

仅依赖 `NewLife.Core`（同为 NewLife 团队出品），MIT 许可、无 copyleft 义务，商用无忧，适合信创环境和安全审计严格的场景。

### ⚡ 极致性能优化

- `ArrayPool<T>` + `OwnerPacket` 零额外分配
- `Pool.StringBuilder` / `Pool.MemoryStream` 全面池化
- 全链路 `async/await`，无 `sync-over-async` 反模式
- 精简协议解析，只解析必要字段

### 🌐 广泛兼容

- **框架**：`net45` / `net461` / `netstandard2.0` / `netstandard2.1` / `net6.0` / `net8.0` / `net10.0` / `net11.0`
- **NativeAOT**：`net8.0+` 支持裁剪与 NativeAOT（`IsAotCompatible`，含 `AotSmoke` 冒烟与 CI 的 RID + 裁剪模式矩阵防回归；必选 win-x64 / linux-x64 / linux-arm64；partial/full 裁剪与龙芯 linux-la64 处于观察期），见 [AOT兼容性评估](Doc/AOT兼容性评估.md)
- **MySQL**：5.5 ~ 9.0+，`mysql_native_password` + `caching_sha2_password`
- **兼容库**：OceanBase、TiDB、Doris（自动检测）、Aurora / CloudSQL（云数据库）、MariaDB（基础）
- **条件编译**：针对不同框架自动选择最优实现

---

## 功能特性

三个驱动都在持续维护，均可用于生产环境。“—”表示没有内置等价能力，不代表不能实现；能力项已按各项目源码与文档核对（2026-11）。

| 功能 | NewLife.MySql | MySqlConnector | MySql.Data (Oracle) |
|------|:---:|:---:|:---:|
| **维护方 / 社区** | 新生命团队，聚焦 NewLife 生态 | 开源社区，采用广泛 | Oracle，商业支持 |
| **许可协议** | **MIT** | MIT | GPLv2 + FOSS 例外，或商业许可 |
| **包依赖** | **1**（NewLife.Core） | 1~4（随目标框架） | 5~6 |
| **目标框架** | net45~net11 | net462~net11 | net462~net11 |
| **真异步 I/O** | ✅ | ✅ | ✅（8.0.33+） |
| **管道化预编译批量** | ✅ `Pipeline` + 数组绑定 | —（`MySqlBatch` 合并多语句） | —（`AllowBatch` 多语句） |
| **字典参数集批量** | ✅ | — | — |
| **数组绑定批量** | ✅ | — | — |
| **DbBatch (.NET 6+)** | ✅ | ✅ | — |
| **DbDataSource (.NET 7+)** | ✅ | ✅ | — |
| **DataAdapter** | ✅ | ✅（仅同步） | ✅ |
| **批量导入** | ✅ MySqlBulkCopy | ✅ MySqlBulkCopy | ✅ MySqlBulkLoader |
| **WebAuthn 认证** | ✅ | — | ✅ |
| **Unix Socket** | ✅ | ✅ | ✅ |
| **压缩协议** | ✅ zlib + 可选 zstd | ✅ zlib；zstd（.NET 11） | ✅ zlib |
| **OpenTelemetry 链路追踪** | ✅ 内置 | ✅ 内置 | ✅ 独立包（8.1+） |
| **EF Core / EF6** | ✅ 两个均为自研 | ✅ EF Core（Pomelo） | ✅ 官方 |
| **NativeAOT (net8.0+)** | ✅ | ✅ | — |
| **XCode ORM 集成** | ✅ | — | — |
| **国产库自动适配（OceanBase/TiDB/Doris）** | ✅ | —（可作 MySQL 兼容库使用） | —（可作 MySQL 兼容库使用） |

> 依赖数量来自 NuGet 元数据（2026-11）。依赖越少越便于安全审计，依赖越多可能带来更多能力。完整功能与架构分析参见 [架构设计](Doc/架构设计.md) 与 [竞品分析报告](Doc/竞品分析报告.md)。

---

## 安装

```shell
dotnet add package NewLife.MySql
```

```xml
<PackageReference Include="NewLife.MySql" Version="1.0.*" />
```

需要 zstd 压缩时，再安装可选包并选择算法：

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

## 快速开始

### 连接字符串

```
Server=localhost;Port=3306;Database=mydb;User Id=root;******;
```

| 参数 | 别名 | 默认值 | 说明 |
|------|------|--------|------|
| Server | DataSource, Data Source | - | 服务器地址 |
| Port | - | 3306 | 端口号 |
| Database | - | - | 数据库名 |
| UserID | Uid, User Id, User | - | 用户名 |
| Password | Pass, Pwd | - | 密码 |
| ConnectionTimeout | Connection Timeout | 15 | 连接超时（秒） |
| CommandTimeout | Default Command Timeout | 30 | 命令超时（秒） |
| SslMode | Ssl Mode | Preferred | SSL 模式（None/Preferred/Required/VerifyCA/VerifyFull/VerifyIdentity） |
| UseServerPrepare | Use Server Prepare | false | 全局服务端预编译开关 |
| Pipeline | Pipelining | false | 管道化执行开关 |

### 打开连接

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=mydb;User Id=root;******;");
conn.Open();
// The connection is closed automatically and returned to the pool when the using scope ends
```

### 查询结果集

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

### 查询单值

```csharp
using var cmd = new MySqlCommand(conn, "SELECT COUNT(*) FROM users");
var count = cmd.ExecuteScalar();
```

### 执行 DML

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES('Tom', 25)");
var affectedRows = cmd.ExecuteNonQuery();

// Shortcut
var rows = conn.ExecuteNonQuery("DELETE FROM logs WHERE created < '2024-01-01'");
```

---

## 参数化查询

使用 `@参数名` 语法绑定参数，自动转义防注入：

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

**支持的参数类型**：

| .NET 类型 | SQL 字面量示例 |
|-----------|---------------|
| `String` | `'hello'`（自动转义特殊字符） |
| `Int32` / `Int64` 等数字 | `42` |
| `Boolean` | `1` 或 `0` |
| `DateTime` | `'2025-07-01 12:30:00'` |
| `Byte[]` | `X'CAFE'` |
| `MySqlGeometry` | WKB 格式几何数据 |
| `Guid` | `'01234567-89ab-cdef-...'` |
| `Enum` | 转为数字 |
| `null` / `DBNull.Value` | `NULL` |

---

## 事务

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

支持四种隔离级别：`ReadUncommitted` / `ReadCommitted` / `RepeatableRead`（默认）/ `Serializable`

```csharp
using var tr = conn.BeginTransaction(IsolationLevel.ReadCommitted);
```

事务 `Dispose` 时如果未提交也未回滚，会自动执行回滚。

---

## 存储过程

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

## 预编译语句

通过 `Prepare()` 在服务端预编译 SQL，后续执行走二进制协议：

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

也可通过连接字符串全局启用，所有参数化查询自动走二进制协议：

```
UseServerPrepare=true;
```

---

## 批量操作

### 方案 A：字典参数集

同一 SQL 绑定多组参数执行，内部自动预编译：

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

### 方案 B：数组绑定（Oracle 风格）

参数值设为数组，指定执行次数：

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES(@name, @age)");
cmd.Parameters.AddWithValue("name", new[] { "Alice", "Bob", "Charlie" });
cmd.Parameters.AddWithValue("age", new[] { 25, 30, 22 });

var totalAffected = cmd.ExecuteArrayBatch(3);
// or await cmd.ExecuteArrayBatchAsync(3);
```

### 方案 C：管道化执行

连接字符串开启 `Pipeline=true`，批量发送后批量接收，网络往返仅一次：

```csharp
var connStr = "Server=localhost;Database=mydb;User Id=root;******;Pipeline=true;";
using var conn = new MySqlConnection(connStr);
conn.Open();

using var cmd = new MySqlCommand(conn, "UPDATE users SET age=@age WHERE name=@name");
cmd.Parameters.AddWithValue("age", agesArray);    // Int32[10000]
cmd.Parameters.AddWithValue("name", namesArray);   // String[10000]
var totalAffected = cmd.ExecuteArrayBatch(10000);
```

管道化对 INSERT / UPDATE / DELETE 均有效，搭配字典参数集或数组绑定使用。网络延迟越高（如跨机房），收益越大。

### 方案 D：多行 VALUES

```csharp
var sql = "INSERT INTO users(name, age) VALUES('Alice', 25), ('Bob', 30), ('Charlie', 22)";
conn.ExecuteNonQuery(sql);
```

### 方案 E：DbBatch API（.NET 6+）

```csharp
var batch = conn.CreateBatch();
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X1', 10)"));
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X2', 20)"));
batch.BatchCommands.Add(new MySqlBatchCommand("UPDATE users SET age = age + 1 WHERE name = 'X1'"));

using var reader = batch.ExecuteReader();
```

---

## EF Core 支持

`NewLife.MySql.EntityFrameworkCore` 包提供 EF Core 数据库提供程序，支持 .NET 6 / .NET 8 / .NET 10 / .NET 11。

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

**已支持功能**：

| 功能 | 说明 |
|------|------|
| 类型映射 | Int / Long / String / DateTime / Decimal / Guid / Boolean / Byte[] |
| 查询翻译 | LINQ → MySQL 语法（反引号、LIMIT/OFFSET） |
| 方法翻译 | Contains / StartsWith / EndsWith / ToUpper / ToLower / Trim / Replace / Substring / Length |
| 成员翻译 | DateTime.Year / Month / Day / Hour / Minute / Second |
| 迁移支持 | CreateTable / AlterColumn / AddColumn / DropColumn / RenameTable / CreateIndex / DropIndex |
| 值生成策略 | AUTO_INCREMENT 自增主键 |

---

## SSL/TLS 加密连接

```csharp
// Encrypt if the server supports it, otherwise use plaintext
var connStr = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Preferred;";

// Require encryption; throw if the server does not support it
var connStr2 = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Required;";
```

| SslMode | 行为 |
|---------|------|
| `None` / `Disabled` | 不使用 SSL |
| `Preferred` | 优先加密，服务器不支持时回退明文（默认） |
| `Required` | 强制加密 |
| `VerifyCA` / `VerifyFull` / `VerifyIdentity` | 校验证书链与主机名，不匹配则抛异常 |

---

## Schema 信息查询

```csharp
var databases = conn.GetSchema("Databases");  // Database list
var tables = conn.GetSchema("Tables");         // Table list
var columns = conn.GetSchema("Columns");       // Column information
var indexes = conn.GetSchema("Indexes");       // Index information
```

---

## 异步方法

所有核心操作均支持异步版本：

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

## 链路追踪（OpenTelemetry）

驱动内置 `ActivitySource` 埋点（源名称 `NewLife.MySql`），输出 `Open`（连接）、`Execute`（命令，覆盖读取器生命周期）、`Commit` / `Rollback`（事务）四类跨度，属性遵循 OpenTelemetry 稳定数据库语义约定（`db.system.name` / `db.query.text` / `server.address` / `error.type` 等）。OpenTelemetry SDK 由使用方自备，驱动零新增依赖：

```csharp
using var tracerProvider = Sdk.CreateTracerProviderBuilder()
    .AddSource("NewLife.MySql")
    .AddOtlpExporter()
    .Build();
```

- **生效范围**：`net6.0` 及以上；低版本与无订阅者时为零开销空实现
- **隐私提示**：`db.query.text` 记录命令文本，建议使用参数化查询，避免字面量进入遥测

---

## 连接池

连接池默认启用，无需额外配置。每个唯一连接字符串对应独立连接池。

- 打开连接时自动从池中获取
- 关闭连接时自动归还（不断开 TCP）
- 无效连接自动剔除
- 新连接按需创建
- **网络断线自动重连**：检测到连接断开时自动重试，提升长连接场景稳定性

### 连接池参数配置

| 参数 | 默认值 | 说明 |
|------|--------|------|
| MinPoolSize | 0 | 最小连接数 |
| MaxPoolSize | 100 | 最大连接数 |
| ConnectionLifeTime | 0 | 连接存活期（秒），0 表示永不过期 |
| ConnectionIdleTime | 300 | 空闲超时（秒），超时后回收 |
| ValidationInterval | 30 | 空闲验活间隔（秒） |
| PoolExpireTime | 600 | 整个连接池空闲过期时间（秒），0 表示不清理 |

```csharp
var connStr = "Server=localhost;Database=mydb;...;MinPoolSize=5;MaxPoolSize=50;ConnectionLifeTime=3600;";
```

---

## XCode ORM 集成

通过 `MySqlClientFactory` 自动注册为 XCode 的 MySQL 驱动：

```csharp
using XCode.DataAccessLayer;

DAL.AddConnStr("mysql", "Server=localhost;Database=mydb;User Id=root;******;", null, "MySql");

var dal = DAL.Create("mysql");
var tables = dal.Tables;
```

---

## 切换数据库

### ChangeDatabase（推荐）

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=db1;...");
conn.Open();
conn.ChangeDatabase("db2"); // Internally Close + Reopen
```

> ⚠️ 不支持在事务中途切换（事务会丢失），推荐为每个数据库创建独立连接。

### SqlClient.SetDatabaseAsync（低级 API）

```csharp
await conn.Client.SetDatabaseAsync("information_schema"); // COM_INIT_DB
```

不关闭连接，仅切换服务端当前数据库，适合临时查询场景。

---

## OceanBase / TiDB 支持

驱动根据握手包版本字符串自动检测数据库类型，连接方式与 MySQL 完全相同：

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

基础 SQL、事务、参数化查询、批量操作均兼容。

---

## 多目标框架

| 框架 | 说明 |
|------|------|
| `net45` / `net461` | .NET Framework，兼容老项目 |
| `netstandard2.0` / `netstandard2.1` | 跨平台兼容，支持异步 Dispose |
| `net6.0` | 额外支持 DbBatch API |
| `net10.0` / `net11.0` | 最新 .NET，最优性能 |

---

## NativeAOT 部署

驱动在 `net8.0+` 目标框架下已通过 NativeAOT 真实发布验证（win-x64 与 linux-x64 本地实测及 CI，27 场景冒烟全通、ILC 0 告警，实体映射路径在 `IsDynamicCodeSupported=False` 下运行），发布原生程序**无需任何调用方补丁**；CI 按 RID 矩阵持续防回归（win-x64 / linux-x64 / linux-arm64 / win-arm64 / osx-x64 / osx-arm64 / musl，及龙芯 linux-la64 的 QEMU 仿真冒烟），并按裁剪模式（`TrimMode=partial` 与 `full`；后两组处于观察期）持续防回归：

```xml
<PropertyGroup>
  <PublishAot>true</PublishAot>
</PropertyGroup>
```

```powershell
dotnet publish -c Release -r linux-x64
```

| 说明 | 内容 |
|------|------|
| 生效范围 | `net8.0+`；`net6.0` 需实验开关，更早框架不支持 |
| 已验证能力 | 连接/认证（含握手连接属性）、同步与异步查询、服务器预编译、批量（字典/数组/值数组/管道化）、事务、存储过程、Schema 元数据、DbDataSource、DataAdapter、MySqlBulkCopy、压缩协议、Binlog 订阅、链路追踪 |
| 注意事项 | `MySqlDataAdapter` 的 Fill/FillSchema/Update 系列带 `RequiresUnreferencedCode` 标注（与 `DbDataAdapter` 一致），裁剪应用按 System.Data 语义在调用方声明保留责任。实体映射（`ReadModelsAsync<T>`）运行时分支：JIT 用 `Expression.Compile`，NativeAOT/裁剪构建用反射——两条路径都不需要解释器 |
| 裁剪模式 | 除 full 裁剪的 NativeAOT 外，`PublishTrimmed=true` 搭配 .NET 8 默认的 `TrimMode=partial` 已验证（无 IL 告警、冒烟通过）；见 CI 的 `native-smoke-trim` 作业 |
| 移动端 | iOS 强制 AOT，Android 商店发布默认裁剪；`MobileSmoke` 示例加 `-p:MobileSmokeLinkMode=SdkOnly` 可跑真实链接器裁剪 |
| 详细评估 | [AOT 兼容性评估](Doc/AOT兼容性评估.md) |

---

## 注意事项

1. **MySQL 版本**：支持 5.x 及以上，推荐 8.0+
2. **字符编码**：默认 UTF-8
3. **ChangeDatabase**：通过 Close/Reopen 实现，不支持事务中切换，推荐独立连接
4. **管道化执行**：仅适用于 DML 批量操作，不适用于 SELECT 查询

---

## 相关文档

| 文档 | 说明 |
|------|------|
| [需求文档](Doc/需求文档.md) | 愿景、核心目标、功能方向 |
| [功能清单](Doc/功能清单.md) | 功能实现/测试/注释三维状态追踪 |
| [架构设计](Doc/架构设计.md) | 架构概览、协议实现、技术选型、设计决策、驱动对比 |
| [性能测试报告](Doc/性能测试报告.md) | 批量写入与读取路径的基准测试详细数据 |
| [竞品分析报告](Doc/竞品分析报告.md) | 能力、定位、优缺点与待追赶项对比 |
| [更新日志 (中文)](Doc/ChangeLog.md) | 中文版版本更新记录 |
| [Changelog (EN)](Doc/ChangeLog.en.md) | English release changelog |
| [English README](README.md) | English documentation with performance charts |
| [迁移指南：MySql.Data → NL](Doc/迁移指南_MySqlData.md) | 从 Oracle 官方驱动迁移的步骤和注意事项 |
| [迁移指南：MySqlConnector → NL](Doc/迁移指南_MySqlConnector.md) | 从社区主流驱动迁移的步骤和注意事项 |

## 生态版图

NewLife 生态按依赖分层，各项目独立版本、独立发版。下面的版图在所有 NewLife 仓库中逐字一致；每个项目链接到代码仓库与对应的 NuGet 包。

| 项目 | 一句话定位 | 下载量 |
| --- | --- | --- |
| **基础底座** | | |
| [NewLife.Core](https://github.com/NewLifeX/X) | NewLife 生态的基础核心库：统一提供日志、配置、缓存、网络、序列化、定时调度与 APM 追踪，兼顾高性能与低分配。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Core?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Core) |
| [NewLife.XCode](https://github.com/NewLifeX/NewLife.XCode) | 高性能 .NET 数据中间件：以多级缓存、自动分表分库与强类型查询支撑百亿级单表，兼容数十种数据库。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCode?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCode) |
| [NewLife.Net](https://github.com/NewLifeX/NewLife.Net) | 高性能 .NET 网络通信库，支持 TCP/UDP 与 SRMP 协议，单机实测 177 万 pps、400 万长连接。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Net?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Net) |
| [NewLife.Remoting](https://github.com/NewLifeX/NewLife.Remoting) | 统一的 .NET 远程通信框架：以 SRMP、HTTP 与 WebSocket 承载 RPC、流式推送、设备指令下发与自动更新。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Remoting?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Remoting) |
| [NewLife.Agent](https://github.com/NewLifeX/NewLife.Agent) | 面向长期运行 .NET 应用的跨平台服务框架：把程序安装为系统服务，统一提供启停、监控、重启与自愈。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Agent?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Agent) |
| [NewLife.Templates](https://github.com/NewLifeX/NewLife.Zero) | NewLife 项目的 dotnet new 模板集：覆盖管理后台、WebApi、数据层、后台任务、系统守护与网络服务。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Templates?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Templates) |
| **数据存储与消息** | | |
| [NewLife.Redis](https://github.com/NewLifeX/NewLife.Redis) | 高性能 .NET Redis 客户端：微秒级延迟，内置连接池与消息队列，并适配阿里云、腾讯云和华为云 Redis。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Redis?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Redis) |
| [NewLife.RocketMQ](https://github.com/NewLifeX/NewLife.RocketMQ) | 纯托管 .NET RocketMQ 客户端：支持 Remoting 与 gRPC 双协议接入，零第三方依赖，适配 Apache RocketMQ 与多家云消息队列。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.RocketMQ?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.RocketMQ) |
| [NewLife.MQTT](https://github.com/NewLifeX/NewLife.MQTT) | 零第三方依赖的 MQTT 协议实现：同一包提供客户端与 Broker，覆盖 3.1 至 5.0，内置集群、桥接与规则引擎。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MQTT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MQTT) |
| [NewLife.NovaDb](https://github.com/NewLifeX/NewLife.NovaDb) | 纯 C# 混合数据库：嵌入与网络双模运行，一套引擎融合关系型、时序、消息队列与键值存储，拷贝文件夹即可备份迁移。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.NovaDb?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.NovaDb) |
| [NewLife.MySql](https://github.com/NewLifeX/NewLife.MySql) | 纯 C#、零第三方依赖的 MySQL ADO.NET 驱动：以管道化批量写入和全链路异步提升吞吐，支持 XCode 与 EF。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MySql?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MySql) |
| [NewLife.TDengine](https://github.com/NewLifeX/NewLife.TDengine) | 纯 C# TDengine ADO.NET 驱动：按地址自动选择 REST、WebSocket 或原生 RPC，前两者无需本机动态库。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.TDengine?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.TDengine) |
| [NewLife.Presto](https://github.com/NewLifeX/NewLife.Presto) | 纯 C#、零第三方依赖的 ADO.NET 驱动：一个包兼容 PrestoDB 与 Trino，优先适配 XCode，并支持只读 EF Core/EF6。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Presto?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Presto) |
| **Web 与分布式** | | |
| [NewLife.Cube](https://github.com/NewLifeX/NewLife.Cube) | 面向 .NET 的后台快速开发基础设施：定义实体即得带用户权限与标准 API 的管理后台，内置 SSO、OAuth 服务端与多租户能力。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube) |
| [NewLife.Cube.Vue](https://github.com/NewLifeX/NewLife.Cube/tree/master/NewLife.Cube.Vue) | 魔方 Vue 3 + Element Plus 前端皮肤：后端定义控制器与字段元数据后即得可用 CRUD 页面，支持局部覆盖与微前端装配。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.Vue?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.Vue) |
| [NewLife.Cube.React](https://github.com/NewLifeX/NewLife.Cube.React) | 魔方 React 19 + Ant Design 6 前端皮肤：按后端字段元数据生成列表与表单，与 NewLife.Cube 配合引包即可获得完整管理后台。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.React?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.React) |
| [Stardust](https://github.com/NewLifeX/Stardust) | 把分布式应用的注册发现、配置、监控、发布与网关收进一个平台，应用加两行代码、节点装一个代理即可接入。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Stardust?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Stardust) |
| [AntJob](https://github.com/NewLifeX/AntJob) | 纯 .NET 的分布式任务调度与实时数据计算平台：把大任务切成并行分片，失败自动重试，业务只需写一个 Handler。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AntJob?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AntJob) |
| **AI、界面与视觉** | | |
| [NewLife.AI](https://github.com/NewLifeX/NewLife.AI) | 面向 .NET 的开源 AI 基础库：用统一 IChatClient 接口接入 47 家模型服务商，提供函数调用、MCP、多模态与多智能体能力。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AI) |
| [ChatAI](https://github.com/NewLifeX/NewLife.AI/tree/master/NewLife.ChatAI) | 基于 NewLife.AI 的开源标准 Web 对话系统与 AI 网关：提供多模型对话、技能与用量管理，可独立部署或嵌入 ASP.NET Core。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ChatAI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ChatAI) |
| [NewLife.Imaging](https://github.com/NewLifeX/NewLife.Imaging) | 纯托管的 .NET 图像基础库：无需系统图形组件即可完成多格式编解码、像素处理与 2D 渲染，并支持 NativeAOT。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Imaging?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Imaging) |
| [NewLife.UI](https://github.com/NewLifeX/NewLife.UI) | 面向工控 HMI、监控面板与信创办公的跨平台界面框架：纯托管提供界面树、布局、样式与输入路由，原生桥接优先、自绘兜底。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UI) |
| [NewLife.Vision](https://github.com/NewLifeX/NewLife.Vision) | 面向 .NET 的视觉理解库：把像素变成可检索、可决策的文字、条码、目标与人脸结果，识别引擎可替换。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Vision?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Vision) |
| [NewLife.ML](https://github.com/NewLifeX/NewLife.ML) | 面向 .NET 的表格与流水数据机器学习库：用取数、训练、保存、预测四步把业务表变成可部署模型，并通过 ONNX 复用外部训练成果。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ML?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ML) |
| **工业与物联网** | | |
| [NewLife.IoT](https://github.com/NewLifeX/NewLife.IoT) | 物联网标准库：定义统一的驱动接口、物模型与传输契约，解耦 IoT 平台与硬件驱动，并提供串口、TCP、HTTP 等通用驱动。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IoT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IoT) |
| [NewLife.Modbus](https://github.com/NewLifeX/NewLife.Modbus) | 工业现场 Modbus 协议库：主从双端齐备，覆盖 19 个功能码与 TCP/UDP/RTU/ASCII 传输，支持连续地址合并批量采集。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Modbus?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Modbus) |
| [NewLife.Siemens](https://github.com/NewLifeX/NewLife.Siemens) | 西门子 S7 协议库：纯托管访问 S7-200 至 S7-1500 等系列，支持 DB 与输入输出区读写，内置 PLC 模拟器并可作为 IoT 标准驱动。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Siemens?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Siemens) |
| [NewLife.Omron](https://github.com/NewLifeX/NewLife.Omron) | 欧姆龙 PLC 协议库：以 FINS/TCP、FINS/UDP 与 HostLink 覆盖网口和串口机型，零第三方依赖实现存储区读写与设备监控。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Omron?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Omron) |
| [NewLife.Melsec](https://github.com/NewLifeX/NewLife.Melsec) | 三菱 PLC 通信库：以串口 FxLinks 与 MC、SLMP 以太网帧覆盖 FX、Q、iQ-R 等系列，纯托管且不依赖商业授权库。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Melsec?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Melsec) |
| [NewLife.Schneider](https://github.com/NewLifeX/NewLife.Schneider) | 施耐德 PLC 通信驱动：基于 Modbus TCP 解析 %MW、%M、%I、%QW 等原生地址，以标签式读写和自动类型转换屏蔽协议细节。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Schneider?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Schneider) |
| [NewLife.OPC](https://github.com/NewLifeX/NewLife.OPC) | OPC UA 与 OPC DA 协议驱动：把两类 OPC 服务器统一为 IoT 点位读写接口，返回带质量码与时间戳的结果，面向过程控制和制造业采集。 | [![OPC UA](https://img.shields.io/nuget/dt/NewLife.OpcUa?style=flat-square&logo=nuget&label=OPC%20UA)](https://www.nuget.org/packages/NewLife.OpcUa) [![OPC DA](https://img.shields.io/nuget/dt/NewLife.OpcDa?style=flat-square&logo=nuget&label=OPC%20DA)](https://www.nuget.org/packages/NewLife.OpcDa) |
| [NewLife.BACnet](https://github.com/NewLifeX/NewLife.BACnet) | BACnet/IP 楼宇自控协议栈：纯托管实现设备发现、属性读写、COV 变更订阅与报警处理，客户端与服务端兼备，可作 IoT 平台驱动。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.BACnet?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.BACnet) |
| [NewLife.LoRa](https://github.com/NewLifeX/NewLife.LoRa) | LoRaWAN 网络与应用服务器全栈：纯 C# 实现，接入 Semtech 网关并完成 OTAA/ABP 入网、Class A/C 下行调度与数据持久化。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.LoRa?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.LoRa) |
| [ZeroIoT](https://github.com/NewLifeX/ZeroIoT) | 轻量级物联网平台与边缘网关：南向以 NewLife.IoT 驱动采集设备数据，北向经 HTTP/MQTT 上报并下发控制，可作自定义平台脚手架。 | — |
| **车联网** | | |
| [NewLife.JT808](https://github.com/NewLifeX/NewLife.JT808) | JT/T 808 车辆定位与监控全链路：覆盖 2011/2013/2019 三版协议与 70+ 消息体，并配套 TCP 网关、Web 管理与消费服务。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT808?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT808) |
| [NewLife.JT809](https://github.com/NewLifeX/NewLife.JT809) | JT/T 809 部标平台互联协议：提供上下级运输监管平台的客户端与服务端，支持链路加密，覆盖 2011/2013/2019 三版业务消息。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT809?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT809) |
| [NewLife.JT1078](https://github.com/NewLifeX/NewLife.JT1078) | JT/T 1078 车载视频协议：解析 RTP 并转封装为 FLV/fMP4，提供 TCP/UDP 接入、HTTP/WebSocket 直播与录像回放。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT1078?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT1078) |
| **领域组件** | | |
| [NewLife.Office](https://github.com/NewLifeX/NewLife.Office) | 面向 .NET 的开源办公文档库：以零外部依赖统一读写 Excel、Word、PPT、PDF 等格式，并面向 AI 编辑提供结构快照与锚点补丁。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Office?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Office) |
| [NewLife.Audio](https://github.com/NewLifeX/NewLife.Audio) | 面向 .NET 的跨平台音频处理库：以纯托管优先实现编解码、DSP、语音前处理与容器读写，信号链可自由组合。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Audio?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Audio) |
| [NewLife.Video](https://github.com/NewLifeX/NewLife.Video) | 面向物联网监控与实时流媒体的 .NET 视频库：以帧级 API 组织编解码、容器与推流，覆盖 ONVIF、GB/T 28181 等视频场景。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Video?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Video) |
| [NewLife.Map](https://github.com/NewLifeX/NewLife.Map) | 用一套 IMap 接口统一百度、高德、腾讯、天地图等地理服务，内置坐标互转与多 Key 熔断，业务切换厂商无需改代码。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Map?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Map) |
| [NewLife.IP](https://github.com/NewLifeX/NewLife.IP) | 面向服务端的 IPv4 归属地库：离线以内存映射二分检索避免整表加载，在线可选并带缓存，数据文件自动更新。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IP?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IP) |
| [NewLife.Holiday](https://github.com/NewLifeX/NewLife.Holiday) | 面向考勤、排班与计费的离线中国假期库：内置历年放假与调休安排，可推算未来年份，并附农历与二十四节气。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Holiday?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Holiday) |
| **工具与产品** | | |
| [CrazyCoder](https://github.com/NewLifeX/XCoder) | 面向开发者与运维的跨平台离线工具箱：集成代码生成、网络与工业设备调试、加解密、正则与文本处理等常用能力。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCoder?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCoder) |
| [NewLife.UnitTest](https://github.com/NewLifeX/NewLife.UnitTest) | xUnit 测试执行顺序控制库：支持按源码顺序执行，也可用 TestOrder 特性指定优先级，让有先后依赖的用例按预期运行。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UnitTest?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UnitTest) |
| [XProxy](https://github.com/NewLifeX/XProxy) | 代理服务器宿主：单进程同时托管 NAT 端口转发、HTTP 正向与反向代理，可装为系统服务，支持配置热更新和 NativeAOT。 | — |
| [GitCandy](https://github.com/NewLifeX/GitCandy) | 开箱即用的自托管 Git 平台：支持公有、私有仓库和团队、个人两级权限，内置代码浏览、Blame 审阅与操作审计。 | — |
| [LuckyClover](https://github.com/NewLifeX/LuckyClover) | 可从低版本宿主启动的 .NET 运行时安装器：按系统自动选择 LTS/STS 版本并静默安装，覆盖老旧 Windows 及 Linux。 | — |

> 徽章取各项目主要 NuGet 包；OPC 并列展示 UA 与 DA 两个包，其它主题包、扩展包与卫星包见对应 NuGet 页面。未在表中列出的其它组件（Office 扩展、各类协议驱动与皮肤等）见 [NewLifeX 组织](https://github.com/NewLifeX) 与 [newlifex.com](https://newlifex.com)。

## 新生命开发团队

<img src="https://newlifex.com/logo.png" width="48" align="right" alt="NewLife" />

新生命团队（NewLife）成立于 2002 年，二十余年专注 .NET、物联网与 AI 技术生态，主导开源项目近百个（生态版图收录 48 个主干项目），以“学无先后达者为师”为信条。

开源项目覆盖电力、物流快递、医疗健康、汽车电子、工业控制、教育、跨境电商、企业管理、互联网、大数据与信创等行业，为这些行业提供软硬件一体化解决方案。

开源组件在 NuGet 累计下载 <!--nuget-total:start-->6.97M<!--nuget-total:end--> 次（全生态口径，截至 2026-12）。

官网：https://newlifex.com · 开源组织：https://github.com/NewLifeX · NuGet：https://www.nuget.org/profiles/newlife

<details>
<summary>微信公众号：智能大石头（扫码关注）</summary>

![智能大石头](https://newlifex.com/stone.jpg)

</details>

## 许可证

本项目采用 [MIT](LICENSE) 许可证。
