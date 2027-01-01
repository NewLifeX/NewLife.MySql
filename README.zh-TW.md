# NewLife.MySql — 純自主研發高效能 MySQL 驅動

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
🌐 [English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [Deutsch](README.de.md) | [日本語](README.ja.md) | [Français](README.fr.md) | [Português](README.pt.md) | [Русский](README.ru.md) | [한국어](README.ko.md) | [العربية](README.ar.md)
<!-- lang:end -->

**NewLife.MySql** 是新生命團隊出品的純自主研發 MySQL 用戶端驅動，以 ADO.NET 標準介面為基礎，直接透過 TCP 實作 MySQL 通訊協定層（Protocol Version 10）。僅相依於 `NewLife.Core`，**零第三方相依性**、**全鏈路真非同步**、**MIT 授權商業使用無虞**。

獨創的**管線化批次執行**（Pipeline）在本機實測中把 1,000 列批次寫入從 2,473ms 降到 70ms（相對逐列自動提交基準 35×）；批次越大、網路延遲越高，收益越明顯，適合大資料批次操作與信創自主可控替代場景。

> ℹ️ 本繁體中文版與 [English README](README.md) 同批維護。

---

## 設計目標

| 目標 | 說明 |
|------|------|
| **輕量極簡** | 只做 ADO.NET 標準的增刪改查、交易、參數化查詢、預存程序和批次操作 |
| **高效能** | 零額外記憶體配置（`ArrayPool` / `OwnerPacket`）、真非同步 IO、管線化批次執行 |
| **自主可控** | 核心程式碼完全自主可控，MIT 授權、無 copyleft 義務，適合信創環境 |
| **大資料友善** | 字典參數集 / 陣列繫結 / 管線化 / 多列 VALUES / DbBatch，涵蓋萬級到百萬級列 |
| **廣泛相容** | `net45` ~ `net11` 全版本，MySQL 5.x ~ 9.0+，相容於 OceanBase / TiDB / Doris / Aurora / CloudSQL，`net8.0+` 支援 NativeAOT |

## 核心功能

| 功能 | 說明 |
|------|------|
| 連線管理 | MySQL 5.x / 8.0 / 9.0+，`mysql_native_password` + `caching_sha2_password` + `authentication_webauthn` 多重驗證 |
| Unix Socket | 支援 Unix Domain Socket 本機連線，零 TCP 額外負擔 |
| 壓縮通訊協定 | 支援 zlib 壓縮傳輸（`UseCompression`）；安裝可選套件 `NewLife.MySql.Zstd` 後支援 zstd |
| 查詢執行 | `ExecuteReader` / `ExecuteScalar` / `ExecuteNonQuery`，完整 ADO.NET 介面 |
| 參數化查詢 | 用戶端參數替換，`@參數名` 語法，自動逸出防注入 |
| 預備語句 | `Prepare()` 走 `COM_STMT_PREPARE` 二進位通訊協定，可選用 `UseServerPrepare` 全域開關 |
| 批次操作 | `ExecuteBatch` / `ExecuteArrayBatch` / 管線化 / 多列 VALUES / DbBatch / `MySqlBulkCopy` |
| 管線化執行 | `Pipeline=true` 批次送出後批次接收，網路來回僅一次；本機實測千級列 35×，批次越大、網路延遲越高收益越明顯 |
| 交易支援 | `BeginTransaction` / `Commit` / `Rollback`，四種隔離等級，自動回退 |
| 預存程序 | `CommandType.StoredProcedure`，支援 IN/OUT 參數 |
| SSL/TLS | `SslMode=Preferred/Required`，支援 TLS 1.2/1.3 |
| 連線集區 | 預設開啟，依連線字串分池，可設定存活期與閒置驗證，自動健康檢查與回收 |
| 非同步方法 | 全鏈路 `async/await`，`OpenAsync` / `ExecuteReaderAsync` / `ReadAsync` 等 |
| Schema 查詢 | Tables / Columns / Indexes / Databases 等中繼資料，擴充索引/外鍵查詢 |
| DbDataSource | .NET 7+ 風格 `MySqlDataSource`，支援相依性注入 |
| 鏈路追蹤 | 內建 `ActivitySource` 埋點（`AddSource("NewLife.MySql")`），輸出 Open / Execute / Commit / Rollback 跨度，遵循 OpenTelemetry 穩定語意慣例，無訂閱者時零額外負擔 |
| DbBatch | .NET 6+ ADO.NET 標準批次 API |
| 空間資料 | MySQL Geometry 型別，`MySqlGeometry` WKB 封裝 |
| EF Core | 透過 `NewLife.MySql.EntityFrameworkCore` 獨立套件支援 |
| XCode 整合 | 透過 `MySqlClientFactory` 自動註冊，無縫對接 XCode ORM |

---

## 亮點特性

### 🚀 管線化批次執行（Pipeline）

獨創的管線化模式，以 `COM_STMT_PREPARE + COM_STMT_EXECUTE` 二進位通訊協定為基礎：

- **Phase 1**：批次建構並送出所有 EXECUTE 封包，僅最後一個封包 Flush
- **Phase 2**：依序批次讀取所有 OK/Error 回應，累加影響列數
- TCP 通訊協定堆疊合併小封包（Nagle 演算法），網路來回僅一次

**實測資料**（.NET 10 + MySQL 8.0.26 本機，管線化+交易 vs 逐列自動提交基準）：

| 場景 | 逐列基準 | Pipeline(tx) | 加速比 |
|------|------:|------:|------:|
| 100 列 INSERT | 244ms | 20ms | 12.2× |
| 1,000 列 INSERT | 2,473ms | 70ms | **35.3×** |

**三驅動效能資料**（10,000 列批次操作）：

| 操作 | NewLife 管線+陣列繫結（交易） | MySql.Data 預編譯迴圈（交易） | MySqlConnector 預編譯迴圈（交易） |
|------|------:|------:|------:|
| INSERT | 814ms | 1,089ms | 1,135ms |
| UPDATE | 856ms | 1,151ms | 1,196ms |
| DELETE | 816ms | 1,091ms | 1,126ms |

> 本機內網千級列已達 **35×** 加速，批次越大、網路延遲越高收益越明顯。MySql.Data / MySqlConnector 沒有等價的陣列繫結/管線化批次 API，表中競品資料為交易內預編譯語句逐列執行；`MySqlBatch` / `AllowBatch` 多語句路徑未納入本項對比。詳細資料與口徑參見 [效能測試報告](Doc/性能测试报告.md)。

### 📊 讀取路徑與選型權衡

**讀取效能**（10,000 列，ms，越小越好；NewLife 使用驅動內建的 `ReadTableAsync` / `ReadModelsAsync`，另外兩個驅動透過同一個 NewLife `DbTable` 輔助類別讀取其 ADO.NET DataReader）：

| 場景 | NewLife | MySql.Data | MySqlConnector | 說明 |
|------|------:|------:|------:|------|
| 批次讀取（BulkRead） | **6.61** | 9.11 | 6.98 | 較 Connector 低 5%，較 MySql.Data 低 27% |
| DbTable 填充 | **6.67** | 22.34 | 6.95 | 較 Connector 低 4%，較 MySql.Data 低 70% |
| 實體映射（ReadModels） | **6.72** | 24.38 | 10.01 | 較 Connector 低 33%，較 MySql.Data 低 72% |
| 逐列點查 | 1,181 | 1,374 | **1,141** | 較 Connector 高 3.5%，較 MySql.Data 低 14% |

> MySqlConnector 是成熟的高效能驅動，也是通用場景的優秀選擇；以上資料來自單台本機環境，請以自己的資料表結構與網路複測為準。完整口徑見 [效能測試報告](Doc/性能测试报告.md)。

**如何選擇**

| 如果你的首要訴求是… | 建議選擇 |
|------|------|
| 大批次 DML、驅動內建實體映射、net45 目標框架或國產資料庫適配 | NewLife.MySql |
| 最大的社群與 ORM/工具生態、優秀的全場景效能 | MySqlConnector |
| Oracle 商業支援與官方認證 | MySql.Data |

三個驅動都適合生產環境；基準差異取決於硬體、網路、資料表結構與負載，建議依實際場景複測。

### 🔧 六種批次操作方案

| 方案 | API | 適用場景 |
|------|-----|---------|
| 字典參數集 | `ExecuteBatch` | 動態參數，參數來自集合 |
| 值陣列繫結 | `ExecuteBatchValues` | 批次匯入（`MySqlBulkCopy` 內部），零字典/參數物件配置 |
| 陣列繫結 | `ExecuteArrayBatch` | 大批次 DML，Oracle 風格 |
| 管線化 | `Pipeline=true` | 萬級/十萬級列，跨機房 |
| 多列 VALUES | 拼接 SQL | 純 INSERT 批次 |
| DbBatch (.NET 6+) | `CreateBatch` | 不同 SQL 混合批次 |

### 🛡️ 零第三方相依性

僅相依於 `NewLife.Core`（同為 NewLife 團隊出品），MIT 授權、無 copyleft 義務，商業使用無虞，適合信創環境與安全稽核嚴格的場景。

### ⚡ 極致效能最佳化

- `ArrayPool<T>` + `OwnerPacket` 零額外配置
- `Pool.StringBuilder` / `Pool.MemoryStream` 全面集區化
- 全鏈路 `async/await`，無 `sync-over-async` 反模式
- 精簡通訊協定解析，只解析必要欄位

### 🌐 廣泛相容

- **框架**：`net45` / `net461` / `netstandard2.0` / `netstandard2.1` / `net6.0` / `net8.0` / `net10.0` / `net11.0`
- **NativeAOT**：`net8.0+` 支援裁剪與 NativeAOT（`IsAotCompatible`，含 `AotSmoke` 煙霧測試與 CI 的 RID + 裁剪模式矩陣防回歸；必選 win-x64 / linux-x64 / linux-arm64；partial/full 裁剪與龍芯 linux-la64 處於觀察期），見 [AOT相容性評估](Doc/AOT兼容性评估.md)
- **MySQL**：5.5 ~ 9.0+，`mysql_native_password` + `caching_sha2_password`
- **相容資料庫**：OceanBase、TiDB、Doris（自動偵測）、Aurora / CloudSQL（雲端資料庫）、MariaDB（基礎）
- **條件式編譯**：針對不同框架自動選擇最佳實作

---

## 功能特性

三個驅動都在持續維護，均可用於生產環境。「—」表示沒有內建等價能力，不代表不能實現；能力項已按各專案原始碼與文件核對（2026-11）。

| 功能 | NewLife.MySql | MySqlConnector | MySql.Data (Oracle) |
|------|:---:|:---:|:---:|
| **維護方 / 社群** | 新生命團隊，聚焦 NewLife 生態 | 開源社群，採用廣泛 | Oracle，商業支援 |
| **授權條款** | **MIT** | MIT | GPLv2 + FOSS 例外，或商業授權 |
| **套件相依性** | **1**（NewLife.Core） | 1~4（隨目標框架） | 5~6 |
| **目標框架** | net45~net11 | net462~net11 | net462~net11 |
| **真非同步 I/O** | ✅ | ✅ | ✅（8.0.33+） |
| **管線化預編譯批次** | ✅ `Pipeline` + 陣列繫結 | —（`MySqlBatch` 合併多語句） | —（`AllowBatch` 多語句） |
| **字典參數集批次** | ✅ | — | — |
| **陣列繫結批次** | ✅ | — | — |
| **DbBatch (.NET 6+)** | ✅ | ✅ | — |
| **DbDataSource (.NET 7+)** | ✅ | ✅ | — |
| **DataAdapter** | ✅ | ✅（僅同步） | ✅ |
| **批次匯入** | ✅ MySqlBulkCopy | ✅ MySqlBulkCopy | ✅ MySqlBulkLoader |
| **WebAuthn 驗證** | ✅ | — | ✅ |
| **Unix Socket** | ✅ | ✅ | ✅ |
| **壓縮協定** | ✅ zlib + 可選 zstd | ✅ zlib；zstd（.NET 11） | ✅ zlib |
| **OpenTelemetry 鏈路追蹤** | ✅ 內建 | ✅ 內建 | ✅ 獨立套件（8.1+） |
| **EF Core / EF6** | ✅ 兩個均為自研 | ✅ EF Core（Pomelo） | ✅ 官方 |
| **NativeAOT (net8.0+)** | ✅ | ✅ | — |
| **XCode ORM 整合** | ✅ | — | — |
| **國產庫自動適配（OceanBase/TiDB/Doris）** | ✅ | —（可作 MySQL 相容庫使用） | —（可作 MySQL 相容庫使用） |

> 依賴數量來自 NuGet 中繼資料（2026-11）。依賴越少越便於安全稽核，依賴越多可能帶來更多能力。完整功能與架構分析參見 [架構設計](Doc/架构设计.md) 與 [競品分析報告](Doc/竞品分析报告.md)。

---

## 安裝

```shell
dotnet add package NewLife.MySql
```

```xml
<PackageReference Include="NewLife.MySql" Version="1.0.*" />
```

需要 zstd 壓縮時，再安裝可選套件並選擇演算法：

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

## 快速開始

### 連線字串

```
Server=localhost;Port=3306;Database=mydb;User Id=root;******;
```

| 參數 | 別名 | 預設值 | 說明 |
|------|------|--------|------|
| Server | DataSource, Data Source | - | 伺服器位址 |
| Port | - | 3306 | 連接埠號 |
| Database | - | - | 資料庫名稱 |
| UserID | Uid, User Id, User | - | 使用者名稱 |
| Password | Pass, Pwd | - | 密碼 |
| ConnectionTimeout | Connection Timeout | 15 | 連線逾時（秒） |
| CommandTimeout | Default Command Timeout | 30 | 命令逾時（秒） |
| SslMode | Ssl Mode | Preferred | SSL 模式（None/Preferred/Required/VerifyCA/VerifyFull/VerifyIdentity） |
| UseServerPrepare | Use Server Prepare | false | 全域伺服器端預備語句開關 |
| Pipeline | Pipelining | false | 管線化執行開關 |

### 開啟連線

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=mydb;User Id=root;******;");
conn.Open();
// The connection is closed automatically and returned to the pool when the using scope ends
```

### 查詢結果集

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

### 查詢單一值

```csharp
using var cmd = new MySqlCommand(conn, "SELECT COUNT(*) FROM users");
var count = cmd.ExecuteScalar();
```

### 執行 DML

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES('Tom', 25)");
var affectedRows = cmd.ExecuteNonQuery();

// Shortcut
var rows = conn.ExecuteNonQuery("DELETE FROM logs WHERE created < '2024-01-01'");
```

---

## 參數化查詢

使用 `@參數名` 語法繫結參數，自動逸出防注入：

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

**支援的參數型別**：

| .NET 型別 | SQL 常值範例 |
|-----------|---------------|
| `String` | `'hello'`（自動逸出特殊字元） |
| `Int32` / `Int64` 等數字型別 | `42` |
| `Boolean` | `1` 或 `0` |
| `DateTime` | `'2025-07-01 12:30:00'` |
| `Byte[]` | `X'CAFE'` |
| `MySqlGeometry` | WKB 格式幾何資料 |
| `Guid` | `'01234567-89ab-cdef-...'` |
| `Enum` | 轉為數字 |
| `null` / `DBNull.Value` | `NULL` |

---

## 交易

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

支援四種隔離等級：`ReadUncommitted` / `ReadCommitted` / `RepeatableRead`（預設）/ `Serializable`

```csharp
using var tr = conn.BeginTransaction(IsolationLevel.ReadCommitted);
```

交易 `Dispose` 時若未提交也未回退，會自動執行回退。

---

## 預存程序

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

## 預備語句

透過 `Prepare()` 在伺服器端預先編譯 SQL，後續執行走二進位通訊協定：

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

也可透過連線字串全域啟用，所有參數化查詢自動走二進位通訊協定：

```
UseServerPrepare=true;
```

---

## 批次操作

### 方案 A：字典參數集

同一 SQL 繫結多組參數執行，內部自動預先編譯：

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

### 方案 B：陣列繫結（Oracle 風格）

參數值設為陣列，指定執行次數：

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES(@name, @age)");
cmd.Parameters.AddWithValue("name", new[] { "Alice", "Bob", "Charlie" });
cmd.Parameters.AddWithValue("age", new[] { 25, 30, 22 });

var totalAffected = cmd.ExecuteArrayBatch(3);
// or await cmd.ExecuteArrayBatchAsync(3);
```

### 方案 C：管線化執行

連線字串開啟 `Pipeline=true`，批次送出後批次接收，網路來回僅一次：

```csharp
var connStr = "Server=localhost;Database=mydb;User Id=root;******;Pipeline=true;";
using var conn = new MySqlConnection(connStr);
conn.Open();

using var cmd = new MySqlCommand(conn, "UPDATE users SET age=@age WHERE name=@name");
cmd.Parameters.AddWithValue("age", agesArray);    // Int32[10000]
cmd.Parameters.AddWithValue("name", namesArray);   // String[10000]
var totalAffected = cmd.ExecuteArrayBatch(10000);
```

管線化對 INSERT / UPDATE / DELETE 均有效，搭配字典參數集或陣列繫結使用。網路延遲越高（例如跨機房），效益越大。

### 方案 D：多列 VALUES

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

## EF Core 支援

`NewLife.MySql.EntityFrameworkCore` 套件提供 EF Core 資料庫提供者，支援 .NET 6 / .NET 8 / .NET 10 / .NET 11。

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

**已支援功能**：

| 功能 | 說明 |
|------|------|
| 型別對應 | Int / Long / String / DateTime / Decimal / Guid / Boolean / Byte[] |
| 查詢轉譯 | LINQ → MySQL 語法（反引號、LIMIT/OFFSET） |
| 方法轉譯 | Contains / StartsWith / EndsWith / ToUpper / ToLower / Trim / Replace / Substring / Length |
| 成員轉譯 | DateTime.Year / Month / Day / Hour / Minute / Second |
| 移轉支援 | CreateTable / AlterColumn / AddColumn / DropColumn / RenameTable / CreateIndex / DropIndex |
| 值產生策略 | AUTO_INCREMENT 自動遞增主鍵 |

---

## SSL/TLS 加密連線

```csharp
// Encrypt if the server supports it, otherwise use plaintext
var connStr = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Preferred;";

// Require encryption; throw if the server does not support it
var connStr2 = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Required;";
```

| SslMode | 行為 |
|---------|------|
| `None` / `Disabled` | 不使用 SSL |
| `Preferred` | 優先加密，伺服器不支援時回退明文（預設） |
| `Required` | 強制加密 |
| `VerifyCA` / `VerifyFull` / `VerifyIdentity` | 驗證憑證鏈與主機名，不符則拋出例外 |

---

## Schema 資訊查詢

```csharp
var databases = conn.GetSchema("Databases");  // Database list
var tables = conn.GetSchema("Tables");         // Table list
var columns = conn.GetSchema("Columns");       // Column information
var indexes = conn.GetSchema("Indexes");       // Index information
```

---

## 非同步方法

所有核心操作均支援非同步版本：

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

## 鏈路追蹤（OpenTelemetry）

驅動內建 `ActivitySource` 埋點（來源名稱 `NewLife.MySql`），輸出 `Open`（連線）、`Execute`（命令，涵蓋讀取器生命週期）、`Commit` / `Rollback`（交易）四類跨度，屬性遵循 OpenTelemetry 穩定資料庫語意慣例（`db.system.name` / `db.query.text` / `server.address` / `error.type` 等）。OpenTelemetry SDK 由使用方自備，驅動零新增相依性：

```csharp
using var tracerProvider = Sdk.CreateTracerProviderBuilder()
    .AddSource("NewLife.MySql")
    .AddOtlpExporter()
    .Build();
```

- **生效範圍**：`net6.0` 及以上；低版本與無訂閱者時為零額外負擔的空實作
- **隱私提示**：`db.query.text` 會記錄命令文字，建議使用參數化查詢，避免常值進入遙測

---

## 連線集區

連線集區預設啟用，無需額外設定。每個唯一連線字串對應獨立連線集區。

- 開啟連線時自動從集區取得
- 關閉連線時自動歸還（不中斷 TCP）
- 無效連線自動移除
- 新連線依需求建立
- **網路斷線自動重連**：偵測到連線中斷時自動重試，提升長連線場景穩定性

### 連線集區參數設定

| 參數 | 預設值 | 說明 |
|------|--------|------|
| MinPoolSize | 0 | 最小連線數 |
| MaxPoolSize | 100 | 最大連線數 |
| ConnectionLifeTime | 0 | 連線存活期（秒），0 表示永不過期 |
| ConnectionIdleTime | 300 | 閒置逾時（秒），逾時後回收 |
| ValidationInterval | 30 | 閒置驗證間隔（秒） |
| PoolExpireTime | 600 | 整個連線池閒置過期時間（秒），0 表示不清理 |

```csharp
var connStr = "Server=localhost;Database=mydb;...;MinPoolSize=5;MaxPoolSize=50;ConnectionLifeTime=3600;";
```

---

## XCode ORM 整合

透過 `MySqlClientFactory` 自動註冊為 XCode 的 MySQL 驅動：

```csharp
using XCode.DataAccessLayer;

DAL.AddConnStr("mysql", "Server=localhost;Database=mydb;User Id=root;******;", null, "MySql");

var dal = DAL.Create("mysql");
var tables = dal.Tables;
```

---

## 切換資料庫

### ChangeDatabase（建議）

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=db1;...");
conn.Open();
conn.ChangeDatabase("db2"); // Internally Close + Reopen
```

> ⚠️ 不支援在交易中途切換（交易會遺失），建議為每個資料庫建立獨立連線。

### SqlClient.SetDatabaseAsync（低階 API）

```csharp
await conn.Client.SetDatabaseAsync("information_schema"); // COM_INIT_DB
```

不關閉連線，僅切換伺服器端目前資料庫，適合臨時查詢場景。

---

## OceanBase / TiDB 支援

驅動依握手封包版本字串自動偵測資料庫類型，連線方式與 MySQL 完全相同：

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

基礎 SQL、交易、參數化查詢、批次操作均相容。

---

## 多目標框架

| 框架 | 說明 |
|------|------|
| `net45` / `net461` | .NET Framework，相容於舊專案 |
| `netstandard2.0` / `netstandard2.1` | 跨平台相容，支援非同步 Dispose |
| `net6.0` | 額外支援 DbBatch API |
| `net10.0` / `net11.0` | 最新 .NET，最佳效能 |

---

## NativeAOT 部署

驅動在 `net8.0+` 目標框架下已通過 NativeAOT 實際發行驗證（win-x64 與 linux-x64 本機實測及 CI，27 個場景煙霧測試全數通過、ILC 0 警告，實體對應路徑在 `IsDynamicCodeSupported=False` 下執行），發行原生程式**無需任何呼叫端修補**；CI 依 RID 矩陣持續防回歸（win-x64 / linux-x64 / linux-arm64 / win-arm64 / osx-x64 / osx-arm64 / musl，以及龍芯 linux-la64 的 QEMU 模擬煙霧測試），並依裁剪模式（`TrimMode=partial` 與 `full`；後兩組處於觀察期）持續防回歸：

```xml
<PropertyGroup>
  <PublishAot>true</PublishAot>
</PropertyGroup>
```

```powershell
dotnet publish -c Release -r linux-x64
```

| 說明 | 內容 |
|------|------|
| 生效範圍 | `net8.0+`；`net6.0` 需實驗開關，更早框架不支援 |
| 已驗證能力 | 連線/驗證（含握手連線屬性）、同步與非同步查詢、伺服器端預備語句、批次（字典/陣列/值陣列/管線化）、交易、預存程序、Schema 中繼資料、DbDataSource、DataAdapter、MySqlBulkCopy、壓縮通訊協定、Binlog 訂閱、鏈路追蹤 |
| 注意事項 | `MySqlDataAdapter` 的 Fill/FillSchema/Update 系列帶有 `RequiresUnreferencedCode` 標註（與 `DbDataAdapter` 一致），裁剪應用依 System.Data 語意在呼叫端宣告保留責任。實體對應（`ReadModelsAsync<T>`）執行時分支：JIT 使用 `Expression.Compile`，NativeAOT/裁剪建置使用反射——兩條路徑都不需要解譯器 |
| 裁剪模式 | 除 full 裁剪的 NativeAOT 外，`PublishTrimmed=true` 搭配 .NET 8 預設的 `TrimMode=partial` 亦已驗證（無 IL 告警、煙霧測試通過）；見 CI 的 `native-smoke-trim` 作業 |
| 行動裝置 | iOS 強制 AOT，Android 商店發行預設裁剪；`MobileSmoke` 範例加上 `-p:MobileSmokeLinkMode=SdkOnly` 可執行真實連結器裁剪 |
| 詳細評估 | [AOT 相容性評估](Doc/AOT兼容性评估.md) |

---

## 注意事項

1. **MySQL 版本**：支援 5.x 及以上，建議 8.0+
2. **字元編碼**：預設 UTF-8
3. **ChangeDatabase**：透過 Close/Reopen 實作，不支援交易中切換，建議使用獨立連線
4. **管線化執行**：僅適用於 DML 批次操作，不適用於 SELECT 查詢

---

## 相關文件

| 文件 | 說明 |
|------|------|
| [需求文件](Doc/需求文档.md) | 願景、核心目標、功能方向 |
| [功能清單](Doc/功能清单.md) | 功能實作/測試/註解三維狀態追蹤 |
| [架構設計](Doc/架构设计.md) | 架構概覽、通訊協定實作、技術選型、設計決策、驅動比較 |
| [效能測試報告](Doc/性能测试报告.md) | 批次寫入與讀取路徑的基準測試詳細資料 |
| [競品分析報告](Doc/竞品分析报告.md) | 能力、定位、優缺點與待追趕項比較 |
| [更新記錄 (中文)](Doc/ChangeLog.md) | 中文版版本更新記錄 |
| [Changelog (EN)](Doc/ChangeLog.en.md) | English release changelog |
| [English README](README.md) | 含效能圖表的英文文件 |
| [移轉指南：MySql.Data → NL](Doc/迁移指南_MySqlData.md) | 從 Oracle 官方驅動移轉的步驟與注意事項 |
| [移轉指南：MySqlConnector → NL](Doc/迁移指南_MySqlConnector.md) | 從社群主流驅動移轉的步驟與注意事項 |

## 生態版圖

NewLife 生態按相依分層，各專案獨立版本、獨立發行。下面的版圖在所有 NewLife 儲存庫中逐字一致；每個專案連結到程式碼儲存庫與對應的 NuGet 套件。

| 專案 | 一句話定位 | 下載量 |
| --- | --- | --- |
| **基礎底座** | | |
| [NewLife.Core](https://github.com/NewLifeX/X) | NewLife 生態的基礎核心函式庫：統一提供日誌、設定、快取、網路、序列化、排程與 APM 追蹤，兼顧高效能與低記憶體配置。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Core?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Core) |
| [NewLife.XCode](https://github.com/NewLifeX/NewLife.XCode) | 高效能 .NET 資料中介層：以多層快取、自動分表分庫與強型別查詢支撐百億級單表，相容數十種資料庫。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCode?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCode) |
| [NewLife.Net](https://github.com/NewLifeX/NewLife.Net) | 高效能 .NET 網路通訊函式庫：支援 TCP/UDP 與 SRMP 協定，單機實測 177 萬 pps、400 萬個長連線。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Net?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Net) |
| [NewLife.Remoting](https://github.com/NewLifeX/NewLife.Remoting) | 統一的 .NET 遠端通訊框架：以 SRMP、HTTP 與 WebSocket 承載 RPC、串流推送、裝置指令下達與自動更新。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Remoting?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Remoting) |
| [NewLife.Agent](https://github.com/NewLifeX/NewLife.Agent) | 面向長期執行 .NET 應用程式的跨平台服務框架：將應用程式安裝為系統服務，統一提供啟動與停止、監控、重新啟動與自我修復。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Agent?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Agent) |
| [NewLife.Templates](https://github.com/NewLifeX/NewLife.Zero) | NewLife 專案的 dotnet new 範本集：涵蓋管理後台、WebApi、資料層、背景工作、系統常駐服務與網路服務。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Templates?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Templates) |
| **資料儲存與訊息** | | |
| [NewLife.Redis](https://github.com/NewLifeX/NewLife.Redis) | 高效能 .NET Redis 用戶端：微秒級延遲，內建連線集區與訊息佇列，並相容阿里雲、騰訊雲與華為雲的 Redis 服務。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Redis?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Redis) |
| [NewLife.RocketMQ](https://github.com/NewLifeX/NewLife.RocketMQ) | 純受控 .NET RocketMQ 用戶端：支援 Remoting 與 gRPC 雙協定連線，零第三方相依，相容 Apache RocketMQ 與多家雲端訊息佇列服務。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.RocketMQ?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.RocketMQ) |
| [NewLife.MQTT](https://github.com/NewLifeX/NewLife.MQTT) | 零第三方相依的 MQTT 協定實作：同一個套件提供用戶端與 Broker，涵蓋 3.1 至 5.0，內建叢集、橋接與規則引擎。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MQTT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MQTT) |
| [NewLife.NovaDb](https://github.com/NewLifeX/NewLife.NovaDb) | 純 C# 混合式資料庫：內嵌與網路雙模運作，一套引擎融合關聯式、時序、訊息佇列與鍵值儲存，複製資料夾即可備份與遷移。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.NovaDb?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.NovaDb) |
| [NewLife.MySql](https://github.com/NewLifeX/NewLife.MySql) | 純 C#、零第三方相依的 MySQL ADO.NET 驅動程式：以管線化批次寫入與端到端非同步提升吞吐量，支援 XCode 與 EF。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MySql?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MySql) |
| [NewLife.TDengine](https://github.com/NewLifeX/NewLife.TDengine) | 純 C# TDengine ADO.NET 驅動程式：依位址自動選擇 REST、WebSocket 或原生 RPC，前兩者無須本機動態函式庫。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.TDengine?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.TDengine) |
| [NewLife.Presto](https://github.com/NewLifeX/NewLife.Presto) | 純 C#、零第三方相依的 ADO.NET 驅動程式：同一個套件相容 PrestoDB 與 Trino，優先支援 XCode，並支援唯讀 EF Core/EF6。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Presto?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Presto) |
| **Web 與分散式** | | |
| [NewLife.Cube](https://github.com/NewLifeX/NewLife.Cube) | 面向 .NET 的後台快速開發基礎設施：定義實體即可得到具備使用者權限與標準 API 的管理後台，內建 SSO、OAuth 伺服器與多租戶能力。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube) |
| [NewLife.Cube.Vue](https://github.com/NewLifeX/NewLife.Cube/tree/master/NewLife.Cube.Vue) | 魔方 Vue 3 + Element Plus 前端外觀套件：後端定義控制器與欄位中繼資料後，即可得到可用的 CRUD 頁面，支援局部覆寫與微前端組裝。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.Vue?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.Vue) |
| [NewLife.Cube.React](https://github.com/NewLifeX/NewLife.Cube.React) | 魔方 React 19 + Ant Design 6 前端外觀套件：依後端欄位中繼資料產生清單與表單，與 NewLife.Cube 搭配並引用套件，即可獲得完整的管理後台。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.React?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.React) |
| [Stardust](https://github.com/NewLifeX/Stardust) | 把分散式應用的服務註冊與探索、設定、監控、發布與閘道集中在同一個平台，應用程式只要加入兩行程式碼，並在節點安裝一個代理程式即可接入。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Stardust?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Stardust) |
| [AntJob](https://github.com/NewLifeX/AntJob) | 純 .NET 的分散式任務排程與即時資料運算平台：將大型任務拆成可並行處理的分片，失敗時自動重試，業務端只需撰寫一個 Handler。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AntJob?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AntJob) |
| **AI、介面與視覺** | | |
| [NewLife.AI](https://github.com/NewLifeX/NewLife.AI) | 面向 .NET 的開源 AI 基礎函式庫：以統一的 IChatClient 介面接入 47 家模型服務供應商，提供函式呼叫、MCP、多模態與多智慧代理能力。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AI) |
| [ChatAI](https://github.com/NewLifeX/NewLife.AI/tree/master/NewLife.ChatAI) | 基於 NewLife.AI 的開源且標準化 Web 對話系統與 AI 閘道：提供多模型對話、技能與用量管理，可獨立部署或嵌入 ASP.NET Core。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ChatAI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ChatAI) |
| [NewLife.Imaging](https://github.com/NewLifeX/NewLife.Imaging) | 純受控 .NET 影像基礎函式庫：無須系統圖形元件即可完成多格式編解碼、像素處理與 2D 渲染，並支援 NativeAOT。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Imaging?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Imaging) |
| [NewLife.UI](https://github.com/NewLifeX/NewLife.UI) | 面向工控 HMI、監控面板與資訊技術應用創新（信創）辦公的跨平台介面框架：純受控提供介面樹、版面配置、樣式與輸入路由，優先採用原生橋接，並以自繪作為備援。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UI) |
| [NewLife.Vision](https://github.com/NewLifeX/NewLife.Vision) | 面向 .NET 的視覺理解函式庫：將像素轉化為可檢索、可供決策的文字、條碼、物件目標與人臉辨識結果，且辨識引擎可替換。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Vision?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Vision) |
| [NewLife.ML](https://github.com/NewLifeX/NewLife.ML) | 面向 .NET 的表格與流水資料機器學習函式庫：透過取得資料、訓練、儲存、預測四步，將業務資料表變成可部署的模型，並透過 ONNX 重用外部訓練成果。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ML?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ML) |
| **工業與物聯網** | | |
| [NewLife.IoT](https://github.com/NewLifeX/NewLife.IoT) | 物聯網標準函式庫：定義統一的驅動程式介面、物模型與傳輸契約，讓 IoT 平台與硬體驅動程式解除耦合，並提供序列埠、TCP、HTTP 等通用驅動程式。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IoT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IoT) |
| [NewLife.Modbus](https://github.com/NewLifeX/NewLife.Modbus) | 工業現場 Modbus 協定函式庫：主端與從端功能齊備，涵蓋 19 個功能碼與 TCP/UDP/RTU/ASCII 傳輸，支援合併連續位址以批次擷取資料。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Modbus?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Modbus) |
| [NewLife.Siemens](https://github.com/NewLifeX/NewLife.Siemens) | 西門子 S7 協定函式庫：純受控存取 S7-200 至 S7-1500 等系列，支援 DB 與輸入/輸出區的讀寫，內建 PLC 模擬器，並可作為 IoT 標準驅動程式。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Siemens?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Siemens) |
| [NewLife.Omron](https://github.com/NewLifeX/NewLife.Omron) | 歐姆龍 PLC 協定函式庫：以 FINS/TCP、FINS/UDP 與 HostLink 涵蓋網路與序列埠機型，零第三方相依即可讀寫儲存區並監控裝置。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Omron?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Omron) |
| [NewLife.Melsec](https://github.com/NewLifeX/NewLife.Melsec) | 三菱 PLC 通訊函式庫：以序列埠 FxLinks 與 MC、SLMP 乙太網路訊框涵蓋 FX、Q、iQ-R 等系列，純受控且不依賴商業授權函式庫。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Melsec?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Melsec) |
| [NewLife.Schneider](https://github.com/NewLifeX/NewLife.Schneider) | 施耐德 PLC 通訊驅動程式：以 Modbus TCP 解析 %MW、%M、%I、%QW 等原生位址，透過標籤式讀寫與自動型別轉換，免去處理協定細節。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Schneider?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Schneider) |
| [NewLife.OPC](https://github.com/NewLifeX/NewLife.OPC) | OPC UA 與 OPC DA 協定驅動程式：將兩類 OPC 伺服器統一為 IoT 點位讀寫介面，傳回附帶品質碼與時間戳記的結果，適用於製程控制與製造業資料擷取。 | [![OPC UA](https://img.shields.io/nuget/dt/NewLife.OpcUa?style=flat-square&logo=nuget&label=OPC%20UA)](https://www.nuget.org/packages/NewLife.OpcUa) [![OPC DA](https://img.shields.io/nuget/dt/NewLife.OpcDa?style=flat-square&logo=nuget&label=OPC%20DA)](https://www.nuget.org/packages/NewLife.OpcDa) |
| [NewLife.BACnet](https://github.com/NewLifeX/NewLife.BACnet) | BACnet/IP 樓宇自動化協定堆疊：純受控實作裝置探索、屬性讀寫、COV 變更訂閱與警報處理，同時具備用戶端與伺服器端，可作為 IoT 平台驅動程式。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.BACnet?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.BACnet) |
| [NewLife.LoRa](https://github.com/NewLifeX/NewLife.LoRa) | LoRaWAN 網路與應用伺服器完整堆疊：以純 C# 實作，可連接 Semtech 閘道並完成 OTAA/ABP 加入網路、Class A/C 下行排程與資料保存。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.LoRa?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.LoRa) |
| [ZeroIoT](https://github.com/NewLifeX/ZeroIoT) | 輕量級物聯網平台與邊緣閘道：南向透過 NewLife.IoT 驅動程式擷取裝置資料，北向經 HTTP/MQTT 回報並下達控制指令，可作為自訂平台的開發起點。 | — |
| **車聯網** | | |
| [NewLife.JT808](https://github.com/NewLifeX/NewLife.JT808) | JT/T 808 車輛定位與監控完整方案：涵蓋 2011/2013/2019 三版協定與 70+ 訊息體，並搭配 TCP 閘道、Web 管理與訊息消費服務。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT808?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT808) |
| [NewLife.JT809](https://github.com/NewLifeX/NewLife.JT809) | JT/T 809 部標平台互連協定：提供上級與下級運輸監管平台的用戶端與伺服器端，支援鏈路加密，涵蓋 2011/2013/2019 三版業務訊息。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT809?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT809) |
| [NewLife.JT1078](https://github.com/NewLifeX/NewLife.JT1078) | JT/T 1078 車載視訊協定：解析 RTP 並轉封裝為 FLV/fMP4，提供 TCP/UDP 連線、HTTP/WebSocket 直播與錄影回放。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT1078?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT1078) |
| **領域元件** | | |
| [NewLife.Office](https://github.com/NewLifeX/NewLife.Office) | 面向 .NET 的開源辦公文件函式庫：以零外部相依統一讀寫 Excel、Word、PPT、PDF 等格式，並為 AI 編輯提供結構快照與錨點修補。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Office?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Office) |
| [NewLife.Audio](https://github.com/NewLifeX/NewLife.Audio) | 面向 .NET 的跨平台音訊處理函式庫：以純受控為優先，實作編解碼、DSP、語音前處理與容器讀寫，訊號鏈可自由組合。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Audio?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Audio) |
| [NewLife.Video](https://github.com/NewLifeX/NewLife.Video) | 面向物聯網監控與即時串流媒體的 .NET 視訊函式庫：以影格級 API 編排編解碼、容器與串流推送，涵蓋 ONVIF、GB/T 28181 等視訊場景。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Video?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Video) |
| [NewLife.Map](https://github.com/NewLifeX/NewLife.Map) | 以單一 IMap 介面統一百度、高德、騰訊、天地圖等地理服務，內建座標互轉與多 Key 熔斷，業務切換廠商時無須修改程式碼。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Map?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Map) |
| [NewLife.IP](https://github.com/NewLifeX/NewLife.IP) | 適用於伺服器端的 IPv4 歸屬地函式庫：離線時以記憶體映射二分搜尋避免載入整張表，也可啟用具快取的線上查詢，資料檔會自動更新。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IP?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IP) |
| [NewLife.Holiday](https://github.com/NewLifeX/NewLife.Holiday) | 面向出勤、排班與計費的離線中國假期函式庫：內建歷年放假與調休安排，可推算未來年份，並附農曆與二十四節氣。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Holiday?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Holiday) |
| **工具與產品** | | |
| [CrazyCoder](https://github.com/NewLifeX/XCoder) | 面向開發者與維運人員的跨平台離線工具箱：整合程式碼產生、網路與工業裝置偵錯、加解密、正規表示式與文字處理等常用功能。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCoder?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCoder) |
| [NewLife.UnitTest](https://github.com/NewLifeX/NewLife.UnitTest) | xUnit 測試執行順序控制函式庫：可依原始碼順序執行，也能以 TestOrder 屬性指定優先順序，讓有先後相依的測試案例依預期執行。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UnitTest?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UnitTest) |
| [XProxy](https://github.com/NewLifeX/XProxy) | 代理伺服器宿主：在單一處理序中同時託管 NAT 連接埠轉送、HTTP 正向與反向代理，可安裝為系統服務，支援設定熱更新與 NativeAOT。 | — |
| [GitCandy](https://github.com/NewLifeX/GitCandy) | 開箱即用的自架 Git 平台：支援公有、私有儲存庫與團隊、個人兩級權限，內建程式碼瀏覽、Blame 審閱與操作稽核。 | — |
| [LuckyClover](https://github.com/NewLifeX/LuckyClover) | 可由舊版宿主啟動的 .NET 執行階段安裝程式：依作業系統自動選擇 LTS/STS 版本並進行無提示安裝，涵蓋老舊的 Windows 與 Linux。 | — |

> 徽章取自各專案的主要 NuGet 套件；OPC 並列展示 UA 與 DA 兩個套件，其他主題套件、擴充套件與衛星套件請見對應的 NuGet 頁面。未列於表中的其他元件（Office 擴充、各類協定驅動程式與外觀套件等）請見 [NewLifeX 組織](https://github.com/NewLifeX) 與 [newlifex.com](https://newlifex.com)。

## 新生命開發團隊

<img src="https://newlifex.com/logo.png" width="48" align="right" alt="NewLife" />

新生命團隊（NewLife）成立於 2002 年，二十餘年來專注於 .NET、物聯網與 AI 技術生態，主導開源專案近百個（生態版圖收錄 48 個主幹專案），以「學無先後，達者為師」為信條。

開源專案涵蓋電力、物流快遞、醫療健康、汽車電子、工業控制、教育、跨境電商、企業管理、網際網路、大數據與資訊技術應用創新（信創）等行業，為這些行業提供軟硬體一體化解決方案。

開源元件在 NuGet 累計下載 <!--nuget-total:start-->6.97M<!--nuget-total:end--> 次（全生態口徑，截至 2026-12）。

官網：https://newlifex.com · 開源組織：https://github.com/NewLifeX · NuGet：https://www.nuget.org/profiles/newlife

<details>
<summary>微信公眾號：智能大石头（掃碼關注）</summary>

![智能大石头](https://newlifex.com/stone.jpg)

</details>

## 授權條款

本專案採用 [MIT](LICENSE) 授權條款。
