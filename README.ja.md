# NewLife.MySql — 純粋 C# 製ハイパフォーマンス MySQL ドライバー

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
🌐 [English](README.md) | [简体中文](README.zh-CN.md) | [繁體中文](README.zh-TW.md) | [Español](README.es.md) | [Deutsch](README.de.md) | [Français](README.fr.md) | [Português](README.pt.md) | [Русский](README.ru.md) | [한국어](README.ko.md) | [العربية](README.ar.md)
<!-- lang:end -->

**NewLife.MySql** は NewLife チームによる純粋 C# 製の MySQL クライアントドライバーです。標準の ADO.NET インターフェースを基盤に、MySQL プロトコル層（Protocol Version 10）を TCP 上で直接実装しています。依存は `NewLife.Core` のみで、**サードパーティ依存ゼロ**、**全経路で真の非同期**、**MIT ライセンス**による商用利用も安心です。

独自の**パイプライン化バッチ実行**（Pipeline）は、ローカル実測で 1,000 行のバッチ書き込みを 2,473ms から 70ms に短縮します（行単位の自動コミット基準で 35×）。バッチサイズとネットワーク遅延が大きいほど効果が高く、大規模データのバッチ処理や信創（中国国産化）代替の場面に適しています。

> ℹ️ 本日本語版は [English README](README.md) と同一バッチで保守しています。

---

## 設計目標

| 目標 | 説明 |
|------|------|
| **軽量かつ最小限** | ADO.NET 標準の CRUD、トランザクション、パラメーター化クエリ、ストアドプロシージャ、バッチ操作のみを提供 |
| **ハイパフォーマンス** | 追加メモリ割り当てゼロ（`ArrayPool` / `OwnerPacket`）、真の非同期 I/O、パイプライン化バッチ実行 |
| **完全な国産スタック** | コアコードは完全に自主管理で MIT ライセンスで copyleft 義務がなく、信創環境に適合 |
| **大規模データに適合** | 辞書パラメーターセット / 配列バインド / パイプライン化 / 複数行 VALUES / DbBatch により、数万行から数百万行までをカバー |
| **広範な互換性** | `net45` 〜 `net11` の全バージョン、MySQL 5.x 〜 9.0+、OceanBase / TiDB / Doris / Aurora / CloudSQL と互換、`net8.0+` で NativeAOT をサポート |

## コア機能

| 機能 | 説明 |
|------|------|
| 接続管理 | MySQL 5.x / 8.0 / 9.0+、`mysql_native_password` + `caching_sha2_password` + `authentication_webauthn` の複数認証方式 |
| Unix Socket | Unix Domain Socket によるローカル接続をサポートし、TCP のオーバーヘッドはゼロ |
| 圧縮プロトコル | zlib 圧縮転送（`UseCompression`）に対応。オプションの `NewLife.MySql.Zstd` パッケージで zstd も利用可能 |
| クエリ実行 | `ExecuteReader` / `ExecuteScalar` / `ExecuteNonQuery`、完全な ADO.NET インターフェース |
| パラメーター化クエリ | クライアント側でのパラメーター置換、`@パラメーター名` 構文、自動エスケープによるインジェクション防止 |
| プリペアドステートメント | `Prepare()` は `COM_STMT_PREPARE` バイナリプロトコルを使用し、全体設定の `UseServerPrepare` スイッチも選択可能 |
| バッチ操作 | `ExecuteBatch` / `ExecuteArrayBatch` / パイプライン化 / 複数行 VALUES / DbBatch / `MySqlBulkCopy` |
| パイプライン実行 | `Pipeline=true` でまとめて送信し、まとめて受信。ネットワーク往復は一度だけ。ローカル実測で 1,000 行あたり 35×、バッチサイズと遅延が大きいほど効果が高まる |
| トランザクション | `BeginTransaction` / `Commit` / `Rollback`、4 種類の分離レベル、自動ロールバック |
| ストアドプロシージャ | `CommandType.StoredProcedure`、IN/OUT パラメーターをサポート |
| SSL/TLS | `SslMode=Preferred/Required`、TLS 1.2/1.3 をサポート |
| 接続プール | 既定で有効、接続文字列ごとにプールを分割、有効期間とアイドル検証を設定可能、ヘルスチェックと回収を自動化 |
| 非同期メソッド | 全経路 `async/await`：`OpenAsync` / `ExecuteReaderAsync` / `ReadAsync` など |
| スキーマクエリ | Tables / Columns / Indexes / Databases などのメタデータに加え、インデックス/外部キーの拡張クエリ |
| DbDataSource | .NET 7+ 形式の `MySqlDataSource`、依存性注入をサポート |
| トレーシング | 組み込みの `ActivitySource` 計装（ソース名 `NewLife.MySql`）。Open / Execute / Commit / Rollback のスパンを出力し、OpenTelemetry の安定版セマンティック規約に準拠。購読者がいない場合のオーバーヘッドはゼロ |
| DbBatch | .NET 6+ 標準の ADO.NET バッチ API |
| 空間データ | MySQL Geometry 型、`MySqlGeometry` による WKB ラッパー |
| EF Core | 別パッケージ `NewLife.MySql.EntityFrameworkCore` を通じてサポート |
| XCode 連携 | `MySqlClientFactory` により自動登録され、XCode ORM とシームレスに統合 |

---

## ハイライト

### 🚀 パイプライン化バッチ実行（Pipeline）

`COM_STMT_PREPARE + COM_STMT_EXECUTE` バイナリプロトコルを基盤とする独自のパイプラインモード：

- **Phase 1**：すべての EXECUTE パケットをまとめて構築・送信し、最後のパケットのみ Flush する
- **Phase 2**：すべての OK/Error 応答を順番にまとめて読み取り、影響行数を累積する
- TCP スタックが小さなパケットを結合する（Nagle アルゴリズム）ため、ネットワーク往復は一度だけになる

**実測データ**（.NET 10 + MySQL 8.0.26 localhost、パイプライン化＋トランザクション vs 逐行自動コミットベースライン）：

| シナリオ | 逐行ベースライン | Pipeline(tx) | 高速化倍率 |
|------|------:|------:|------:|
| 100 行 INSERT | 244ms | 20ms | 12.2× |
| 1,000 行 INSERT | 2,473ms | 70ms | **35.3×** |

**3 ドライバーの性能データ**（10,000 行のバッチ操作）：

| 操作 | NewLife パイプライン + 配列バインド（tx） | MySql.Data プリペアドループ（tx） | MySqlConnector プリペアドループ（tx） |
|------|------:|------:|------:|
| INSERT | 814ms | 1,089ms | 1,135ms |
| UPDATE | 856ms | 1,151ms | 1,196ms |
| DELETE | 816ms | 1,091ms | 1,126ms |

> ローカル LAN でも数千行で **35×** の高速化を達成し、バッチサイズと遅延が大きいほど効果が高まります。MySql.Data と MySqlConnector には同等の配列バインド/パイプライン API がないため、競合の数値はトランザクション内でプリペアドステートメントを逐行実行したものです。`MySqlBatch`/`AllowBatch` の複数ステートメント経路は本テストの対象外です。詳細と方法は[性能テストレポート](Doc/性能测试报告.md)を参照してください。

### 📊 読み取り経路とトレードオフ

**読み取り性能**（10,000 行、ms、小さいほど良い。NewLife はドライバー内蔵の `ReadTableAsync`/`ReadModelsAsync` を使用し、他の 2 つは同じ NewLife `DbTable` ヘルパーを ADO.NET リーダー上で使用）：

| シナリオ | NewLife | MySql.Data | MySqlConnector | 注記 |
|------|------:|------:|------:|------|
| 一括読み取り（BulkRead） | **6.61** | 9.11 | 6.98 | MySqlConnector より 5% 低い、MySql.Data より 27% 低い |
| DbTable 充填 | **6.67** | 22.34 | 6.95 | MySqlConnector より 4% 低い、MySql.Data より 70% 低い |
| エンティティマッピング（ReadModels） | **6.72** | 24.38 | 10.01 | MySqlConnector より 33% 低い、MySql.Data より 72% 低い |
| 逐行ポイント検索 | 1,181 | 1,374 | **1,141** | MySqlConnector より 3.5% 高い、MySql.Data より 14% 低い |

> MySqlConnector は成熟した高性能ドライバーであり、汎用用途の優れた選択肢です。これらの数値は単一のローカル環境によるもので、独自のスキーマとネットワークで検証してください。詳細な方法：[性能テストレポート](Doc/性能测试报告.md)。

**ドライバーの選び方**

| 優先したいこと | 推奨ドライバー |
|------|------|
| 大規模バッチ DML、内蔵エンティティマッピング、net45 ターゲット、国産データベース適応 | NewLife.MySql |
| 最大のコミュニティと ORM/ツールエコシステム、優れた総合性能 | MySqlConnector |
| Oracle の商用サポートと公式認定 | MySql.Data |

3 つのドライバーはいずれも本番環境に適しています。ベンチマークの差はハードウェア、ネットワーク、スキーマ、ワークロードによって異なります。

### 🔧 6 種類のバッチ操作オプション

| オプション | API | 用途 |
|------|-----|---------|
| 辞書パラメーターセット | `ExecuteBatch` | コレクションから供給される動的パラメーター |
| 値配列バインド | `ExecuteBatchValues` | 一括インポート（`MySqlBulkCopy` の内部処理）、辞書/パラメーターオブジェクトの割り当てゼロ |
| 配列バインド | `ExecuteArrayBatch` | 大容量 DML、Oracle スタイル |
| パイプライン化 | `Pipeline=true` | 数万/数十万行、データセンター間 |
| 複数行 VALUES | SQL の連結 | 純粋な INSERT バッチ |
| DbBatch (.NET 6+) | `CreateBatch` | 異なる SQL 文の混在バッチ |

### 🛡️ サードパーティ依存ゼロ

依存は `NewLife.Core`（同じく NewLife チーム製）のみで、MIT ライセンスで copyleft 義務がなく、商用利用も安心です。信創環境や厳格なセキュリティ監査が求められる場面に適しています。

### ⚡ 徹底したパフォーマンス最適化

- `ArrayPool<T>` + `OwnerPacket` により追加割り当てゼロ
- `Pool.StringBuilder` / `Pool.MemoryStream` を全面的にプール化
- 全経路 `async/await`、`sync-over-async` のアンチパターンなし
- 必要最小限のフィールドのみを読む簡潔なプロトコル解析

### 🌐 広範な互換性

- **フレームワーク**：`net45` / `net461` / `netstandard2.0` / `netstandard2.1` / `net6.0` / `net8.0` / `net10.0` / `net11.0`
- **NativeAOT**：`net8.0+` でトリミングと NativeAOT をサポート（`IsAotCompatible`、`AotSmoke` スモークテストと CI の RID + トリムモードマトリクスによる回帰保護あり。必須は win-x64 / linux-x64 / linux-arm64。partial/full トリムと LoongArch linux-la64 は観察期間中）。詳細は [AOT 互換性評価](Doc/AOT兼容性评估.md) を参照
- **MySQL**：5.5 〜 9.0+、`mysql_native_password` + `caching_sha2_password`
- **互換データベース**：OceanBase、TiDB、Doris（自動検出）、Aurora / CloudSQL（クラウドデータベース）、MariaDB（基本機能）
- **条件付きコンパイル**：フレームワークごとに最適な実装を自動選択

---

## 機能比較

3 つのドライバーはいずれも活発に保守され、本番環境で利用できます。「—」は組み込みの同等機能がないことを示し、実装不可能という意味ではありません。機能は各プロジェクトのソースコードとドキュメントで確認しました（2026-11）。

| 機能 | NewLife.MySql | MySqlConnector | MySql.Data (Oracle) |
|------|:---:|:---:|:---:|
| **保守体制 / コミュニティ** | NewLife チーム、NewLife エコシステムに集中 | オープンソースコミュニティ、幅広い採用 | Oracle、商用サポート |
| **ライセンス** | **MIT** | MIT | GPLv2 + FOSS 例外、または商用ライセンス |
| **パッケージ依存** | **1**（NewLife.Core） | 1~4（ターゲットによる） | 5~6 |
| **対象フレームワーク** | net45~net11 | net462~net11 | net462~net11 |
| **真の非同期 I/O** | ✅ | ✅ | ✅（8.0.33+） |
| **パイプライン化プリペアドバッチ** | ✅ `Pipeline` + 配列バインド | —（`MySqlBatch` はコマンドを連結） | —（`AllowBatch` 複数ステートメント） |
| **辞書パラメーターセットバッチ** | ✅ | — | — |
| **配列バインドバッチ** | ✅ | — | — |
| **DbBatch (.NET 6+)** | ✅ | ✅ | — |
| **DbDataSource (.NET 7+)** | ✅ | ✅ | — |
| **DataAdapter** | ✅ | ✅（同期のみ） | ✅ |
| **一括インポート** | ✅ MySqlBulkCopy | ✅ MySqlBulkCopy | ✅ MySqlBulkLoader |
| **WebAuthn 認証** | ✅ | — | ✅ |
| **Unix Socket** | ✅ | ✅ | ✅ |
| **圧縮** | ✅ zlib + オプション zstd | ✅ zlib；zstd（.NET 11） | ✅ zlib |
| **OpenTelemetry トレーシング** | ✅ 内蔵 | ✅ 内蔵 | ✅ 別パッケージ（8.1+） |
| **EF Core / EF6** | ✅ 両方とも自社開発 | ✅ EF Core（Pomelo） | ✅ 公式 |
| **NativeAOT (net8.0+)** | ✅ | ✅ | — |
| **XCode ORM 連携** | ✅ | — | — |
| **国産 DB 自動検出（OceanBase/TiDB/Doris）** | ✅ | —（MySQL 互換として利用可能） | —（MySQL 互換として利用可能） |

> 依存関係の数は NuGet メタデータ（2026-11）に基づきます。依存が少ないほどセキュリティ監査が容易になり、依存が多いほど追加機能を得られる場合があります。完全な機能とアーキテクチャの分析は[アーキテクチャ](Doc/架构设计.md)と[競合分析](Doc/竞品分析报告.md)を参照してください。

---

## インストール

```shell
dotnet add package NewLife.MySql
```

```xml
<PackageReference Include="NewLife.MySql" Version="1.0.*" />
```

zstd 圧縮が必要な場合は、オプションのパッケージを追加し、アルゴリズムを指定します：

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

## クイックスタート

### 接続文字列

```
Server=localhost;Port=3306;Database=mydb;User Id=root;******;
```

| パラメーター | 別名 | 既定値 | 説明 |
|------|------|--------|------|
| Server | DataSource, Data Source | - | サーバーアドレス |
| Port | - | 3306 | ポート番号 |
| Database | - | - | データベース名 |
| UserID | Uid, User Id, User | - | ユーザー名 |
| Password | Pass, Pwd | - | パスワード |
| ConnectionTimeout | Connection Timeout | 15 | 接続タイムアウト（秒） |
| CommandTimeout | Default Command Timeout | 30 | コマンドタイムアウト（秒） |
| SslMode | Ssl Mode | Preferred | SSL モード（None/Preferred/Required/VerifyCA/VerifyFull/VerifyIdentity） |
| UseServerPrepare | Use Server Prepare | false | サーバー側プリペアの全体スイッチ |
| Pipeline | Pipelining | false | パイプライン実行スイッチ |

### 接続のオープン

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=mydb;User Id=root;******;");
conn.Open();
// The connection is closed automatically and returned to the pool when the using scope ends
```

### 結果セットのクエリ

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

### スカラーのクエリ

```csharp
using var cmd = new MySqlCommand(conn, "SELECT COUNT(*) FROM users");
var count = cmd.ExecuteScalar();
```

### DML の実行

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES('Tom', 25)");
var affectedRows = cmd.ExecuteNonQuery();

// Shortcut
var rows = conn.ExecuteNonQuery("DELETE FROM logs WHERE created < '2024-01-01'");
```

---

## パラメーター化クエリ

`@パラメーター名` 構文でパラメーターをバインドします。値は自動的にエスケープされ、インジェクションを防ぎます：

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

**サポートされるパラメーター型**：

| .NET 型 | SQL リテラルの例 |
|-----------|---------------|
| `String` | `'hello'`（特殊文字は自動エスケープ） |
| `Int32` / `Int64` などの数値型 | `42` |
| `Boolean` | `1` または `0` |
| `DateTime` | `'2025-07-01 12:30:00'` |
| `Byte[]` | `X'CAFE'` |
| `MySqlGeometry` | WKB 形式のジオメトリデータ |
| `Guid` | `'01234567-89ab-cdef-...'` |
| `Enum` | 数値に変換 |
| `null` / `DBNull.Value` | `NULL` |

---

## トランザクション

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

4 種類の分離レベルをサポートします：`ReadUncommitted` / `ReadCommitted` / `RepeatableRead`（既定）/ `Serializable`

```csharp
using var tr = conn.BeginTransaction(IsolationLevel.ReadCommitted);
```

トランザクションがコミットもロールバックもされずに破棄された場合、自動的にロールバックされます。

---

## ストアドプロシージャ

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

## プリペアドステートメント

`Prepare()` を使うと SQL がサーバー側でコンパイルされ、以降の実行はバイナリプロトコルが使われます：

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

接続文字列で全体設定を有効にすると、すべてのパラメーター化クエリが自動的にバイナリプロトコルを使うようになります：

```
UseServerPrepare=true;
```

---

## バッチ操作

### オプション A：辞書パラメーターセット

同じ SQL を複数セットのパラメーターで実行します。内部で自動的にプリペアされます：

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

### オプション B：配列バインド（Oracle スタイル）

パラメーターの値を配列にし、実行回数を指定します：

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES(@name, @age)");
cmd.Parameters.AddWithValue("name", new[] { "Alice", "Bob", "Charlie" });
cmd.Parameters.AddWithValue("age", new[] { 25, 30, 22 });

var totalAffected = cmd.ExecuteArrayBatch(3);
// or await cmd.ExecuteArrayBatchAsync(3);
```

### オプション C：パイプライン実行

接続文字列で `Pipeline=true` を有効にすると、まとめて送信し、まとめて受信するため、ネットワーク往復は一度だけになります：

```csharp
var connStr = "Server=localhost;Database=mydb;User Id=root;******;Pipeline=true;";
using var conn = new MySqlConnection(connStr);
conn.Open();

using var cmd = new MySqlCommand(conn, "UPDATE users SET age=@age WHERE name=@name");
cmd.Parameters.AddWithValue("age", agesArray);    // Int32[10000]
cmd.Parameters.AddWithValue("name", namesArray);   // String[10000]
var totalAffected = cmd.ExecuteArrayBatch(10000);
```

パイプライン化は INSERT / UPDATE / DELETE で利用でき、辞書パラメーターセットや配列バインドと組み合わせることもできます。ネットワーク遅延が大きいほど（たとえばデータセンターを跨ぐ場合）、効果は大きくなります。

### オプション D：複数行 VALUES

```csharp
var sql = "INSERT INTO users(name, age) VALUES('Alice', 25), ('Bob', 30), ('Charlie', 22)";
conn.ExecuteNonQuery(sql);
```

### オプション E：DbBatch API (.NET 6+)

```csharp
var batch = conn.CreateBatch();
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X1', 10)"));
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X2', 20)"));
batch.BatchCommands.Add(new MySqlBatchCommand("UPDATE users SET age = age + 1 WHERE name = 'X1'"));

using var reader = batch.ExecuteReader();
```

---

## EF Core サポート

`NewLife.MySql.EntityFrameworkCore` パッケージは、.NET 6 / .NET 8 / .NET 10 / .NET 11 をサポートする EF Core データベースプロバイダーを提供します。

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

**サポートされる機能**：

| 機能 | 説明 |
|------|------|
| 型マッピング | Int / Long / String / DateTime / Decimal / Guid / Boolean / Byte[] |
| クエリ変換 | LINQ → MySQL 構文（バッククォート、LIMIT/OFFSET） |
| メソッド変換 | Contains / StartsWith / EndsWith / ToUpper / ToLower / Trim / Replace / Substring / Length |
| メンバー変換 | DateTime.Year / Month / Day / Hour / Minute / Second |
| マイグレーション対応 | CreateTable / AlterColumn / AddColumn / DropColumn / RenameTable / CreateIndex / DropIndex |
| 値生成戦略 | AUTO_INCREMENT の ID 主キー |

---

## SSL/TLS 暗号化接続

```csharp
// Encrypt if the server supports it, otherwise use plaintext
var connStr = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Preferred;";

// Require encryption; throw if the server does not support it
var connStr2 = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Required;";
```

| SslMode | 動作 |
|---------|------|
| `None` / `Disabled` | SSL を使用しない |
| `Preferred` | 暗号化を優先し、未対応なら平文にフォールバック（既定） |
| `Required` | 暗号化を強制 |
| `VerifyCA` / `VerifyFull` / `VerifyIdentity` | 証明書チェーンとホスト名を検証し、不一致時は例外をスロー |

---

## スキーマ情報のクエリ

```csharp
var databases = conn.GetSchema("Databases");  // Database list
var tables = conn.GetSchema("Tables");         // Table list
var columns = conn.GetSchema("Columns");       // Column information
var indexes = conn.GetSchema("Indexes");       // Index information
```

---

## 非同期メソッド

すべての主要操作に非同期版があります：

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

## トレーシング（OpenTelemetry）

ドライバーには `ActivitySource` の計装が組み込まれており（ソース名 `NewLife.MySql`）、4 種類のスパンを出力します：`Open`（接続）、`Execute`（コマンド、リーダーの生存期間をカバー）、`Commit` / `Rollback`（トランザクション）。属性は OpenTelemetry の安定版データベースセマンティック規約（`db.system.name` / `db.query.text` / `server.address` / `error.type` など）に従います。OpenTelemetry SDK は利用側が用意するもので、ドライバーは依存を追加しません：

```csharp
using var tracerProvider = Sdk.CreateTracerProviderBuilder()
    .AddSource("NewLife.MySql")
    .AddOtlpExporter()
    .Build();
```

- **適用範囲**：`net6.0` 以降。それ以前のバージョンや購読者がいない場合はオーバーヘッドゼロのノーオペレーション
- **プライバシーに関する注意**：`db.query.text` はコマンドテキストを記録します。リテラルがテレメトリに入らないよう、パラメーター化クエリの使用を推奨します

---

## 接続プール

接続プールは既定で有効で、追加の設定は不要です。一意な接続文字列ごとに独立したプールが割り当てられます。

- オープン時に自動的にプールから接続を取得
- クローズ時に自動的に返却（TCP 接続は切断されない）
- 無効な接続は自動的に除去
- 必要に応じて新しい接続を作成
- **ネットワーク切断後の自動再接続**：切断された接続を検出すると自動的に再試行し、長時間稼働するシナリオでの安定性を向上

### 接続プールのパラメーター

| パラメーター | 既定値 | 説明 |
|------|--------|------|
| MinPoolSize | 0 | 最小接続数 |
| MaxPoolSize | 100 | 最大接続数 |
| ConnectionLifeTime | 0 | 接続の有効期間（秒）。0 は無期限 |
| ConnectionIdleTime | 300 | アイドルタイムアウト（秒）。経過した接続は回収される |
| ValidationInterval | 30 | アイドル検証の間隔（秒） |
| PoolExpireTime | 600 | 接続プール全体のアイドル期限（秒）。`0` はクリーンアップを無効化 |

```csharp
var connStr = "Server=localhost;Database=mydb;...;MinPoolSize=5;MaxPoolSize=50;ConnectionLifeTime=3600;";
```

---

## XCode ORM 連携

`MySqlClientFactory` により、XCode の MySQL ドライバーとして自動登録されます：

```csharp
using XCode.DataAccessLayer;

DAL.AddConnStr("mysql", "Server=localhost;Database=mydb;User Id=root;******;", null, "MySql");

var dal = DAL.Create("mysql");
var tables = dal.Tables;
```

---

## データベースの切り替え

### ChangeDatabase（推奨）

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=db1;...");
conn.Open();
conn.ChangeDatabase("db2"); // Internally Close + Reopen
```

> ⚠️ トランザクションの途中での切り替えはサポートされません（トランザクションは失われます）。データベースごとに独立した接続を作成してください。

### SqlClient.SetDatabaseAsync（低レベル API）

```csharp
await conn.Client.SetDatabaseAsync("information_schema"); // COM_INIT_DB
```

接続はクローズせず、サーバー側の現在のデータベースのみを切り替えます。一時的なクエリのシナリオに適しています。

---

## OceanBase / TiDB サポート

ドライバーはハンドシェイクパケットのバージョン文字列からデータベース種別を自動検出します。接続方法は MySQL とまったく同じです：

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

基本的な SQL、トランザクション、パラメーター化クエリ、バッチ操作はいずれも互換です。

---

## 対象フレームワーク

| フレームワーク | 説明 |
|------|------|
| `net45` / `net461` | .NET Framework、レガシープロジェクトと互換 |
| `netstandard2.0` / `netstandard2.1` | クロスプラットフォーム互換、非同期 Dispose をサポート |
| `net6.0` | DbBatch API もサポート |
| `net10.0` / `net11.0` | 最新の .NET、最適なパフォーマンス |

---

## NativeAOT デプロイ

`net8.0+` の対象フレームワークでは、ドライバーは実際の NativeAOT 公開検証を通過しています（ローカル実測および win-x64 / linux-x64 の CI。27 のスモークシナリオすべてが ILC 警告 0 で成功、エンティティマッピング経路は `IsDynamicCodeSupported=False` で動作）。ネイティブバイナリの公開に**呼び出し側のパッチは不要**です。CI は RID マトリクス（win-x64 / linux-x64 / linux-arm64 / win-arm64 / osx-x64 / osx-arm64 / musl、および LoongArch linux-la64 向け QEMU エミュレーションスモークテスト）、さらにトリムモード（`TrimMode=partial` と `full`、後者 2 群は観察期間中）で回帰を継続的に防いでいます：

```xml
<PropertyGroup>
  <PublishAot>true</PublishAot>
</PropertyGroup>
```

```powershell
dotnet publish -c Release -r linux-x64
```

| 項目 | 内容 |
|------|------|
| 適用範囲 | `net8.0+`。`net6.0` は実験的スイッチが必要で、それ以前のフレームワークは非対応 |
| 検証済み機能 | 接続/認証（ハンドシェイクの接続属性を含む）、同期・非同期クエリ、サーバー側プリペア、バッチ（辞書/配列/値配列/パイプライン）、トランザクション、ストアドプロシージャ、Schema メタデータ、DbDataSource、DataAdapter、MySqlBulkCopy、圧縮プロトコル、binlog 購読、トレーシング |
| 注意事項 | `MySqlDataAdapter` の Fill/FillSchema/Update 系には `RequiresUnreferencedCode` 注釈が付与されます（`DbDataAdapter` と同様）。トリミングされたアプリケーションは System.Data のセマンティクスに従い、呼び出し側で保持の責任を宣言してください。エンティティマッピング（`ReadModelsAsync<T>`）は実行時に分岐します。JIT では `Expression.Compile`、NativeAOT/トリミングビルドではリフレクションを使用し、どちらの経路もインタープリターを必要としません |
| トリムモード | full トリムの NativeAOT に加え、`PublishTrimmed=true` と .NET 8 既定の `TrimMode=partial` の組み合わせも検証済み（IL 警告なし、スモークテスト通過）。CI の `native-smoke-trim` ジョブを参照 |
| モバイル | iOS は AOT が必須で、Android のストア公開では既定でトリムされます。`MobileSmoke` サンプルは `-p:MobileSmokeLinkMode=SdkOnly` を付けて実行すると、実際のリンカートリムを検証できます |
| 詳細評価 | [AOT 互換性評価](Doc/AOT兼容性评估.md) |

---

## 注意事項

1. **MySQL バージョン**：5.x 以降をサポート、8.0+ を推奨
2. **文字エンコーディング**：既定は UTF-8
3. **ChangeDatabase**：Close/Reopen で実装。トランザクションの途中での切り替えはサポートされないため、独立した接続を使用してください
4. **パイプライン実行**：バッチ DML 操作のみ対象で、SELECT クエリには使用できません

---

## 関連ドキュメント

| ドキュメント | 説明 |
|------|------|
| [要件定義](Doc/需求文档.md) | ビジョン、コア目標、機能の方向性 |
| [機能一覧](Doc/功能清单.md) | 実装/テスト/コメントの 3 次元ステータス追跡 |
| [アーキテクチャ](Doc/架构设计.md) | アーキテクチャ概要、プロトコル実装、技術選定、設計判断、ドライバー比較 |
| [性能テストレポート](Doc/性能测试报告.md) | バッチ書き込みと読み取り経路のベンチマーク詳細 |
| [競合分析](Doc/竞品分析报告.md) | 機能・位置づけ・強み・課題の比較 |
| [変更履歴（中文）](Doc/ChangeLog.md) | 中国語のリリース変更履歴 |
| [変更履歴（EN）](Doc/ChangeLog.en.md) | 英語のリリース変更履歴 |
| [简体中文 README](README.zh-CN.md) | 中国語ドキュメント。本英語版と同一バッチで保守 |
| [移行ガイド：MySql.Data → NL](Doc/迁移指南_MySqlData.md) | Oracle 公式ドライバーからの移行手順と注意点 |
| [移行ガイド：MySqlConnector → NL](Doc/迁移指南_MySqlConnector.md) | 主流コミュニティドライバーからの移行手順と注意点 |

## エコシステムマップ

NewLife エコシステムは依存関係に基づいて階層化され、各プロジェクトは独立したバージョン管理とリリースを行います。以下のマップはすべての NewLife リポジトリで逐語的に同一であり、各プロジェクトはコードリポジトリと対応する NuGet パッケージにリンクしています。

| プロジェクト | 概要 | ダウンロード数 |
| --- | --- | --- |
| **基盤** | | |
| [NewLife.Core](https://github.com/NewLifeX/X) | NewLife エコシステムの基盤となるコアライブラリ：ログ、構成、キャッシュ、ネットワーク、シリアライズ、スケジューリング、APM トレーシングを統一的に提供し、高性能と低アロケーションを両立します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Core?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Core) |
| [NewLife.XCode](https://github.com/NewLifeX/NewLife.XCode) | 高性能 .NET データミドルウェア：多層キャッシュ、自動シャーディング、型付きクエリにより単一テーブルで数百億件級のデータを支え、数十種類のデータベースに対応します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCode?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCode) |
| [NewLife.Net](https://github.com/NewLifeX/NewLife.Net) | 高性能 .NET ネットワーク通信ライブラリ：TCP/UDP と SRMP プロトコルに対応し、単一マシンで 177 万 pps、400 万の長接続を実測しました。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Net?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Net) |
| [NewLife.Remoting](https://github.com/NewLifeX/NewLife.Remoting) | 統一された .NET リモート通信フレームワーク：SRMP、HTTP、WebSocket 上で RPC、ストリーミング配信、デバイスへのコマンド送信、自動更新を提供します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Remoting?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Remoting) |
| [NewLife.Agent](https://github.com/NewLifeX/NewLife.Agent) | 長時間稼働する .NET アプリケーション向けのクロスプラットフォームサービスフレームワーク：プログラムをシステムサービスとしてインストールし、起動・停止、監視、再起動、自動復旧を統一的に提供します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Agent?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Agent) |
| [NewLife.Templates](https://github.com/NewLifeX/NewLife.Zero) | NewLife プロジェクト向けの dotnet new テンプレート集：管理画面、Web API、データレイヤー、バックグラウンドタスク、システムデーモン、ネットワークサービスを網羅します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Templates?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Templates) |
| **データとメッセージング** | | |
| [NewLife.Redis](https://github.com/NewLifeX/NewLife.Redis) | 高性能 .NET Redis クライアント：マイクロ秒級の遅延を実現し、接続プールとメッセージキューを内蔵。Alibaba Cloud、Tencent Cloud、Huawei Cloud の Redis にも対応します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Redis?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Redis) |
| [NewLife.RocketMQ](https://github.com/NewLifeX/NewLife.RocketMQ) | 純マネージド .NET RocketMQ クライアント：Remoting と gRPC の両プロトコルに対応し、サードパーティ依存はゼロ。Apache RocketMQ と複数のクラウドメッセージキューに適合します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.RocketMQ?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.RocketMQ) |
| [NewLife.MQTT](https://github.com/NewLifeX/NewLife.MQTT) | サードパーティ依存ゼロの MQTT プロトコル実装：1 つのパッケージでクライアントと Broker を提供し、3.1 から 5.0 までをカバー。クラスタリング、ブリッジ、ルールエンジンを内蔵します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MQTT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MQTT) |
| [NewLife.NovaDb](https://github.com/NewLifeX/NewLife.NovaDb) | 純 C# 製ハイブリッドデータベース：組み込みとネットワークの 2 モードで動作し、1 つのエンジンに関係型、時系列、メッセージキュー、キーバリューストアを統合。フォルダーをコピーするだけでバックアップと移行ができます。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.NovaDb?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.NovaDb) |
| [NewLife.MySql](https://github.com/NewLifeX/NewLife.MySql) | 純 C# かつサードパーティ依存ゼロの MySQL ADO.NET ドライバー：パイプライン化された一括書き込みとエンドツーエンドの非同期処理でスループットを高め、XCode と EF に対応します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MySql?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MySql) |
| [NewLife.TDengine](https://github.com/NewLifeX/NewLife.TDengine) | 純 C# 製 TDengine ADO.NET ドライバー：アドレスに応じて REST、WebSocket、ネイティブ RPC を自動選択し、前の 2 つはローカルの動的ライブラリが不要です。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.TDengine?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.TDengine) |
| [NewLife.Presto](https://github.com/NewLifeX/NewLife.Presto) | 純 C# かつサードパーティ依存ゼロの ADO.NET ドライバー：1 つのパッケージで PrestoDB と Trino に対応し、XCode を優先的にサポート。読み取り専用の EF Core/EF6 も利用できます。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Presto?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Presto) |
| **Web と分散** | | |
| [NewLife.Cube](https://github.com/NewLifeX/NewLife.Cube) | .NET 向けの管理画面を高速開発するための基盤：エンティティを定義するだけで、ユーザー権限と標準 API を備えた管理画面が得られます。SSO、OAuth サーバー、マルチテナント機能を内蔵します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube) |
| [NewLife.Cube.Vue](https://github.com/NewLifeX/NewLife.Cube/tree/master/NewLife.Cube.Vue) | Cube の Vue 3 + Element Plus フロントエンドスキン：バックエンドでコントローラーとフィールドのメタデータを定義すると、すぐに使える CRUD 画面が得られ、部分的な上書きとマイクロフロントエンドへの組み込みに対応します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.Vue?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.Vue) |
| [NewLife.Cube.React](https://github.com/NewLifeX/NewLife.Cube.React) | Cube の React 19 + Ant Design 6 フロントエンドスキン：バックエンドのフィールドメタデータに従って一覧とフォームを生成し、NewLife.Cube と組み合わせてパッケージを参照するだけで完全な管理画面が得られます。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.React?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.React) |
| [Stardust](https://github.com/NewLifeX/Stardust) | 分散アプリケーションの登録・検出、構成、監視、リリース、ゲートウェイを 1 つのプラットフォームに集約。アプリケーションは 2 行のコードを追加し、ノードにはエージェントを 1 つインストールするだけで接続できます。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Stardust?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Stardust) |
| [AntJob](https://github.com/NewLifeX/AntJob) | 純 .NET 製の分散タスクスケジューリングとリアルタイムデータ計算プラットフォーム：大きなタスクを並列シャードに分割し、失敗時は自動リトライ。ビジネス側は Handler を 1 つ書くだけです。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AntJob?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AntJob) |
| **AI・UI・ビジョン** | | |
| [NewLife.AI](https://github.com/NewLifeX/NewLife.AI) | .NET 向けのオープンソース AI 基盤ライブラリ：統一された IChatClient インターフェイスで 47 社のモデルサービスプロバイダーに接続し、関数呼び出し、MCP、マルチモーダル、マルチエージェント機能を提供します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AI) |
| [ChatAI](https://github.com/NewLifeX/NewLife.AI/tree/master/NewLife.ChatAI) | NewLife.AI をベースにしたオープンソースの標準 Web チャットシステム兼 AI ゲートウェイ：マルチモデル対話、スキル、使用量管理を提供し、単独でデプロイするか ASP.NET Core に組み込めます。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ChatAI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ChatAI) |
| [NewLife.Imaging](https://github.com/NewLifeX/NewLife.Imaging) | 純マネージド .NET 画像基盤ライブラリ：OS のグラフィックスコンポーネントなしで多形式のエンコード・デコード、ピクセル処理、2D レンダリングを実行でき、NativeAOT にも対応します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Imaging?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Imaging) |
| [NewLife.UI](https://github.com/NewLifeX/NewLife.UI) | 産業用 HMI、監視パネル、中国の国産 IT 環境でのオフィス業務向けのクロスプラットフォーム UI フレームワーク：純マネージドで UI ツリー、レイアウト、スタイル、入力ルーティングを提供し、ネイティブブリッジを優先して自前描画をフォールバックとします。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UI) |
| [NewLife.Vision](https://github.com/NewLifeX/NewLife.Vision) | .NET 向けの画像理解ライブラリ：ピクセルを、検索・判断に使えるテキスト、バーコード、検出対象、顔の結果に変換し、認識エンジンは差し替え可能です。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Vision?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Vision) |
| [NewLife.ML](https://github.com/NewLifeX/NewLife.ML) | .NET 向けの表形式・ストリームデータ機械学習ライブラリ：データ取得、学習、保存、推論の 4 ステップで業務テーブルをデプロイ可能なモデルに変え、ONNX を通じて外部の学習成果を再利用できます。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ML?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ML) |
| **産業と IoT** | | |
| [NewLife.IoT](https://github.com/NewLifeX/NewLife.IoT) | IoT 標準ライブラリ：統一されたドライバーインターフェイス、物モデル、トランスポート契約を定義し、IoT プラットフォームとハードウェアドライバーを分離。シリアルポート、TCP、HTTP などの汎用ドライバーも提供します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IoT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IoT) |
| [NewLife.Modbus](https://github.com/NewLifeX/NewLife.Modbus) | 産業現場向けの Modbus プロトコルライブラリ：マスターとスレーブの両方を備え、19 個のファンクションコードと TCP/UDP/RTU/ASCII 伝送をカバー。連続アドレスをまとめて一括収集できます。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Modbus?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Modbus) |
| [NewLife.Siemens](https://github.com/NewLifeX/NewLife.Siemens) | シーメンス S7 プロトコルライブラリ：S7-200 から S7-1500 などのシリーズに純マネージドでアクセスし、DB と入出力エリアの読み書き、PLC シミュレーターの内蔵に対応。IoT 標準ドライバーとしても利用できます。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Siemens?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Siemens) |
| [NewLife.Omron](https://github.com/NewLifeX/NewLife.Omron) | オムロン PLC プロトコルライブラリ：FINS/TCP、FINS/UDP、HostLink で Ethernet 接続機種とシリアル接続機種をカバーし、サードパーティ依存ゼロでメモリエリアの読み書きとデバイス監視を実現します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Omron?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Omron) |
| [NewLife.Melsec](https://github.com/NewLifeX/NewLife.Melsec) | 三菱 PLC 通信ライブラリ：シリアル FxLinks と MC、SLMP の Ethernet フレームで FX、Q、iQ-R などのシリーズをカバーし、純マネージドで商用ライセンスライブラリに依存しません。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Melsec?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Melsec) |
| [NewLife.Schneider](https://github.com/NewLifeX/NewLife.Schneider) | シュナイダー PLC 通信ドライバー：Modbus TCP をベースに %MW、%M、%I、%QW などのネイティブアドレスを解釈し、タグベースの読み書きと自動型変換でプロトコルの詳細を隠蔽します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Schneider?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Schneider) |
| [NewLife.OPC](https://github.com/NewLifeX/NewLife.OPC) | OPC UA と OPC DA のプロトコルドライバー：2 種類の OPC サーバーを IoT ポイントの読み書きインターフェイスに統一し、品質コードとタイムスタンプ付きの結果を返します。プロセス制御と製造業のデータ収集向けです。 | [![OPC UA](https://img.shields.io/nuget/dt/NewLife.OpcUa?style=flat-square&logo=nuget&label=OPC%20UA)](https://www.nuget.org/packages/NewLife.OpcUa) [![OPC DA](https://img.shields.io/nuget/dt/NewLife.OpcDa?style=flat-square&logo=nuget&label=OPC%20DA)](https://www.nuget.org/packages/NewLife.OpcDa) |
| [NewLife.BACnet](https://github.com/NewLifeX/NewLife.BACnet) | BACnet/IP ビルディングオートメーションプロトコルスタック：純マネージドでデバイス検出、プロパティの読み書き、COV 変更購読、アラーム処理を実装し、クライアントとサーバーの両方を備え、IoT プラットフォームのドライバーとして利用できます。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.BACnet?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.BACnet) |
| [NewLife.LoRa](https://github.com/NewLifeX/NewLife.LoRa) | LoRaWAN のネットワークサーバーとアプリケーションサーバーのフルスタック：純 C# 実装で、Semtech ゲートウェイに接続し、OTAA/ABP によるネットワーク参加、Class A/C のダウンリンクスケジューリング、データの永続化を行います。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.LoRa?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.LoRa) |
| [ZeroIoT](https://github.com/NewLifeX/ZeroIoT) | 軽量な IoT プラットフォーム兼エッジゲートウェイ：サウスバウンドでは NewLife.IoT ドライバーでデバイスデータを収集し、ノースバウンドでは HTTP/MQTT で報告と制御コマンドの送信を行います。独自プラットフォームのスキャフォールドとしても使えます。 | — |
| **車載テレマティクス** | | |
| [NewLife.JT808](https://github.com/NewLifeX/NewLife.JT808) | JT/T 808 の車両位置情報と監視をエンドツーエンドで扱うライブラリ：2011/2013/2019 の 3 バージョンと 70 以上のメッセージボディに対応し、TCP ゲートウェイ、Web 管理、メッセージ消費サービスを付属します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT808?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT808) |
| [NewLife.JT809](https://github.com/NewLifeX/NewLife.JT809) | JT/T 809 プラットフォーム間相互接続プロトコル：上位・下位の運輸监管部门プラットフォーム向けのクライアントとサーバーを提供し、リンク暗号化に対応。2011/2013/2019 の 3 バージョンの業務メッセージをカバーします。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT809?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT809) |
| [NewLife.JT1078](https://github.com/NewLifeX/NewLife.JT1078) | JT/T 1078 車載ビデオプロトコル：RTP を解析して FLV/fMP4 にリマックスし、TCP/UDP 接続、HTTP/WebSocket ライブ配信、録画再生を提供します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT1078?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT1078) |
| **ドメインコンポーネント** | | |
| [NewLife.Office](https://github.com/NewLifeX/NewLife.Office) | .NET 向けのオープンソースオフィス文書ライブラリ：外部依存ゼロで Excel、Word、PPT、PDF などの形式を統一的に読み書きし、AI 編集向けに構造スナップショットとアンカーパッチを提供します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Office?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Office) |
| [NewLife.Audio](https://github.com/NewLifeX/NewLife.Audio) | .NET 向けのクロスプラットフォーム音声処理ライブラリ：純マネージド実装を優先してコーデック、DSP、音声前処理、コンテナの読み書きを実現し、信号チェーンを自由に組み合わせられます。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Audio?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Audio) |
| [NewLife.Video](https://github.com/NewLifeX/NewLife.Video) | IoT 監視とリアルタイムストリーミング向けの .NET ビデオライブラリ：フレーム単位の API でコーデック、コンテナ、ストリーム配信を構成し、ONVIF や GB/T 28181 などの映像シーンをカバーします。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Video?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Video) |
| [NewLife.Map](https://github.com/NewLifeX/NewLife.Map) | 1 つの IMap インターフェイスで百度地図、高徳地図、テンセント地図、天地図などの地理サービスを統合。座標相互変換とマルチ Key のサーキットブレーカーを内蔵し、ベンダーを切り替えてもコードを変更する必要はありません。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Map?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Map) |
| [NewLife.IP](https://github.com/NewLifeX/NewLife.IP) | サーバー向けの IPv4 ジオロケーションデータベース：オフラインではメモリマップ上の二分検索でテーブル全体の読み込みを回避し、オンライン検索は任意でキャッシュ付き。データファイルは自動更新されます。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IP?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IP) |
| [NewLife.Holiday](https://github.com/NewLifeX/NewLife.Holiday) | 勤怠、シフト管理、課金向けのオフライン中国祝日ライブラリ：例年の休日と振替休日を内蔵し、将来の年も算出可能。旧暦と二十四節気も付属します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Holiday?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Holiday) |
| **ツールと製品** | | |
| [CrazyCoder](https://github.com/NewLifeX/XCoder) | 開発者と運用担当者向けのクロスプラットフォーム・オフラインツールボックス：コード生成、ネットワークと産業機器のデバッグ、暗号化・復号、正規表現、テキスト処理などの一般的な機能を統合します。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCoder?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCoder) |
| [NewLife.UnitTest](https://github.com/NewLifeX/NewLife.UnitTest) | xUnit テストの実行順序を制御するライブラリ：ソースの順序での実行に対応し、TestOrder 属性で優先度を指定して、依存関係のあるテストケースを意図どおりに実行できます。 | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UnitTest?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UnitTest) |
| [XProxy](https://github.com/NewLifeX/XProxy) | プロキシサーバーホスト：1 つのプロセスで NAT ポート転送、HTTP フォワードプロキシとリバースプロキシを同時にホストし、システムサービスとしてインストール可能。構成のホットリロードと NativeAOT に対応します。 | — |
| [GitCandy](https://github.com/NewLifeX/GitCandy) | すぐに使えるセルフホスト型 Git プラットフォーム：パブリックとプライベートのリポジトリ、チームと個人の 2 段階の権限に対応し、コード閲覧、Blame レビュー、操作監査を内蔵します。 | — |
| [LuckyClover](https://github.com/NewLifeX/LuckyClover) | 低バージョンのホストから起動できる .NET ランタイムインストーラー：OS に応じて LTS/STS バージョンを自動選択してサイレントインストールし、古い Windows と Linux にも対応します。 | — |

> バッジは各プロジェクトの主要な NuGet パッケージを示します。OPC は UA と DA の 2 パッケージを並べて表示しています。その他のテーマパッケージ、拡張パッケージ、サテライトパッケージは各 NuGet ページを参照してください。表に掲載していないその他のコンポーネント（Office 拡張、各種プロトコルドライバー、スキンなど）は [NewLifeX 組織](https://github.com/NewLifeX) と [newlifex.com](https://newlifex.com) をご覧ください。

## 新生命開発チーム

<img src="https://newlifex.com/logo.png" width="48" align="right" alt="NewLife" />

新生命チーム（NewLife）は 2002 年に設立され、20 年以上にわたり .NET、IoT、AI の技術エコシステムに注力してきました。100 近いオープンソースプロジェクトを主導し（エコシステムマップには 48 の主要プロジェクトを収録）、「学問に先後なし、達する者が師である」を信条としています。

オープンソースプロジェクトは、電力、物流・宅配、医療・健康、自動車エレクトロニクス、産業制御、教育、越境 EC、企業管理、インターネット、ビッグデータ、中国の IT 国産化（信創）などの業界に広がり、これらの業界にソフトウェアとハードウェアを一体化したソリューションを提供しています。

オープンソースコンポーネントは NuGet で累計 <!--nuget-total:start-->6.97M<!--nuget-total:end--> 回ダウンロードされています（エコシステム全体、2026-12 時点）。

ウェブサイト：https://newlifex.com · オープンソース組織：https://github.com/NewLifeX · NuGet：https://www.nuget.org/profiles/newlife

<details>
<summary>WeChat 公式アカウント：智能大石头（スキャンしてフォロー）</summary>

![智能大石头](https://newlifex.com/stone.jpg)

</details>

## ライセンス

このプロジェクトは [MIT](LICENSE) ライセンスの下で公開されています。
