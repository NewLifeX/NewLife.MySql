# NewLife.MySql — Reiner C#-Hochleistungs-MySQL-Treiber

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
🌐 [English](README.md) | [简体中文](README.zh-CN.md) | [繁體中文](README.zh-TW.md) | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md) | [Português](README.pt.md) | [Русский](README.ru.md) | [한국어](README.ko.md) | [العربية](README.ar.md)
<!-- lang:end -->

**NewLife.MySql** ist ein reiner C#-MySQL-Client-Treiber des NewLife-Teams. Auf den standardisierten ADO.NET-Schnittstellen aufbauend implementiert er die MySQL-Protokollschicht (Protocol Version 10) direkt über TCP. Er hängt ausschließlich von `NewLife.Core` ab und bietet **null Drittanbieter-Abhängigkeiten**, **echtes durchgängiges Async** und eine **MIT-Lizenz** für sorgenfreie kommerzielle Nutzung.

Seine **pipelinegestützte Batch-Ausführung** (Pipeline) verkürzt Batch-Schreibvorgänge mit 1.000 Zeilen in lokalen Tests von 2.473 ms auf 70 ms (35× gegenüber einer zeilenweisen Autocommit-Basislinie); der Gewinn wächst mit Batch-Größe und Netzwerklatenz, was sie für Massendatenoperationen und Szenarien der inländischen (信创) Ablösung geeignet macht.

---

## Designziele

| Ziel | Beschreibung |
|------|------|
| **Leichtgewichtig und minimal** | Nur standardkonforme ADO.NET-Funktionen: CRUD, Transaktionen, parametrisierte Abfragen, gespeicherte Prozeduren und Batch-Operationen |
| **Hohe Leistung** | Keine zusätzlichen Speicherzuweisungen (`ArrayPool` / `OwnerPacket`), echtes asynchrones I/O, pipelinegestützte Batch-Ausführung |
| **Reiner inländischer (chinesischer) Stack** | Der Kerncode ist vollständig eigenständig kontrolliert, unter der MIT-Lizenz ohne Copyleft-Pflichten, geeignet für 信创-Umgebungen |
| **Big-Data-freundlich** | Wörterbuch-Parametersätze / Array-Bindung / Pipelining / Mehrzeilen-VALUES / DbBatch – von Zehntausenden bis zu Millionen Zeilen |
| **Breite Kompatibilität** | `net45` ~ `net11` über alle Versionen, MySQL 5.x ~ 9.0+, kompatibel mit OceanBase / TiDB / Doris / Aurora / CloudSQL sowie NativeAOT-Unterstützung ab `net8.0+` |

## Kernfunktionen

| Funktion | Beschreibung |
|------|------|
| Verbindungsverwaltung | MySQL 5.x / 8.0 / 9.0+, mehrere Authentifizierungsverfahren: `mysql_native_password` + `caching_sha2_password` + `authentication_webauthn` |
| Unix Socket | Unterstützt lokale Verbindungen über Unix Domain Socket ohne TCP-Overhead |
| Komprimierungsprotokoll | Unterstützt zlib-komprimierten Transport (`UseCompression`) und optional zstd über das Paket `NewLife.MySql.Zstd` |
| Abfrageausführung | `ExecuteReader` / `ExecuteScalar` / `ExecuteNonQuery`, vollständige ADO.NET-Schnittstellen |
| Parametrisierte Abfragen | Clientseitige Parametersubstitution mit der Syntax `@parameter-name` und automatischer Maskierung zum Schutz vor Injection |
| Prepared Statements | `Prepare()` nutzt das binäre Protokoll `COM_STMT_PREPARE`, mit optionalem globalem Schalter `UseServerPrepare` |
| Batch-Operationen | `ExecuteBatch` / `ExecuteArrayBatch` / Pipelining / Mehrzeilen-VALUES / DbBatch / `MySqlBulkCopy` |
| Pipelinegestützte Ausführung | `Pipeline=true` sendet und empfängt gebündelt mit nur einem Netzwerk-Roundtrip; 35× bei 1.000 Zeilen in lokalen Tests, und der Gewinn wächst mit Batch-Größe und Latenz |
| Transaktionen | `BeginTransaction` / `Commit` / `Rollback`, vier Isolationsstufen, automatischer Rollback |
| Gespeicherte Prozeduren | `CommandType.StoredProcedure`, unterstützt IN-/OUT-Parameter |
| SSL/TLS | `SslMode=Preferred/Required`, unterstützt TLS 1.2/1.3 |
| Verbindungspool | Standardmäßig aktiviert, Pooling je Verbindungszeichenfolge, konfigurierbare Lebensdauer und Idle-Validierung, automatische Zustandsprüfung und Wiederverwertung |
| Asynchrone Methoden | Durchgängiges `async/await`: `OpenAsync` / `ExecuteReaderAsync` / `ReadAsync` usw. |
| Schema-Abfragen | Metadaten wie Tables / Columns / Indexes / Databases sowie erweiterte Index- und Fremdschlüsselabfragen |
| DbDataSource | `MySqlDataSource` im Stil von .NET 7+, unterstützt Dependency Injection |
| Tracing | Integrierte `ActivitySource`-Instrumentierung (Quellname `NewLife.MySql`), die Open-/Execute-/Commit-/Rollback-Spans nach den stabilen semantischen Konventionen von OpenTelemetry ausgibt, ohne Overhead, wenn keine Abonnenten vorhanden sind |
| DbBatch | Standard-ADO.NET-Batch-API ab .NET 6 |
| Räumliche Daten | MySQL-Geometry-Typen, `MySqlGeometry`-WKB-Wrapper |
| EF Core | Unterstützt über das separate Paket `NewLife.MySql.EntityFrameworkCore` |
| XCode-Integration | Automatische Registrierung über `MySqlClientFactory` und nahtlose Einbindung in das XCode-ORM |

---

## Highlights

### 🚀 Pipelinegestützte Batch-Ausführung (Pipeline)

Ein innovativer Pipeline-Modus auf Basis des binären Protokolls `COM_STMT_PREPARE + COM_STMT_EXECUTE`:

- **Phase 1**: Alle EXECUTE-Pakete werden aufgebaut und gebündelt gesendet, wobei nur das letzte Paket geflusht wird
- **Phase 2**: Alle OK-/Error-Antworten werden der Reihe nach gebündelt gelesen und die betroffene Zeilenzahl aufsummiert
- Der TCP-Stack fasst kleine Pakete zusammen (Nagle-Algorithmus), sodass nur ein Netzwerk-Roundtrip entsteht

**Messdaten** (.NET 10 + MySQL 8.0.26 localhost, Pipelining + Transaktion gegenüber zeilenweiser Autocommit-Basislinie):

| Szenario | Zeilenweise Basislinie | Pipeline(tx) | Beschleunigung |
|------|------:|------:|------:|
| INSERT mit 100 Zeilen | 244ms | 20ms | 12,2× |
| INSERT mit 1.000 Zeilen | 2.473ms | 70ms | **35,3×** |

**Leistungsdaten im Drei-Treiber-Vergleich** (Batch-Operationen mit 10.000 Zeilen):

| Operation | NewLife Pipeline + Array-Bindung (tx) | MySql.Data vorbereitete Schleife (tx) | MySqlConnector vorbereitete Schleife (tx) |
|------|------:|------:|------:|
| INSERT | 814ms | 1.089ms | 1.135ms |
| UPDATE | 856ms | 1.151ms | 1.196ms |
| DELETE | 816ms | 1.091ms | 1.126ms |

> Bereits Tausende Zeilen erreichen im lokalen LAN eine **35×**-Beschleunigung; der Gewinn wächst mit Batch-Größe und Latenz. MySql.Data und MySqlConnector haben keine äquivalente API für Array-Bindung/Pipeline, daher verwenden ihre Werte eine vorbereitete Anweisung in einer Schleife innerhalb einer Transaktion; `MySqlBatch`/`AllowBatch`-Mehrfachanweisungspfade sind nicht Teil dieses Tests. Detaillierte Daten und Methodik: [Leistungstestbericht](Doc/性能测试报告.md).

### 📊 Lesepfad und Abwägungen

**Leseleistung** (10.000 Zeilen, ms, niedriger ist besser; NewLife nutzt die treiberinternen `ReadTableAsync`/`ReadModelsAsync`, die anderen beiden den gleichen NewLife-`DbTable`-Helfer über ihre ADO.NET-Reader):

| Szenario | NewLife | MySql.Data | MySqlConnector | Hinweis |
|------|------:|------:|------:|------|
| Massenlesen (BulkRead) | **6.61** | 9.11 | 6.98 | 5% niedriger als MySqlConnector, 27% niedriger als MySql.Data |
| DbTable-Füllung | **6.67** | 22.34 | 6.95 | 4% niedriger als MySqlConnector, 70% niedriger als MySql.Data |
| Entitätszuordnung (ReadModels) | **6.72** | 24.38 | 10.01 | 33% niedriger als MySqlConnector, 72% niedriger als MySql.Data |
| Zeilenweise Punktabfrage | 1,181 | 1,374 | **1,141** | 3,5% höher als MySqlConnector, 14% niedriger als MySql.Data |

> MySqlConnector ist ein ausgereifter Hochleistungstreiber und eine gute Allzweckwahl; diese Zahlen stammen aus einer lokalen Umgebung und sollten mit eigenem Schema und Netzwerk validiert werden. Vollständige Methodik: [Leistungstestbericht](Doc/性能测试报告.md).

**Treiberauswahl**

| Wenn Ihr Schwerpunkt liegt auf... | Empfohlener Treiber |
|------|------|
| Massen-DML, integrierter Entitätszuordnung, net45-Zielen oder Anpassung an inländische Datenbanken | NewLife.MySql |
| Größter Community und ORM-/Tool-Ökosystem bei hervorragender Allround-Leistung | MySqlConnector |
| Kommerziellem Oracle-Support und offizieller Zertifizierung | MySql.Data |

Alle drei Treiber sind produktionstauglich. Benchmark-Unterschiede hängen von Hardware, Netzwerk, Schema und Arbeitslast ab.

### 🔧 Sechs Optionen für Batch-Operationen

| Option | API | Einsatzfall |
|------|-----|---------|
| Wörterbuch-Parametersätze | `ExecuteBatch` | Dynamische Parameter, die von einer Auflistung geliefert werden |
| Wertearray-Bindung | `ExecuteBatchValues` | Massenimport (intern von `MySqlBulkCopy`), ohne Allokationen für Wörterbuch-/Parameterobjekte |
| Array-Bindung | `ExecuteArrayBatch` | DML in großem Umfang, Oracle-Stil |
| Pipelining | `Pipeline=true` | Zehntausende / Hunderttausende Zeilen, über Rechenzentren hinweg |
| Mehrzeilen-VALUES | Verkettetes SQL | Reine INSERT-Batches |
| DbBatch (.NET 6+) | `CreateBatch` | Gemischte Batches unterschiedlicher SQL-Anweisungen |

### 🛡️ Null Drittanbieter-Abhängigkeiten

Hängt ausschließlich von `NewLife.Core` ab (ebenfalls vom NewLife-Team), unter der MIT-Lizenz ohne Copyleft-Pflichten, für sorgenfreie kommerzielle Nutzung und geeignet für 信创-Umgebungen sowie Szenarien mit strengen Sicherheitsaudits.

### ⚡ Extreme Leistungsoptimierungen

- `ArrayPool<T>` + `OwnerPacket` für null zusätzliche Allokationen
- Vollständig gepoolte `Pool.StringBuilder` / `Pool.MemoryStream`
- Durchgängiges `async/await` ohne das Antipattern `sync-over-async`
- Schlanke Protokollanalyse, die nur die notwendigen Felder liest

### 🌐 Breite Kompatibilität

- **Frameworks**: `net45` / `net461` / `netstandard2.0` / `netstandard2.1` / `net6.0` / `net8.0` / `net10.0` / `net11.0`
- **NativeAOT**: `net8.0+` unterstützt Trimming und NativeAOT (`IsAotCompatible`, mit einem `AotSmoke`-Rauchtest und einer CI-Matrix aus RIDs und Trimming-Modi zur Regressionsabsicherung; erforderlich sind win-x64 / linux-x64 / linux-arm64; partial/full-Trimming und LoongArch linux-la64 befinden sich in der Beobachtungsphase), siehe [AOT-Kompatibilitätsbewertung](Doc/AOT兼容性评估.md)
- **MySQL**: 5.5 ~ 9.0+, `mysql_native_password` + `caching_sha2_password`
- **Kompatible Datenbanken**: OceanBase, TiDB, Doris (automatische Erkennung), Aurora / CloudSQL (Cloud-Datenbanken), MariaDB (grundlegend)
- **Bedingte Kompilierung**: wählt je Framework automatisch die optimale Implementierung

---

## Funktionsvergleich

Alle drei Treiber werden aktiv gepflegt und sind produktionstauglich. „—“ bedeutet keine integrierte Entsprechung, nicht dass es unmöglich ist. Die Fähigkeiten wurden anhand von Quellcode und Dokumentation der Projekte geprüft (2026-11).

| Funktion | NewLife.MySql | MySqlConnector | MySql.Data (Oracle) |
|------|:---:|:---:|:---:|
| **Wartung / Community** | NewLife-Team, fokussiertes Ökosystem | Open-Source-Community, breite Nutzung | Oracle, kommerzieller Support |
| **Lizenz** | **MIT** | MIT | GPLv2 + FOSS-Ausnahme oder kommerzielle Lizenz |
| **Paketabhängigkeiten** | **1** (NewLife.Core) | 1~4 (je nach Ziel) | 5~6 |
| **Zielframeworks** | net45~net11 | net462~net11 | net462~net11 |
| **Echtes asynchrones I/O** | ✅ | ✅ | ✅ (8.0.33+) |
| **Pipeline-Batch mit vorbereiteten Anweisungen** | ✅ `Pipeline` + Array-Bindung | — (`MySqlBatch` verkettet Befehle) | — (`AllowBatch` Mehrfachanweisung) |
| **Batch mit Wörterbuch-Parametersätzen** | ✅ | — | — |
| **Array-gebundener Batch** | ✅ | — | — |
| **DbBatch (.NET 6+)** | ✅ | ✅ | — |
| **DbDataSource (.NET 7+)** | ✅ | ✅ | — |
| **DataAdapter** | ✅ | ✅ (nur synchron) | ✅ |
| **Massenimport** | ✅ MySqlBulkCopy | ✅ MySqlBulkCopy | ✅ MySqlBulkLoader |
| **WebAuthn-Authentifizierung** | ✅ | — | ✅ |
| **Unix Socket** | ✅ | ✅ | ✅ |
| **Komprimierung** | ✅ zlib + optional zstd | ✅ zlib; zstd unter .NET 11 | ✅ zlib |
| **OpenTelemetry-Tracing** | ✅ integriert | ✅ integriert | ✅ separates Paket (8.1+) |
| **EF Core / EF6** | ✅ beide, Eigenentwicklung | ✅ EF Core über Pomelo | ✅ offiziell |
| **NativeAOT (net8.0+)** | ✅ | ✅ | — |
| **XCode-ORM-Integration** | ✅ | — | — |
| **Automatische Erkennung inländischer DBs (OceanBase/TiDB/Doris)** | ✅ | — (als MySQL-kompatibel nutzbar) | — (als MySQL-kompatibel nutzbar) |

> Die Abhängigkeitszahlen stammen aus den NuGet-Metadaten (2026-11). Weniger Abhängigkeiten erleichtern die Sicherheitsprüfung; mehr Abhängigkeiten können zusätzliche Funktionen bieten. Die vollständige Funktions- und Architekturanalyse finden Sie unter [Architektur](Doc/架构设计.md) und [Wettbewerbsanalyse](Doc/竞品分析报告.md).

---

## Installation

```shell
dotnet add package NewLife.MySql
```

```xml
<PackageReference Include="NewLife.MySql" Version="1.0.*" />
```

Für zstd-Komprimierung installieren Sie zusätzlich das optionale Paket und wählen den Algorithmus:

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

## Schnellstart

### Verbindungszeichenfolge

```
Server=localhost;Port=3306;Database=mydb;User Id=root;******;
```

| Parameter | Aliase | Standard | Beschreibung |
|------|------|--------|------|
| Server | DataSource, Data Source | - | Serveradresse |
| Port | - | 3306 | Portnummer |
| Database | - | - | Datenbankname |
| UserID | Uid, User Id, User | - | Benutzername |
| Password | Pass, Pwd | - | Kennwort |
| ConnectionTimeout | Connection Timeout | 15 | Verbindungstimeout (Sekunden) |
| CommandTimeout | Default Command Timeout | 30 | Befehlstimeout (Sekunden) |
| SslMode | Ssl Mode | Preferred | SSL-Modus (None/Preferred/Required/VerifyCA/VerifyFull/VerifyIdentity) |
| UseServerPrepare | Use Server Prepare | false | Globaler Schalter für serverseitiges Prepare |
| Pipeline | Pipelining | false | Schalter für pipelinegestützte Ausführung |

### Verbindung öffnen

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=mydb;User Id=root;******;");
conn.Open();
// The connection is closed automatically and returned to the pool when the using scope ends
```

### Resultset abfragen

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

### Skalarwert abfragen

```csharp
using var cmd = new MySqlCommand(conn, "SELECT COUNT(*) FROM users");
var count = cmd.ExecuteScalar();
```

### DML ausführen

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES('Tom', 25)");
var affectedRows = cmd.ExecuteNonQuery();

// Shortcut
var rows = conn.ExecuteNonQuery("DELETE FROM logs WHERE created < '2024-01-01'");
```

---

## Parametrisierte Abfragen

Verwenden Sie die Syntax `@parameter-name`, um Parameter zu binden; die Werte werden automatisch maskiert, um Injection zu verhindern:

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

**Unterstützte Parametertypen**:

| .NET-Typ | SQL-Literal-Beispiel |
|-----------|---------------|
| `String` | `'hello'` (Sonderzeichen werden automatisch maskiert) |
| `Int32` / `Int64` und andere numerische Typen | `42` |
| `Boolean` | `1` oder `0` |
| `DateTime` | `'2025-07-01 12:30:00'` |
| `Byte[]` | `X'CAFE'` |
| `MySqlGeometry` | Geometriedaten im WKB-Format |
| `Guid` | `'01234567-89ab-cdef-...'` |
| `Enum` | Wird in eine Zahl umgewandelt |
| `null` / `DBNull.Value` | `NULL` |

---

## Transaktionen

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

Vier Isolationsstufen werden unterstützt: `ReadUncommitted` / `ReadCommitted` / `RepeatableRead` (Standard) / `Serializable`

```csharp
using var tr = conn.BeginTransaction(IsolationLevel.ReadCommitted);
```

Wird eine Transaktion verworfen, ohne dass sie bestätigt oder zurückgerollt wurde, wird sie automatisch zurückgerollt.

---

## Gespeicherte Prozeduren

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

Mit `Prepare()` wird das SQL auf dem Server kompiliert; nachfolgende Ausführungen nutzen das binäre Protokoll:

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

Sie können es auch global über die Verbindungszeichenfolge aktivieren, sodass jede parametrisierte Abfrage automatisch das binäre Protokoll verwendet:

```
UseServerPrepare=true;
```

---

## Batch-Operationen

### Option A: Wörterbuch-Parametersätze

Dieselbe SQL-Anweisung mit mehreren gebundenen Parametersätzen ausführen; intern wird automatisch ein Prepare durchgeführt:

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

### Option B: Array-Bindung (Oracle-Stil)

Legen Sie die Parameterwerte als Arrays an und geben Sie die Ausführungsanzahl an:

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES(@name, @age)");
cmd.Parameters.AddWithValue("name", new[] { "Alice", "Bob", "Charlie" });
cmd.Parameters.AddWithValue("age", new[] { 25, 30, 22 });

var totalAffected = cmd.ExecuteArrayBatch(3);
// or await cmd.ExecuteArrayBatchAsync(3);
```

### Option C: Pipelinegestützte Ausführung

Aktivieren Sie `Pipeline=true` in der Verbindungszeichenfolge, um gebündelt zu senden und gebündelt zu empfangen, mit nur einem Netzwerk-Roundtrip:

```csharp
var connStr = "Server=localhost;Database=mydb;User Id=root;******;Pipeline=true;";
using var conn = new MySqlConnection(connStr);
conn.Open();

using var cmd = new MySqlCommand(conn, "UPDATE users SET age=@age WHERE name=@name");
cmd.Parameters.AddWithValue("age", agesArray);    // Int32[10000]
cmd.Parameters.AddWithValue("name", namesArray);   // String[10000]
var totalAffected = cmd.ExecuteArrayBatch(10000);
```

Pipelining funktioniert für INSERT / UPDATE / DELETE und lässt sich mit Wörterbuch-Parametersätzen oder Array-Bindung kombinieren. Je höher die Netzwerklatenz (etwa über Rechenzentren hinweg), desto größer der Gewinn.

### Option D: Mehrzeilen-VALUES

```csharp
var sql = "INSERT INTO users(name, age) VALUES('Alice', 25), ('Bob', 30), ('Charlie', 22)";
conn.ExecuteNonQuery(sql);
```

### Option E: DbBatch-API (.NET 6+)

```csharp
var batch = conn.CreateBatch();
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X1', 10)"));
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X2', 20)"));
batch.BatchCommands.Add(new MySqlBatchCommand("UPDATE users SET age = age + 1 WHERE name = 'X1'"));

using var reader = batch.ExecuteReader();
```

---

## EF Core-Unterstützung

Das Paket `NewLife.MySql.EntityFrameworkCore` stellt einen EF Core-Datenbankanbieter für .NET 6 / .NET 8 / .NET 10 / .NET 11 bereit.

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

**Unterstützte Funktionen**:

| Funktion | Beschreibung |
|------|------|
| Typzuordnung | Int / Long / String / DateTime / Decimal / Guid / Boolean / Byte[] |
| Abfrageübersetzung | LINQ → MySQL-Syntax (Backticks, LIMIT/OFFSET) |
| Methodenübersetzung | Contains / StartsWith / EndsWith / ToUpper / ToLower / Trim / Replace / Substring / Length |
| Memberübersetzung | DateTime.Year / Month / Day / Hour / Minute / Second |
| Migrationsunterstützung | CreateTable / AlterColumn / AddColumn / DropColumn / RenameTable / CreateIndex / DropIndex |
| Strategie zur Wertgenerierung | AUTO_INCREMENT-Identitätsschlüssel |

---

## SSL/TLS-verschlüsselte Verbindungen

```csharp
// Encrypt if the server supports it, otherwise use plaintext
var connStr = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Preferred;";

// Require encryption; throw if the server does not support it
var connStr2 = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Required;";
```

| SslMode | Verhalten |
|---------|------|
| `None` / `Disabled` | Kein SSL verwenden |
| `Preferred` | Verschlüsselung bevorzugen, bei fehlender Unterstützung auf Klartext zurückfallen (Standard) |
| `Required` | Verschlüsselung erzwingen |
| `VerifyCA` / `VerifyFull` / `VerifyIdentity` | Prüft Zertifikatskette und Hostnamen; wirft bei Abweichung |

---

## Abfragen von Schema-Informationen

```csharp
var databases = conn.GetSchema("Databases");  // Database list
var tables = conn.GetSchema("Tables");         // Table list
var columns = conn.GetSchema("Columns");       // Column information
var indexes = conn.GetSchema("Indexes");       // Index information
```

---

## Asynchrone Methoden

Alle Kernoperationen unterstützen asynchrone Varianten:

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

Der Treiber bringt eine integrierte `ActivitySource`-Instrumentierung mit (Quellname `NewLife.MySql`) und gibt vier Arten von Spans aus: `Open` (Verbindung), `Execute` (Befehl, umfasst die Lebensdauer des Readers), `Commit` / `Rollback` (Transaktionen). Die Attribute folgen den stabilen semantischen Datenbankkonventionen von OpenTelemetry (`db.system.name` / `db.query.text` / `server.address` / `error.type` usw.). Das OpenTelemetry-SDK wird vom Nutzer bereitgestellt; der Treiber fügt keine Abhängigkeiten hinzu:

```csharp
using var tracerProvider = Sdk.CreateTracerProviderBuilder()
    .AddSource("NewLife.MySql")
    .AddOtlpExporter()
    .Build();
```

- **Geltungsbereich**: `net6.0` und höher; auf niedrigeren Versionen und ohne Abonnenten ist es ein No-Op ohne Overhead
- **Hinweis zum Datenschutz**: `db.query.text` zeichnet den Befehlstext auf; bevorzugen Sie parametrisierte Abfragen, damit keine Literale in die Telemetrie gelangen

---

## Verbindungspool

Der Verbindungspool ist standardmäßig aktiviert und erfordert keine zusätzliche Konfiguration. Jede eindeutige Verbindungszeichenfolge wird einem eigenen unabhängigen Pool zugeordnet.

- Beim Öffnen werden Verbindungen automatisch aus dem Pool entnommen
- Beim Schließen werden Verbindungen automatisch zurückgegeben (die TCP-Verbindung wird nicht getrennt)
- Ungültige Verbindungen werden automatisch entfernt
- Neue Verbindungen werden bei Bedarf erstellt
- **Automatische Wiederverbindung nach Netzwerkunterbrechung**: Bei erkannt getrennter Verbindung wird automatisch erneut versucht, was die Stabilität in langlebigen Szenarien erhöht

### Parameter des Verbindungspools

| Parameter | Standard | Beschreibung |
|------|--------|------|
| MinPoolSize | 0 | Minimale Anzahl von Verbindungen |
| MaxPoolSize | 100 | Maximale Anzahl von Verbindungen |
| ConnectionLifeTime | 0 | Lebensdauer einer Verbindung (Sekunden); 0 bedeutet unbegrenzt |
| ConnectionIdleTime | 300 | Idle-Timeout (Sekunden); danach werden Verbindungen zurückgewonnen |
| ValidationInterval | 30 | Intervall der Idle-Validierung (Sekunden) |
| PoolExpireTime | 600 | Leerlauf-Ablauf des gesamten Pools (Sekunden); `0` deaktiviert die Bereinigung |

```csharp
var connStr = "Server=localhost;Database=mydb;...;MinPoolSize=5;MaxPoolSize=50;ConnectionLifeTime=3600;";
```

---

## XCode-ORM-Integration

Wird über `MySqlClientFactory` automatisch als MySQL-Treiber für XCode registriert:

```csharp
using XCode.DataAccessLayer;

DAL.AddConnStr("mysql", "Server=localhost;Database=mydb;User Id=root;******;", null, "MySql");

var dal = DAL.Create("mysql");
var tables = dal.Tables;
```

---

## Datenbank wechseln

### ChangeDatabase (empfohlen)

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=db1;...");
conn.Open();
conn.ChangeDatabase("db2"); // Internally Close + Reopen
```

> ⚠️ Ein Wechsel mitten in einer Transaktion wird nicht unterstützt (die Transaktion geht verloren); verwenden Sie für jede Datenbank eine eigene Verbindung.

### SqlClient.SetDatabaseAsync (Low-Level-API)

```csharp
await conn.Client.SetDatabaseAsync("information_schema"); // COM_INIT_DB
```

Schließt die Verbindung nicht; wechselt nur die aktuelle Datenbank auf dem Server, geeignet für temporäre Abfrageszenarien.

---

## OceanBase / TiDB-Unterstützung

Der Treiber erkennt den Datenbanktyp automatisch anhand der Versionszeichenfolge im Handshake-Paket; die Verbindungsherstellung ist genau dieselbe wie bei MySQL:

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

Einfaches SQL, Transaktionen, parametrisierte Abfragen und Batch-Operationen sind vollständig kompatibel.

---

## Zielframeworks

| Framework | Beschreibung |
|------|------|
| `net45` / `net461` | .NET Framework, kompatibel mit Legacy-Projekten |
| `netstandard2.0` / `netstandard2.1` | Plattformübergreifende Kompatibilität, unterstützt asynchrones Dispose |
| `net6.0` | Unterstützt zusätzlich die DbBatch-API |
| `net10.0` / `net11.0` | Neuestes .NET, optimale Leistung |

---

## NativeAOT-Bereitstellung

Mit den Zielframeworks `net8.0+` hat der Treiber die echte NativeAOT-Publish-Validierung bestanden (lokale Messungen und CI unter win-x64 und linux-x64; alle 27 Rauchtest-Szenarien mit 0 ILC-Warnungen, und der Entity-Mapping-Pfad läuft mit `IsDynamicCodeSupported=False`). Das Veröffentlichen nativer Binärdateien erfordert **keine Anpassungen auf der Aufruferseite**; die CI schützt kontinuierlich vor Regressionen über eine Matrix aus RIDs (win-x64 / linux-x64 / linux-arm64 / win-arm64 / osx-x64 / osx-arm64 / musl, plus einen QEMU-emulierten Rauchtest für LoongArch linux-la64) und über Trimming-Modi (`TrimMode=partial` und `full`; Beobachtungsphase für die letzten beiden Gruppen):

```xml
<PropertyGroup>
  <PublishAot>true</PublishAot>
</PropertyGroup>
```

```powershell
dotnet publish -c Release -r linux-x64
```

| Punkt | Inhalt |
|------|------|
| Geltungsbereich | `net8.0+`; `net6.0` erfordert einen experimentellen Schalter, frühere Frameworks werden nicht unterstützt |
| Verifizierte Fähigkeiten | Verbindung/Authentifizierung (einschließlich Handshake-Verbindungsattributen), synchrone und asynchrone Abfragen, serverseitiges Prepare, Batch (Wörterbuch/Array/Wertearray/pipelinegestützt), Transaktionen, gespeicherte Prozeduren, Schema-Metadaten, DbDataSource, DataAdapter, MySqlBulkCopy, Komprimierungsprotokoll, binlog-Abonnement, Tracing |
| Hinweise | Die Familie `MySqlDataAdapter` Fill/FillSchema/Update trägt `RequiresUnreferencedCode`-Annotationen (analog zu `DbDataAdapter`); getrimmte Anwendungen erklären die Erhaltungspflicht an der Aufrufstelle gemäß der System.Data-Semantik. Das Entity-Mapping (`ReadModelsAsync<T>`) verzweigt zur Laufzeit: `Expression.Compile` unter JIT, Reflektion bei NativeAOT-/getrimmten Builds — keiner der beiden Pfade benötigt den Interpreter |
| Trimming-Modi | Neben NativeAOT mit vollständigem Trimming ist `PublishTrimmed=true` mit dem .NET-8-Standard `TrimMode=partial` verifiziert (keine IL-Warnungen, Rauchtest erfolgreich); siehe CI-Job `native-smoke-trim` |
| Mobilgeräte | iOS erzwingt AOT, und die Veröffentlichung im Android Store trimmt standardmäßig; das `MobileSmoke`-Beispiel kann mit `-p:MobileSmokeLinkMode=SdkOnly` echtes Linker-Trimming ausführen |
| Ausführliche Bewertung | [AOT-Kompatibilitätsbewertung](Doc/AOT兼容性评估.md) |

---

## Hinweise

1. **MySQL-Version**: 5.x und höher unterstützt, 8.0+ empfohlen
2. **Zeichenkodierung**: standardmäßig UTF-8
3. **ChangeDatabase**: über Close/Reopen implementiert; ein Wechsel mitten in einer Transaktion wird nicht unterstützt, verwenden Sie daher eine eigene Verbindung
4. **Pipelinegestützte Ausführung**: nur für Batch-DML-Operationen, nicht für SELECT-Abfragen

---

## Verwandte Dokumentation

| Dokument | Beschreibung |
|------|------|
| [Anforderungen](Doc/需求文档.md) | Vision, Kernziele, Funktionsrichtungen |
| [Funktionsliste](Doc/功能清单.md) | Dreidimensionale Statusverfolgung von Implementierung/Tests/Kommentaren |
| [Architektur](Doc/架构设计.md) | Architekturüberblick, Protokollimplementierung, Technologieauswahl, Designentscheidungen, Treibervergleich |
| [Leistungstestbericht](Doc/性能测试报告.md) | Detaillierte Benchmark-Daten für Batch-Schreibvorgänge und Lesepfade |
| [Wettbewerbsanalyse](Doc/竞品分析报告.md) | Vergleich von Funktionen, Positionierung, Stärken und Lücken |
| [Changelog (中文)](Doc/ChangeLog.md) | Chinesisches Versionsprotokoll |
| [Changelog (EN)](Doc/ChangeLog.en.md) | Englisches Versionsprotokoll |
| [简体中文 README](README.zh-CN.md) | Chinesische Dokumentation, im selben Batch wie diese englische Version gepflegt |
| [Migrationsleitfaden: MySql.Data → NL](Doc/迁移指南_MySqlData.md) | Schritte und Hinweise zur Migration vom offiziellen Oracle-Treiber |
| [Migrationsleitfaden: MySqlConnector → NL](Doc/迁移指南_MySqlConnector.md) | Schritte und Hinweise zur Migration vom gängigen Community-Treiber |

## Ökosystem-Karte

NewLife ist ein geschichtetes Ökosystem aus Open-Source-Projekten, die jeweils eigene Versionen und Release-Zyklen haben. Die folgende Karte ist in allen NewLife-Repositories wortgleich; jedes Projekt verlinkt auf sein Repository und das zugehörige NuGet-Paket.

| Projekt | Funktion | Downloads |
| --- | --- | --- |
| **Grundlagen** | | |
| [NewLife.Core](https://github.com/NewLifeX/X) | Die grundlegende Kernbibliothek des NewLife-Ökosystems: einheitlich für Protokollierung, Konfiguration, Caching, Netzwerk, Serialisierung, Zeitplanung und APM-Tracing – auf hohe Leistung und wenige Allokationen ausgelegt. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Core?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Core) |
| [NewLife.XCode](https://github.com/NewLifeX/NewLife.XCode) | Hochleistungs-Datenmiddleware für .NET: mehrstufiges Caching, automatisches Sharding von Tabellen und Datenbanken sowie stark typisierte Abfragen tragen Einzeltabellen mit Dutzenden Milliarden Zeilen und sind mit Dutzenden Datenbanken kompatibel. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCode?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCode) |
| [NewLife.Net](https://github.com/NewLifeX/NewLife.Net) | Hochleistungs-Netzwerkbibliothek für .NET mit TCP/UDP und SRMP; auf einer Maschine gemessen 1,77 Mio. pps und 4 Mio. langlebige Verbindungen. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Net?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Net) |
| [NewLife.Remoting](https://github.com/NewLifeX/NewLife.Remoting) | Einheitliches .NET-Framework für Fernkommunikation: über SRMP, HTTP und WebSocket für RPC, Streaming-Push, Gerätebefehle und automatische Updates. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Remoting?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Remoting) |
| [NewLife.Agent](https://github.com/NewLifeX/NewLife.Agent) | Plattformübergreifendes Service-Framework für lang laufende .NET-Anwendungen: installiert Programme als Systemdienst und bietet Start/Stopp, Überwachung, Neustart und Selbstheilung aus einer Hand. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Agent?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Agent) |
| [NewLife.Templates](https://github.com/NewLifeX/NewLife.Zero) | dotnet-new-Vorlagen für NewLife-Projekte: Verwaltungsbackend, WebApi, Datenschicht, Hintergrundaufgaben, Systemdienste und Netzwerkdienste. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Templates?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Templates) |
| **Datenspeicher & Messaging** | | |
| [NewLife.Redis](https://github.com/NewLifeX/NewLife.Redis) | Hochleistungs-Redis-Client für .NET: Latenz im Mikrosekundenbereich, integrierter Verbindungspool und Nachrichtenwarteschlangen; angepasst an Redis-Dienste von Alibaba Cloud, Tencent Cloud und Huawei Cloud. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Redis?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Redis) |
| [NewLife.RocketMQ](https://github.com/NewLifeX/NewLife.RocketMQ) | Vollständig verwalteter RocketMQ-Client für .NET: Anbindung über Remoting und gRPC, ohne Abhängigkeiten von Drittanbietern; geeignet für Apache RocketMQ und Message-Queue-Dienste mehrerer Clouds. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.RocketMQ?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.RocketMQ) |
| [NewLife.MQTT](https://github.com/NewLifeX/NewLife.MQTT) | MQTT-Implementierung ohne Abhängigkeiten von Drittanbietern: Client und Broker in einem Paket, MQTT 3.1 bis 5.0, mit Cluster, Bridging und Regelwerk ab Werk. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MQTT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MQTT) |
| [NewLife.NovaDb](https://github.com/NewLifeX/NewLife.NovaDb) | Hybride Datenbank in reinem C#: läuft eingebettet oder im Netzwerk; eine Engine vereint relationale, Zeitreihen-, Nachrichtenwarteschlangen- und Schlüssel-Wert-Speicherung. Für Backup und Umzug genügt eine Ordnerkopie. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.NovaDb?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.NovaDb) |
| [NewLife.MySql](https://github.com/NewLifeX/NewLife.MySql) | MySQL-ADO.NET-Treiber in reinem C#, ohne Abhängigkeiten von Drittanbietern: gepipelte Batch-Schreibvorgänge und durchgängige Asynchronität erhöhen den Durchsatz; Unterstützung für XCode und EF. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MySql?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MySql) |
| [NewLife.TDengine](https://github.com/NewLifeX/NewLife.TDengine) | TDengine-ADO.NET-Treiber in reinem C#: wählt anhand der Adresse automatisch REST, WebSocket oder natives RPC; die beiden erstgenannten Varianten benötigen keine lokalen dynamischen Bibliotheken. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.TDengine?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.TDengine) |
| [NewLife.Presto](https://github.com/NewLifeX/NewLife.Presto) | ADO.NET-Treiber in reinem C#, ohne Abhängigkeiten von Drittanbietern: ein Paket für PrestoDB und Trino, vorrangig an XCode angepasst, mit Unterstützung für schreibgeschütztes EF Core/EF6. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Presto?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Presto) |
| **Web & verteilt** | | |
| [NewLife.Cube](https://github.com/NewLifeX/NewLife.Cube) | Schnelle Infrastruktur für .NET-Verwaltungsbackends: einmal die Entität definiert, erhält man eine Administrationsoberfläche mit Benutzerrechten und Standard-APIs; SSO, OAuth-Server und Mandantenfähigkeit sind integriert. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube) |
| [NewLife.Cube.Vue](https://github.com/NewLifeX/NewLife.Cube/tree/master/NewLife.Cube.Vue) | Frontend-Theme für Cube auf Vue 3 + Element Plus: Sobald das Backend Controller und Feldmetadaten definiert, stehen nutzbare CRUD-Seiten bereit; partielle Überschreibungen und Micro-Frontend-Montage werden unterstützt. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.Vue?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.Vue) |
| [NewLife.Cube.React](https://github.com/NewLifeX/NewLife.Cube.React) | Frontend-Theme für Cube auf React 19 + Ant Design 6: erzeugt Listen und Formulare aus den Feldmetadaten des Backends; zusammen mit NewLife.Cube genügt das Referenzieren der Pakete für ein vollständiges Verwaltungsbackend. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.React?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.React) |
| [Stardust](https://github.com/NewLifeX/Stardust) | Bündelt Registrierung/Discovery, Konfiguration, Überwachung, Releases und Gateway einer verteilten Anwendung in einer Plattform: zwei Zeilen Code in der Anwendung und ein Agent pro Knoten genügen zur Anbindung. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Stardust?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Stardust) |
| [AntJob](https://github.com/NewLifeX/AntJob) | Reine .NET-Plattform für verteilte Aufgabenplanung und Echtzeit-Datenverarbeitung: teilt große Aufgaben in parallele Shards, wiederholt Fehlschläge automatisch; in der Fachlogik genügt ein Handler. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AntJob?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AntJob) |
| **KI, Oberfläche & Vision** | | |
| [NewLife.AI](https://github.com/NewLifeX/NewLife.AI) | Open-Source-KI-Basisbibliothek für .NET: einheitliches IChatClient-Interface für 47 Modellanbieter, mit Funktionsaufrufen, MCP, Multimodalität und Multi-Agent-Unterstützung. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AI) |
| [ChatAI](https://github.com/NewLifeX/NewLife.AI/tree/master/NewLife.ChatAI) | Open-Source-Webchat-System und KI-Gateway auf Basis von NewLife.AI: Unterhaltungen mit mehreren Modellen sowie Skill- und Verbrauchsverwaltung; eigenständig bereitstellbar oder in ASP.NET Core einbettbar. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ChatAI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ChatAI) |
| [NewLife.Imaging](https://github.com/NewLifeX/NewLife.Imaging) | Vollständig verwaltete .NET-Grundbibliothek für Bilder: mehrformatige Kodierung und Dekodierung, Pixelverarbeitung und 2D-Rendering ohne Grafikkomponenten des Systems; NativeAOT-fähig. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Imaging?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Imaging) |
| [NewLife.UI](https://github.com/NewLifeX/NewLife.UI) | Plattformübergreifendes UI-Framework für industrielle HMI, Monitoring-Panels und souveräne Büroanwendungen: Die verwaltete Schicht liefert UI-Baum, Layout, Stile und Eingabe-Routing; native Brücken haben Vorrang, eigenes Zeichnen dient als Rückfallebene. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UI) |
| [NewLife.Vision](https://github.com/NewLifeX/NewLife.Vision) | Bibliothek für visuelles Verstehen in .NET: macht aus Pixeln durchsuchbare und entscheidungsfähige Ergebnisse zu Text, Barcodes, Objekten und Gesichtern; die Erkennungs-Engine ist austauschbar. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Vision?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Vision) |
| [NewLife.ML](https://github.com/NewLifeX/NewLife.ML) | Machine-Learning-Bibliothek für tabellarische und streamende Daten in .NET: In vier Schritten – Daten abrufen, trainieren, speichern, vorhersagen – werden Fachtabellen zu einsatzfähigen Modellen; über ONNX lassen sich extern trainierte Ergebnisse wiederverwenden. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ML?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ML) |
| **Industrie & IoT** | | |
| [NewLife.IoT](https://github.com/NewLifeX/NewLife.IoT) | IoT-Standardbibliothek: definiert einheitliche Treiberschnittstellen, Gerätemodelle und Transportverträge, entkoppelt IoT-Plattformen von Hardwaretreibern und liefert allgemeine Treiber für serielle Schnittstellen, TCP, HTTP und mehr. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IoT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IoT) |
| [NewLife.Modbus](https://github.com/NewLifeX/NewLife.Modbus) | Modbus-Protokollbibliothek für die Industrie: Master und Slave, 19 Funktionscodes und die Übertragungsarten TCP, UDP, RTU und ASCII; aufeinanderfolgende Adressen lassen sich für die Batch-Erfassung zusammenfassen. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Modbus?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Modbus) |
| [NewLife.Siemens](https://github.com/NewLifeX/NewLife.Siemens) | Siemens-S7-Protokollbibliothek: rein verwalteter Zugriff auf die Reihen S7-200 bis S7-1500, Lesen und Schreiben von DB- sowie Ein- und Ausgangsbereichen, integrierter SPS-Simulator und Einsatz als Standard-IoT-Treiber. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Siemens?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Siemens) |
| [NewLife.Omron](https://github.com/NewLifeX/NewLife.Omron) | Omron-SPS-Protokollbibliothek: über FINS/TCP, FINS/UDP und HostLink für Geräte mit Netzwerk- oder serieller Schnittstelle; ohne Abhängigkeiten von Drittanbietern werden Speicherbereiche gelesen, geschrieben und Geräte überwacht. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Omron?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Omron) |
| [NewLife.Melsec](https://github.com/NewLifeX/NewLife.Melsec) | Kommunikationsbibliothek für Mitsubishi-SPS: über serielles FxLinks sowie MC- und SLMP-Ethernet-Frames für die Reihen FX, Q, iQ-R und weitere; rein verwaltet und ohne kommerzielle Lizenzbibliotheken. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Melsec?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Melsec) |
| [NewLife.Schneider](https://github.com/NewLifeX/NewLife.Schneider) | Kommunikationstreiber für Schneider-SPS: liest und schreibt native Adressen wie %MW, %M, %I und %QW über Modbus TCP; tagbasiertes Lesen und Schreiben sowie automatische Typumwandlung kapseln die Protokolldetails. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Schneider?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Schneider) |
| [NewLife.OPC](https://github.com/NewLifeX/NewLife.OPC) | OPC-UA- und OPC-DA-Treiber: vereinheitlicht beide OPC-Servertypen unter einer Schnittstelle zum Lesen und Schreiben von IoT-Punkten; Ergebnisse enthalten Qualitätskennzeichen und Zeitstempel, gedacht für Prozesssteuerung und Datenerfassung in der Fertigung. | [![OPC UA](https://img.shields.io/nuget/dt/NewLife.OpcUa?style=flat-square&logo=nuget&label=OPC%20UA)](https://www.nuget.org/packages/NewLife.OpcUa) [![OPC DA](https://img.shields.io/nuget/dt/NewLife.OpcDa?style=flat-square&logo=nuget&label=OPC%20DA)](https://www.nuget.org/packages/NewLife.OpcDa) |
| [NewLife.BACnet](https://github.com/NewLifeX/NewLife.BACnet) | BACnet/IP-Protokollstack für die Gebäudeautomation: rein verwaltete Geräteerkennung, Eigenschafts-Lese- und Schreibzugriffe, COV-Änderungsabonnements und Alarmbehandlung; Client und Server in einem, einsetzbar als IoT-Plattformtreiber. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.BACnet?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.BACnet) |
| [NewLife.LoRa](https://github.com/NewLifeX/NewLife.LoRa) | Kompletter LoRaWAN-Netzwerk- und Anwendungsserver in reinem C#: bindet Semtech-Gateways an und übernimmt OTAA-/ABP-Registrierung, Downlink-Planung für Class A/C sowie Datenpersistenz. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.LoRa?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.LoRa) |
| [ZeroIoT](https://github.com/NewLifeX/ZeroIoT) | Leichtgewichtige IoT-Plattform und Edge-Gateway: sammelt Gerätedaten über NewLife.IoT-Treiber, meldet per HTTP/MQTT nach oben und sendet Steuerbefehle; dient als Grundgerüst für eigene Plattformen. | — |
| **Fahrzeugtelemetrie** | | |
| [NewLife.JT808](https://github.com/NewLifeX/NewLife.JT808) | Kompletter JT/T-808-Pfad für Fahrzeugortung und -überwachung: alle drei Protokollversionen 2011/2013/2019 mit über 70 Nachrichtenkörpern sowie TCP-Gateway, Web-Verwaltung und konsumierende Dienste. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT808?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT808) |
| [NewLife.JT809](https://github.com/NewLifeX/NewLife.JT809) | JT/T-809-Protokoll für die Kopplung von Transportaufsichtsplattformen: Client und Server für über- und untergeordnete Plattformen, verschlüsselte Verbindungen und Geschäftsnachrichten der drei Versionen 2011/2013/2019. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT809?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT809) |
| [NewLife.JT1078](https://github.com/NewLifeX/NewLife.JT1078) | JT/T-1078-Fahrzeugvideoprotokoll: parst RTP und remuxt zu FLV/fMP4; bietet TCP/UDP-Anbindung, Live-Streaming per HTTP/WebSocket sowie Wiedergabe von Aufzeichnungen. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT1078?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT1078) |
| **Domänenkomponenten** | | |
| [NewLife.Office](https://github.com/NewLifeX/NewLife.Office) | Open-Source-Bibliothek für Office-Dokumente in .NET: liest und schreibt Excel, Word, PPT, PDF und weitere Formate ohne externe Abhängigkeiten; für KI-gestützte Bearbeitung mit Struktur-Snapshots und Anker-Patches. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Office?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Office) |
| [NewLife.Audio](https://github.com/NewLifeX/NewLife.Audio) | Plattformübergreifende Audiobibliothek für .NET: Codecs, DSP, Sprachvorverarbeitung und Container-Lese-/Schreibzugriffe, vorrangig rein verwaltet; die Signalverarbeitungskette lässt sich frei kombinieren. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Audio?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Audio) |
| [NewLife.Video](https://github.com/NewLifeX/NewLife.Video) | .NET-Videobibliothek für IoT-Überwachung und Echtzeit-Streaming: eine Frame-basierte API bündelt Codecs, Container und Streaming-Einspeisung; deckt Szenarien wie ONVIF und GB/T 28181 ab. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Video?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Video) |
| [NewLife.Map](https://github.com/NewLifeX/NewLife.Map) | Ein IMap-Interface vereint geografische Dienste wie Baidu, AMap, Tencent und Tianditu; eingebaut sind Koordinatenumrechnung und ein Circuit-Breaker für mehrere Schlüssel, sodass ein Anbieterwechsel ohne Codeänderung möglich ist. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Map?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Map) |
| [NewLife.IP](https://github.com/NewLifeX/NewLife.IP) | IPv4-Zuordnungsdatenbank für den Servereinsatz: offline per speichergemappter binärer Suche ohne Laden der gesamten Tabelle, online optional mit Cache; die Datendatei wird automatisch aktualisiert. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IP?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IP) |
| [NewLife.Holiday](https://github.com/NewLifeX/NewLife.Holiday) | Offline-Bibliothek chinesischer Feiertage für Anwesenheit, Schichtplanung und Abrechnung: enthält Feiertage und Ausgleichstage vergangener Jahre, kann künftige Jahre ableiten und liefert Mondkalender sowie die 24 Solarterme. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Holiday?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Holiday) |
| **Werkzeuge & Produkte** | | |
| [CrazyCoder](https://github.com/NewLifeX/XCoder) | Plattformübergreifende Offline-Werkzeugkiste für Entwickler und Betrieb: bündelt Codegenerierung, Debuggen von Netzwerk und Industriegeräten, Ver- und Entschlüsselung, reguläre Ausdrücke und Textverarbeitung. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCoder?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCoder) |
| [NewLife.UnitTest](https://github.com/NewLifeX/NewLife.UnitTest) | Bibliothek zur Steuerung der Ausführungsreihenfolge von xUnit-Tests: Tests laufen in Quellcode-Reihenfolge oder nach Priorität über das TestOrder-Attribut, sodass voneinander abhängige Fälle wie vorgesehen ausgeführt werden. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UnitTest?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UnitTest) |
| [XProxy](https://github.com/NewLifeX/XProxy) | Host für Proxyserver: Ein Prozess betreibt gleichzeitig NAT-Portweiterleitung sowie HTTP-Forward- und -Reverse-Proxy; als Systemdienst installierbar, mit Hot Reload der Konfiguration und NativeAOT-Unterstützung. | — |
| [GitCandy](https://github.com/NewLifeX/GitCandy) | Sofort einsetzbare selbst gehostete Git-Plattform: unterstützt öffentliche und private Repositorys sowie Rechte auf Team- und Personenebene; Code-Browser, Blame-Überprüfung und Betriebsprotokollierung sind integriert. | — |
| [LuckyClover](https://github.com/NewLifeX/LuckyClover) | .NET-Laufzeitinstaller, der sich aus älteren Hosts starten lässt: wählt je nach System automatisch eine LTS- oder STS-Version und installiert sie still; deckt auch ältere Windows- und Linux-Systeme ab. | — |

> Die Badges zeigen das Haupt-NuGet-Paket jedes Projekts; bei OPC werden UA und DA nebeneinander aufgeführt. Weitere Theme-, Erweiterungs- und Satellitenpakete stehen auf den jeweiligen NuGet-Seiten. Weitere hier nicht aufgeführte Komponenten (Office-Erweiterungen, Protokolltreiber, Themes und mehr) sind in der [NewLifeX-Organisation](https://github.com/NewLifeX) und auf [newlifex.com](https://newlifex.com) zu finden.

## Team

<img src="https://newlifex.com/logo.png" width="48" align="right" alt="NewLife" />

NewLife wurde 2002 gegründet und widmet sich seit mehr als zwei Jahrzehnten dem .NET-, IoT- und KI-Ökosystem. Das Team verantwortet fast 100 Open-Source-Projekte, davon 48 Hauptprojekte in der Ökosystem-Karte. Unser Leitspruch lautet: „Lernen kennt kein Dienstalter – wer es beherrscht, wird zum Lehrmeister“.

Die Open-Source-Projekte decken die Bereiche Energie, Logistik und Paketzustellung, Gesundheitswesen, Automobilelektronik, Industrieautomation, Bildung, grenzüberschreitenden E-Commerce, Unternehmensführung, Internet, Big Data und souveräne IT ab und liefern für diese Branchen integrierte Hard- und Softwarelösungen.

Die Open-Source-Komponenten wurden auf NuGet insgesamt <!--nuget-total:start-->6.97M<!--nuget-total:end--> Mal heruntergeladen (gesamtes Ökosystem, Stand 2026-12).

Website: https://newlifex.com · Open-Source-Organisation: https://github.com/NewLifeX · NuGet: https://www.nuget.org/profiles/newlife

<details>
<summary>WeChat-Offizieller Account: 智能大石头 (zum Folgen scannen)</summary>

![智能大石头](https://newlifex.com/stone.jpg)

</details>

## Lizenz

Dieses Projekt steht unter der [MIT](LICENSE)-Lizenz.
