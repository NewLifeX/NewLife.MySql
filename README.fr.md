# NewLife.MySql — Pilote MySQL hautes performances en C# pur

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
🌐 [English](README.md) | [简体中文](README.zh-CN.md) | [繁體中文](README.zh-TW.md) | [Español](README.es.md) | [Deutsch](README.de.md) | [日本語](README.ja.md) | [Português](README.pt.md) | [Русский](README.ru.md) | [한국어](README.ko.md) | [العربية](README.ar.md)
<!-- lang:end -->

**NewLife.MySql** est un pilote client MySQL en C# pur développé par l'équipe NewLife. Construit sur les interfaces standard ADO.NET, il implémente directement la couche protocole MySQL (Protocol Version 10) au-dessus de TCP. Il ne dépend que de `NewLife.Core`, avec **zéro dépendance tierce**, une **asynchronie réelle de bout en bout** et une **licence MIT** pour un usage commercial sans arrière-pensée.

Son **exécution par lots en pipeline** (Pipeline) ramène les écritures par lots de 1 000 lignes de 2 473 ms à 70 ms en test local (35× par rapport à une référence ligne par ligne en autocommit) ; le gain augmente avec la taille du lot et la latence réseau, ce qui la rend adaptée aux opérations massives et aux scénarios de substitution en environnement 信创.

---

## Objectifs de conception

| Objectif | Description |
|------|------|
| **Léger et minimal** | Uniquement les opérations ADO.NET standard : CRUD, transactions, requêtes paramétrées, procédures stockées et opérations par lots |
| **Hautes performances** | Zéro allocation mémoire supplémentaire (`ArrayPool` / `OwnerPacket`), E/S asynchrones réelles, exécution par lots en pipeline |
| **Pile 100 % nationale (chinoise)** | Code cœur entièrement maîtrisé, sous licence MIT, sans obligations de copyleft, adapté aux environnements 信创 |
| **Adapté aux gros volumes** | Ensembles de paramètres en dictionnaire / liaison de tableaux / pipeline / VALUES multi-lignes / DbBatch, des dizaines de milliers aux millions de lignes |
| **Large compatibilité** | `net45` ~ `net11` pour toutes les versions, MySQL 5.x ~ 9.0+, compatible OceanBase / TiDB / Doris / Aurora / CloudSQL, et prise en charge de NativeAOT à partir de `net8.0+` |

## Fonctionnalités principales

| Fonctionnalité | Description |
|------|------|
| Gestion des connexions | MySQL 5.x / 8.0 / 9.0+, plusieurs méthodes d'authentification : `mysql_native_password` + `caching_sha2_password` + `authentication_webauthn` |
| Unix Socket | Prise en charge des connexions locales par socket de domaine Unix, sans surcoût TCP |
| Protocole de compression | Transport compressé zlib (`UseCompression`) et zstd en option via le package `NewLife.MySql.Zstd` |
| Exécution de requêtes | `ExecuteReader` / `ExecuteScalar` / `ExecuteNonQuery`, interfaces ADO.NET complètes |
| Requêtes paramétrées | Substitution de paramètres côté client avec la syntaxe `@nom-du-parametre` et échappement automatique contre l'injection |
| Instructions préparées | `Prepare()` utilise le protocole binaire `COM_STMT_PREPARE`, avec un commutateur global optionnel `UseServerPrepare` |
| Opérations par lots | `ExecuteBatch` / `ExecuteArrayBatch` / pipeline / VALUES multi-lignes / DbBatch / `MySqlBulkCopy` |
| Exécution en pipeline | `Pipeline=true` envoie et reçoit par lots avec un seul aller-retour réseau ; 35× sur des lots de 1 000 lignes en test local, et le gain augmente avec la taille du lot et la latence |
| Transactions | `BeginTransaction` / `Commit` / `Rollback`, quatre niveaux d'isolation, annulation automatique |
| Procédures stockées | `CommandType.StoredProcedure`, prise en charge des paramètres IN/OUT |
| SSL/TLS | `SslMode=Preferred/Required`, prise en charge de TLS 1.2/1.3 |
| Pool de connexions | Activé par défaut, regroupé par chaîne de connexion, durée de vie et validation d'inactivité configurables, vérifications de santé et recyclage automatiques |
| Méthodes asynchrones | Chaîne complète `async/await` : `OpenAsync` / `ExecuteReaderAsync` / `ReadAsync`, etc. |
| Requêtes de schéma | Métadonnées Tables / Columns / Indexes / Databases, plus des requêtes étendues sur les index et clés étrangères |
| DbDataSource | `MySqlDataSource` de style .NET 7+, prise en charge de l'injection de dépendances |
| Traçage | Instrumentation `ActivitySource` intégrée (nom de source `NewLife.MySql`), émettant des spans Open / Execute / Commit / Rollback conformes aux conventions sémantiques stables d'OpenTelemetry, sans surcoût en l'absence d'abonné |
| DbBatch | API de lots ADO.NET standard de .NET 6+ |
| Données spatiales | Types Geometry de MySQL, enveloppe WKB `MySqlGeometry` |
| EF Core | Pris en charge via le paquet séparé `NewLife.MySql.EntityFrameworkCore` |
| Intégration XCode | Enregistrement automatique via `MySqlClientFactory`, intégration transparente avec l'ORM XCode |

---

## Points forts

### 🚀 Exécution par lots en pipeline (Pipeline)

Un mode pipeline innovant fondé sur le protocole binaire `COM_STMT_PREPARE + COM_STMT_EXECUTE` :

- **Phase 1** : construire et envoyer tous les paquets EXECUTE par lots, en ne vidant que le dernier paquet
- **Phase 2** : lire toutes les réponses OK/Error dans l'ordre par lots, en cumulant le nombre de lignes affectées
- La pile TCP regroupe les petits paquets (algorithme de Nagle), ce qui ne produit qu'un seul aller-retour réseau

**Données mesurées** (.NET 10 + MySQL 8.0.26 en localhost, pipeline + transaction comparé à une référence ligne par ligne en autocommit) :

| Scénario | Référence ligne par ligne | Pipeline(tx) | Accélération |
|------|------:|------:|------:|
| INSERT de 100 lignes | 244ms | 20ms | 12,2× |
| INSERT de 1 000 lignes | 2 473ms | 70ms | **35,3×** |

**Performances des trois pilotes** (opérations par lots de 10 000 lignes) :

| Opération | NewLife pipeline + liaison de tableaux (tx) | MySql.Data boucle préparée (tx) | MySqlConnector boucle préparée (tx) |
|------|------:|------:|------:|
| INSERT | 814ms | 1 089ms | 1 135ms |
| UPDATE | 856ms | 1 151ms | 1 196ms |
| DELETE | 816ms | 1 091ms | 1 126ms |

> Quelques milliers de lignes suffisent déjà à obtenir une accélération de **35×** sur un réseau local ; le gain augmente avec la taille du lot et la latence. MySql.Data et MySqlConnector n'ont pas d'API équivalente de liaison de tableaux/pipeline ; leurs chiffres utilisent donc une boucle de requêtes préparées dans une transaction. Les chemins multi-instructions `MySqlBatch`/`AllowBatch` ne font pas partie de ce test. Voir le [rapport de test de performance](Doc/性能测试报告.md) pour les données et la méthodologie.

### 📊 Chemin de lecture et compromis

**Performances de lecture** (10 000 lignes, ms, plus bas est meilleur ; NewLife utilise `ReadTableAsync`/`ReadModelsAsync` intégrés au pilote, les deux autres passent par le même helper `DbTable` NewLife au-dessus de leurs lecteurs ADO.NET) :

| Scénario | NewLife | MySql.Data | MySqlConnector | Remarque |
|------|------:|------:|------:|------|
| Lecture en masse (BulkRead) | **6.61** | 9.11 | 6.98 | 5 % de moins que MySqlConnector, 27 % de moins que MySql.Data |
| Remplissage DbTable | **6.67** | 22.34 | 6.95 | 4 % de moins que MySqlConnector, 70 % de moins que MySql.Data |
| Mappage d'entités (ReadModels) | **6.72** | 24.38 | 10.01 | 33 % de moins que MySqlConnector, 72 % de moins que MySql.Data |
| Requête ponctuelle ligne par ligne | 1,181 | 1,374 | **1,141** | 3,5 % de plus que MySqlConnector, 14 % de moins que MySql.Data |

> MySqlConnector est un pilote mature et performant, et un excellent choix généraliste ; ces chiffres proviennent d'un seul environnement local et doivent être validés sur votre propre schéma et réseau. Méthodologie complète : [rapport de test de performance](Doc/性能测试报告.md).

**Choisir un pilote**

| Si votre priorité est... | Pilote suggéré |
|------|------|
| DML par lots à gros volume, mappage d'entités intégré, cibles net45 ou adaptation aux bases nationales | NewLife.MySql |
| La plus grande communauté et un écosystème ORM/outils mature, avec d'excellentes performances globales | MySqlConnector |
| Le support commercial et la certification officielle Oracle | MySql.Data |

Les trois pilotes conviennent à la production. Les écarts de benchmark dépendent du matériel, du réseau, du schéma et de la charge.

### 🔧 Six options d'opérations par lots

| Option | API | Cas d'usage |
|------|-----|---------|
| Ensembles de paramètres en dictionnaire | `ExecuteBatch` | Paramètres dynamiques fournis par une collection |
| Liaison de tableaux de valeurs | `ExecuteBatchValues` | Import en masse (interne à `MySqlBulkCopy`), zéro allocation de dictionnaire ou d'objet paramètre |
| Liaison de tableaux | `ExecuteArrayBatch` | DML à gros volume, style Oracle |
| Pipeline | `Pipeline=true` | Dizaines ou centaines de milliers de lignes, entre centres de données |
| VALUES multi-lignes | SQL concaténé | Lots d'INSERT purs |
| DbBatch (.NET 6+) | `CreateBatch` | Lots mixtes d'instructions SQL différentes |

### 🛡️ Zéro dépendance tierce

Dépend uniquement de `NewLife.Core` (également de l'équipe NewLife), sous licence MIT, sans obligations de copyleft, pour un usage commercial sans arrière-pensée, adapté aux environnements 信创 et aux scénarios à audit de sécurité strict.

### ⚡ Optimisations de performance extrêmes

- `ArrayPool<T>` + `OwnerPacket` pour zéro allocation supplémentaire
- `Pool.StringBuilder` / `Pool.MemoryStream` entièrement mutualisés
- Chaîne complète `async/await`, sans anti-patron `sync-over-async`
- Analyse de protocole allégée ne lisant que les champs nécessaires

### 🌐 Large compatibilité

- **Frameworks** : `net45` / `net461` / `netstandard2.0` / `netstandard2.1` / `net6.0` / `net8.0` / `net10.0` / `net11.0`
- **NativeAOT** : `net8.0+` prend en charge le trimming et NativeAOT (`IsAotCompatible`, avec un test de fumée `AotSmoke` et une matrice CI des RID + modes de trimming pour la protection contre les régressions ; win-x64 / linux-x64 / linux-arm64 requis ; le trimming partial/full et LoongArch linux-la64 sont en période d'observation), voir [évaluation de compatibilité AOT](Doc/AOT兼容性评估.md)
- **MySQL** : 5.5 ~ 9.0+, `mysql_native_password` + `caching_sha2_password`
- **Bases compatibles** : OceanBase, TiDB, Doris (détection automatique), Aurora / CloudSQL (bases cloud), MariaDB (basique)
- **Compilation conditionnelle** : sélection automatique de l'implémentation optimale par framework

---

## Comparaison des fonctionnalités

Les trois pilotes sont activement maintenus et utilisables en production. « — » signifie qu'il n'existe pas d'équivalent intégré, et non que la fonction est impossible. Les capacités ont été vérifiées dans le code source et la documentation de chaque projet (2026-11).

| Fonctionnalité | NewLife.MySql | MySqlConnector | MySql.Data (Oracle) |
|------|:---:|:---:|:---:|
| **Maintenance / communauté** | Équipe NewLife, écosystème ciblé | Communauté open source, large adoption | Oracle, support commercial |
| **Licence** | **MIT** | MIT | GPLv2 + exception FOSS, ou licence commerciale |
| **Dépendances du paquet** | **1** (NewLife.Core) | 1~4 (selon la cible) | 5~6 |
| **Frameworks cibles** | net45~net11 | net462~net11 | net462~net11 |
| **E/S asynchrones réelles** | ✅ | ✅ | ✅ (8.0.33+) |
| **Lots préparés en pipeline** | ✅ `Pipeline` + liaison de tableaux | — (`MySqlBatch` concatène les commandes) | — (`AllowBatch` multi-instructions) |
| **Lots par ensembles de paramètres en dictionnaire** | ✅ | — | — |
| **Lots par liaison de tableaux** | ✅ | — | — |
| **DbBatch (.NET 6+)** | ✅ | ✅ | — |
| **DbDataSource (.NET 7+)** | ✅ | ✅ | — |
| **DataAdapter** | ✅ | ✅ (synchrone uniquement) | ✅ |
| **Import en masse** | ✅ MySqlBulkCopy | ✅ MySqlBulkCopy | ✅ MySqlBulkLoader |
| **Authentification WebAuthn** | ✅ | — | ✅ |
| **Unix Socket** | ✅ | ✅ | ✅ |
| **Compression** | ✅ zlib + zstd en option | ✅ zlib ; zstd sous .NET 11 | ✅ zlib |
| **Traçage OpenTelemetry** | ✅ intégré | ✅ intégré | ✅ paquet séparé (8.1+) |
| **EF Core / EF6** | ✅ les deux, développement interne | ✅ EF Core via Pomelo | ✅ officiel |
| **NativeAOT (net8.0+)** | ✅ | ✅ | — |
| **Intégration ORM XCode** | ✅ | — | — |
| **Détection automatique des bases nationales (OceanBase/TiDB/Doris)** | ✅ | — (utilisable comme compatible MySQL) | — (utilisable comme compatible MySQL) |

> Les nombres de dépendances proviennent des métadonnées NuGet (2026-11). Moins de dépendances facilitent l'audit de sécurité ; plus de dépendances peuvent apporter des capacités supplémentaires. Pour l'analyse complète des fonctionnalités et de l'architecture, voir [l'architecture](Doc/架构设计.md) et [l'analyse concurrentielle](Doc/竞品分析报告.md).

---

## Installation

```shell
dotnet add package NewLife.MySql
```

```xml
<PackageReference Include="NewLife.MySql" Version="1.0.*" />
```

Pour la compression zstd, installez aussi le package optionnel et choisissez l'algorithme :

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

## Démarrage rapide

### Chaîne de connexion

```
Server=localhost;Port=3306;Database=mydb;User Id=root;******;
```

| Paramètre | Alias | Valeur par défaut | Description |
|------|------|--------|------|
| Server | DataSource, Data Source | - | Adresse du serveur |
| Port | - | 3306 | Numéro de port |
| Database | - | - | Nom de la base de données |
| UserID | Uid, User Id, User | - | Nom d'utilisateur |
| Password | Pass, Pwd | - | Mot de passe |
| ConnectionTimeout | Connection Timeout | 15 | Délai de connexion (secondes) |
| CommandTimeout | Default Command Timeout | 30 | Délai d'exécution des commandes (secondes) |
| SslMode | Ssl Mode | Preferred | Mode SSL (None/Preferred/Required/VerifyCA/VerifyFull/VerifyIdentity) |
| UseServerPrepare | Use Server Prepare | false | Commutateur global de préparation côté serveur |
| Pipeline | Pipelining | false | Commutateur d'exécution en pipeline |

### Ouvrir une connexion

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=mydb;User Id=root;******;");
conn.Open();
// The connection is closed automatically and returned to the pool when the using scope ends
```

### Interroger un jeu de résultats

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

### Interroger une valeur scalaire

```csharp
using var cmd = new MySqlCommand(conn, "SELECT COUNT(*) FROM users");
var count = cmd.ExecuteScalar();
```

### Exécuter une instruction DML

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES('Tom', 25)");
var affectedRows = cmd.ExecuteNonQuery();

// Shortcut
var rows = conn.ExecuteNonQuery("DELETE FROM logs WHERE created < '2024-01-01'");
```

---

## Requêtes paramétrées

Utilisez la syntaxe `@nom-du-parametre` pour lier les paramètres ; les valeurs sont échappées automatiquement contre l'injection :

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

**Types de paramètres pris en charge** :

| Type .NET | Exemple de littéral SQL |
|-----------|---------------|
| `String` | `'hello'` (caractères spéciaux échappés automatiquement) |
| `Int32` / `Int64` et autres types numériques | `42` |
| `Boolean` | `1` ou `0` |
| `DateTime` | `'2025-07-01 12:30:00'` |
| `Byte[]` | `X'CAFE'` |
| `MySqlGeometry` | Données de géométrie au format WKB |
| `Guid` | `'01234567-89ab-cdef-...'` |
| `Enum` | Converti en nombre |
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

Quatre niveaux d'isolation sont pris en charge : `ReadUncommitted` / `ReadCommitted` / `RepeatableRead` (par défaut) / `Serializable`

```csharp
using var tr = conn.BeginTransaction(IsolationLevel.ReadCommitted);
```

Si une transaction est libérée sans être validée ni annulée, elle est annulée automatiquement.

---

## Procédures stockées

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

## Instructions préparées

Utilisez `Prepare()` pour compiler le SQL sur le serveur ; les exécutions suivantes utilisent le protocole binaire :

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

Vous pouvez aussi l'activer globalement via la chaîne de connexion, afin que chaque requête paramétrée utilise automatiquement le protocole binaire :

```
UseServerPrepare=true;
```

---

## Opérations par lots

### Option A : ensembles de paramètres en dictionnaire

Exécutez le même SQL avec plusieurs jeux de paramètres liés ; la préparation est faite en interne et automatiquement :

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

### Option B : liaison de tableaux (style Oracle)

Définissez les valeurs des paramètres sous forme de tableaux et indiquez le nombre d'exécutions :

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES(@name, @age)");
cmd.Parameters.AddWithValue("name", new[] { "Alice", "Bob", "Charlie" });
cmd.Parameters.AddWithValue("age", new[] { 25, 30, 22 });

var totalAffected = cmd.ExecuteArrayBatch(3);
// or await cmd.ExecuteArrayBatchAsync(3);
```

### Option C : exécution en pipeline

Activez `Pipeline=true` dans la chaîne de connexion pour envoyer et recevoir par lots avec un seul aller-retour réseau :

```csharp
var connStr = "Server=localhost;Database=mydb;User Id=root;******;Pipeline=true;";
using var conn = new MySqlConnection(connStr);
conn.Open();

using var cmd = new MySqlCommand(conn, "UPDATE users SET age=@age WHERE name=@name");
cmd.Parameters.AddWithValue("age", agesArray);    // Int32[10000]
cmd.Parameters.AddWithValue("name", namesArray);   // String[10000]
var totalAffected = cmd.ExecuteArrayBatch(10000);
```

Le pipeline fonctionne pour INSERT / UPDATE / DELETE et peut être combiné avec des ensembles de paramètres en dictionnaire ou la liaison de tableaux. Plus la latence réseau est élevée (par exemple entre centres de données), plus le gain est important.

### Option D : VALUES multi-lignes

```csharp
var sql = "INSERT INTO users(name, age) VALUES('Alice', 25), ('Bob', 30), ('Charlie', 22)";
conn.ExecuteNonQuery(sql);
```

### Option E : API DbBatch (.NET 6+)

```csharp
var batch = conn.CreateBatch();
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X1', 10)"));
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X2', 20)"));
batch.BatchCommands.Add(new MySqlBatchCommand("UPDATE users SET age = age + 1 WHERE name = 'X1'"));

using var reader = batch.ExecuteReader();
```

---

## Prise en charge d'EF Core

Le paquet `NewLife.MySql.EntityFrameworkCore` fournit un fournisseur de base de données EF Core prenant en charge .NET 6 / .NET 8 / .NET 10 / .NET 11.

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

**Fonctionnalités prises en charge** :

| Fonctionnalité | Description |
|------|------|
| Mappage de types | Int / Long / String / DateTime / Decimal / Guid / Boolean / Byte[] |
| Traduction des requêtes | LINQ → syntaxe MySQL (backticks, LIMIT/OFFSET) |
| Traduction des méthodes | Contains / StartsWith / EndsWith / ToUpper / ToLower / Trim / Replace / Substring / Length |
| Traduction des membres | DateTime.Year / Month / Day / Hour / Minute / Second |
| Prise en charge des migrations | CreateTable / AlterColumn / AddColumn / DropColumn / RenameTable / CreateIndex / DropIndex |
| Stratégie de génération de valeurs | Clés primaires d'identité AUTO_INCREMENT |

---

## Connexions chiffrées SSL/TLS

```csharp
// Encrypt if the server supports it, otherwise use plaintext
var connStr = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Preferred;";

// Require encryption; throw if the server does not support it
var connStr2 = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Required;";
```

| SslMode | Comportement |
|---------|------|
| `None` / `Disabled` | Ne pas utiliser SSL |
| `Preferred` | Préférer le chiffrement, revenir au texte en clair si non pris en charge (par défaut) |
| `Required` | Forcer le chiffrement |
| `VerifyCA` / `VerifyFull` / `VerifyIdentity` | Vérifie la chaîne de certificats et le nom d'hôte ; lève une exception en cas de différence |

---

## Requêtes d'informations de schéma

```csharp
var databases = conn.GetSchema("Databases");  // Database list
var tables = conn.GetSchema("Tables");         // Table list
var columns = conn.GetSchema("Columns");       // Column information
var indexes = conn.GetSchema("Indexes");       // Index information
```

---

## Méthodes asynchrones

Toutes les opérations principales disposent de versions asynchrones :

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

## Traçage (OpenTelemetry)

Le pilote intègre une instrumentation `ActivitySource` (nom de source `NewLife.MySql`), émettant quatre types de spans : `Open` (connexion), `Execute` (commande, couvrant la durée de vie du reader), `Commit` / `Rollback` (transactions). Les attributs suivent les conventions sémantiques stables de base de données d'OpenTelemetry (`db.system.name` / `db.query.text` / `server.address` / `error.type`, etc.). Le SDK OpenTelemetry est fourni par le consommateur ; le pilote n'ajoute aucune dépendance :

```csharp
using var tracerProvider = Sdk.CreateTracerProviderBuilder()
    .AddSource("NewLife.MySql")
    .AddOtlpExporter()
    .Build();
```

- **Portée** : `net6.0` et au-delà ; sur les versions inférieures et sans abonné, il s'agit d'une opération neutre sans surcoût
- **Note de confidentialité** : `db.query.text` enregistre le texte de la commande ; privilégiez les requêtes paramétrées pour que les littéraux n'entrent pas dans la télémétrie

---

## Pool de connexions

Le pool de connexions est activé par défaut, sans configuration supplémentaire. Chaque chaîne de connexion unique correspond à son propre pool indépendant.

- Les connexions sont obtenues automatiquement du pool à l'ouverture
- Les connexions sont restituées automatiquement à la fermeture (la connexion TCP n'est pas coupée)
- Les connexions invalides sont supprimées automatiquement
- De nouvelles connexions sont créées à la demande
- **Reconnexion automatique après une coupure réseau** : nouvelle tentative automatique lorsqu'une connexion perdue est détectée, ce qui améliore la stabilité des scénarios de longue durée

### Paramètres du pool de connexions

| Paramètre | Valeur par défaut | Description |
|------|--------|------|
| MinPoolSize | 0 | Nombre minimum de connexions |
| MaxPoolSize | 100 | Nombre maximum de connexions |
| ConnectionLifeTime | 0 | Durée de vie des connexions (secondes) ; 0 signifie jamais d'expiration |
| ConnectionIdleTime | 300 | Délai d'inactivité (secondes) ; les connexions sont récupérées à son expiration |
| ValidationInterval | 30 | Intervalle de validation des connexions inactives (secondes) |
| PoolExpireTime | 600 | Expiration pour inactivité de l'ensemble du pool (secondes) ; `0` désactive le nettoyage |

```csharp
var connStr = "Server=localhost;Database=mydb;...;MinPoolSize=5;MaxPoolSize=50;ConnectionLifeTime=3600;";
```

---

## Intégration de l'ORM XCode

Enregistré automatiquement comme pilote MySQL pour XCode via `MySqlClientFactory` :

```csharp
using XCode.DataAccessLayer;

DAL.AddConnStr("mysql", "Server=localhost;Database=mydb;User Id=root;******;", null, "MySql");

var dal = DAL.Create("mysql");
var tables = dal.Tables;
```

---

## Changer de base de données

### ChangeDatabase (recommandé)

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=db1;...");
conn.Open();
conn.ChangeDatabase("db2"); // Internally Close + Reopen
```

> ⚠️ Le changement au milieu d'une transaction n'est pas pris en charge (la transaction est perdue) ; créez une connexion indépendante pour chaque base de données.

### SqlClient.SetDatabaseAsync (API de bas niveau)

```csharp
await conn.Client.SetDatabaseAsync("information_schema"); // COM_INIT_DB
```

Ne ferme pas la connexion ; ne change que la base de données courante côté serveur, adapté aux scénarios de requêtes temporaires.

---

## Prise en charge d'OceanBase / TiDB

Le pilote détecte automatiquement le type de base de données à partir de la chaîne de version du paquet de handshake ; la méthode de connexion est exactement identique à celle de MySQL :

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

Le SQL de base, les transactions, les requêtes paramétrées et les opérations par lots sont tous compatibles.

---

## Frameworks cibles

| Framework | Description |
|------|------|
| `net45` / `net461` | .NET Framework, compatible avec les projets existants |
| `netstandard2.0` / `netstandard2.1` | Compatibilité multiplateforme, prise en charge de Dispose asynchrone |
| `net6.0` | Prise en charge supplémentaire de l'API DbBatch |
| `net10.0` / `net11.0` | Dernière version de .NET, performances optimales |

---

## Déploiement NativeAOT

Avec les frameworks cibles `net8.0+`, le pilote a passé une validation de publication NativeAOT réelle (mesures locales et CI sous win-x64 et linux-x64 ; les 27 scénarios de test de fumée sont passés avec 0 avertissement ILC, et le chemin de mappage d'entités s'exécute avec `IsDynamicCodeSupported=False`). La publication de binaires natifs ne nécessite **aucun correctif côté appelant** ; la CI protège en continu contre les régressions sur une matrice de RID (win-x64 / linux-x64 / linux-arm64 / win-arm64 / osx-x64 / osx-arm64 / musl, plus un test de fumée émulé par QEMU pour LoongArch linux-la64) et sur les modes de trimming (`TrimMode=partial` et `full` ; période d'observation pour les deux derniers groupes) :

```xml
<PropertyGroup>
  <PublishAot>true</PublishAot>
</PropertyGroup>
```

```powershell
dotnet publish -c Release -r linux-x64
```

| Élément | Contenu |
|------|------|
| Portée | `net8.0+` ; `net6.0` nécessite un commutateur expérimental, et les frameworks antérieurs ne sont pas pris en charge |
| Capacités vérifiées | Connexion/authentification (y compris les attributs de connexion du handshake), requêtes synchrones et asynchrones, préparation côté serveur, lots (dictionnaire/tableau/tableau de valeurs/pipeline), transactions, procédures stockées, métadonnées de schéma, DbDataSource, DataAdapter, MySqlBulkCopy, protocole de compression, abonnement binlog, traçage |
| Remarques | La famille Fill/FillSchema/Update de `MySqlDataAdapter` porte des annotations `RequiresUnreferencedCode` (comme `DbDataAdapter`) ; les applications trimmées déclarent la responsabilité de préservation au point d'appel selon la sémantique de System.Data. Le mappage d'entités (`ReadModelsAsync<T>`) se branche à l'exécution : `Expression.Compile` sous JIT, réflexion sur les builds NativeAOT/trimmed — aucun des deux chemins ne nécessite l'interpréteur |
| Modes de trimming | Outre NativeAOT en trimming complet, `PublishTrimmed=true` avec le `TrimMode=partial` par défaut de .NET 8 est vérifié (aucun avertissement IL, test de fumée réussi) ; voir le job CI `native-smoke-trim` |
| Mobile | iOS impose AOT et la publication sur le store Android applique le trimming par défaut ; l'exemple `MobileSmoke` peut s'exécuter avec `-p:MobileSmokeLinkMode=SdkOnly` pour exercer le trimming réel du linker |
| Évaluation détaillée | [Évaluation de compatibilité AOT](Doc/AOT兼容性评估.md) |

---

## Remarques

1. **Version de MySQL** : 5.x et au-delà pris en charge, 8.0+ recommandé
2. **Encodage des caractères** : UTF-8 par défaut
3. **ChangeDatabase** : implémenté via Close/Reopen ; le changement au milieu d'une transaction n'est pas pris en charge, utilisez donc une connexion indépendante
4. **Exécution en pipeline** : uniquement pour les opérations DML par lots, pas pour les requêtes SELECT

---

## Documentation associée

| Document | Description |
|------|------|
| [Exigences](Doc/需求文档.md) | Vision, objectifs principaux, orientations fonctionnelles |
| [Liste des fonctionnalités](Doc/功能清单.md) | Suivi tridimensionnel de l'implémentation/des tests/des commentaires |
| [Architecture](Doc/架构设计.md) | Vue d'ensemble de l'architecture, implémentation du protocole, choix technologiques, décisions de conception, comparaison des pilotes |
| [Rapport de test de performance](Doc/性能测试报告.md) | Données de benchmark détaillées pour les écritures par lots et les chemins de lecture |
| [Analyse concurrentielle](Doc/竞品分析报告.md) | Comparaison des capacités, du positionnement, des forces et des écarts |
| [Journal des modifications (中文)](Doc/ChangeLog.md) | Journal des versions en chinois |
| [Journal des modifications (EN)](Doc/ChangeLog.en.md) | Journal des versions en anglais |
| [README 简体中文](README.zh-CN.md) | Documentation chinoise, maintenue dans le même lot que cette version anglaise |
| [Guide de migration : MySql.Data → NL](Doc/迁移指南_MySqlData.md) | Étapes et notes pour migrer depuis le pilote officiel d'Oracle |
| [Guide de migration : MySqlConnector → NL](Doc/迁移指南_MySqlConnector.md) | Étapes et notes pour migrer depuis le pilote communautaire le plus répandu |

## Carte de l'écosystème

L'écosystème NewLife est organisé en couches selon les dépendances ; chaque projet est versionné et publié indépendamment. La carte ci-dessous est reprise à l'identique dans tous les dépôts NewLife ; chaque projet renvoie à son dépôt de code et au paquet NuGet correspondant.

| Projet | Rôle | Téléchargements |
| --- | --- | --- |
| **Fondation** | | |
| [NewLife.Core](https://github.com/NewLifeX/X) | Bibliothèque centrale de l'écosystème NewLife : fournit de manière unifiée journalisation, configuration, cache, réseau, sérialisation, ordonnancement et traçage APM, avec de hautes performances et des allocations réduites. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Core?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Core) |
| [NewLife.XCode](https://github.com/NewLifeX/NewLife.XCode) | Intergiciel de données .NET hautes performances : compatible avec des dizaines de bases de données, il gère des tables uniques de dizaines de milliards de lignes grâce à ses caches multiniveaux, à son partitionnement automatique des tables et des bases et à ses requêtes fortement typées. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCode?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCode) |
| [NewLife.Net](https://github.com/NewLifeX/NewLife.Net) | Bibliothèque de communication réseau .NET hautes performances : prend en charge les protocoles TCP/UDP et SRMP, avec des mesures sur une seule machine de 1,77 million de paquets par seconde (pps) et de 4 millions de connexions persistantes. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Net?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Net) |
| [NewLife.Remoting](https://github.com/NewLifeX/NewLife.Remoting) | Framework unifié de communication à distance pour .NET : transporte RPC, diffusion en flux continu, transmission de commandes aux appareils et mises à jour automatiques via SRMP, HTTP et WebSocket. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Remoting?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Remoting) |
| [NewLife.Agent](https://github.com/NewLifeX/NewLife.Agent) | Framework de services multiplateforme pour applications .NET de longue durée : installe un programme comme service système et gère de manière unifiée son démarrage, son arrêt, sa supervision, son redémarrage et sa récupération automatique. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Agent?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Agent) |
| [NewLife.Templates](https://github.com/NewLifeX/NewLife.Zero) | Collection de modèles dotnet new pour les projets NewLife : couvre les back-offices d'administration, WebApi, la couche de données, les tâches en arrière-plan, les démons système et les services réseau. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Templates?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Templates) |
| **Stockage de données et messagerie** | | |
| [NewLife.Redis](https://github.com/NewLifeX/NewLife.Redis) | Client Redis .NET hautes performances : latence de l'ordre de la microseconde, pool de connexions et files de messages intégrés ; compatible avec les services Redis d'Alibaba Cloud, de Tencent Cloud et de Huawei Cloud. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Redis?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Redis) |
| [NewLife.RocketMQ](https://github.com/NewLifeX/NewLife.RocketMQ) | Client RocketMQ .NET entièrement managé : prend en charge les protocoles Remoting et gRPC, sans aucune dépendance tierce, et est compatible avec Apache RocketMQ ainsi qu'avec plusieurs services de messagerie cloud. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.RocketMQ?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.RocketMQ) |
| [NewLife.MQTT](https://github.com/NewLifeX/NewLife.MQTT) | Implémentation du protocole MQTT sans dépendance tierce : le même paquet fournit client et broker, couvre les versions 3.1 à 5.0 et intègre clustering, pontage et moteur de règles. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MQTT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MQTT) |
| [NewLife.NovaDb](https://github.com/NewLifeX/NewLife.NovaDb) | Base de données hybride en C# pur : fonctionne en mode embarqué ou en réseau ; un même moteur réunit données relationnelles, séries temporelles, files de messages et stockage clé-valeur, et la copie du dossier suffit pour la sauvegarde et la migration. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.NovaDb?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.NovaDb) |
| [NewLife.MySql](https://github.com/NewLifeX/NewLife.MySql) | Pilote ADO.NET MySQL en C# pur et sans dépendance tierce : les écritures groupées en pipeline et l'asynchronisme de bout en bout améliorent le débit ; compatible avec XCode et EF. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MySql?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MySql) |
| [NewLife.TDengine](https://github.com/NewLifeX/NewLife.TDengine) | Pilote ADO.NET TDengine en C# pur : choisit automatiquement REST, WebSocket ou RPC natif selon l'adresse ; les deux premiers ne nécessitent aucune bibliothèque native locale. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.TDengine?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.TDengine) |
| [NewLife.Presto](https://github.com/NewLifeX/NewLife.Presto) | Pilote ADO.NET en C# pur et sans dépendance tierce : un seul paquet compatible avec PrestoDB et Trino, adapté en priorité à XCode et prenant en charge EF Core/EF6 en lecture seule. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Presto?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Presto) |
| **Web et systèmes distribués** | | |
| [NewLife.Cube](https://github.com/NewLifeX/NewLife.Cube) | Infrastructure de développement rapide de back-offices pour .NET : il suffit de définir une entité pour obtenir un back-office doté de permissions utilisateurs et d'une API standard, avec SSO, serveur OAuth et gestion multi-locataires intégrés. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube) |
| [NewLife.Cube.Vue](https://github.com/NewLifeX/NewLife.Cube/tree/master/NewLife.Cube.Vue) | Habillage front-end Vue 3 + Element Plus pour Cube : une fois les contrôleurs et les métadonnées de champs définis côté backend, les pages CRUD sont directement utilisables ; prend en charge les surcharges locales et l'assemblage en micro-frontends. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.Vue?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.Vue) |
| [NewLife.Cube.React](https://github.com/NewLifeX/NewLife.Cube.React) | Habillage front-end React 19 + Ant Design 6 pour Cube : génère listes et formulaires à partir des métadonnées de champs du backend ; associé à NewLife.Cube, il suffit d'ajouter les paquets pour obtenir un back-office complet. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.React?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.React) |
| [Stardust](https://github.com/NewLifeX/Stardust) | Réunit en une seule plateforme l'enregistrement et la découverte de services, la configuration, la supervision, la publication et la passerelle pour applications distribuées ; deux lignes de code dans l'application et un agent installé sur chaque nœud suffisent pour l'intégrer. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Stardust?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Stardust) |
| [AntJob](https://github.com/NewLifeX/AntJob) | Plateforme de planification de tâches distribuées et de calcul de données en temps réel, 100 % .NET : découpe les tâches volumineuses en partitions parallèles et réessaie automatiquement en cas d'échec ; côté métier, il suffit d'écrire un seul Handler. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AntJob?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AntJob) |
| **IA, interfaces et vision** | | |
| [NewLife.AI](https://github.com/NewLifeX/NewLife.AI) | Bibliothèque de base d'IA open source pour .NET : l'interface unifiée IChatClient connecte 47 fournisseurs de modèles et fournit appels de fonctions, MCP, multimodalité et capacités multi-agents. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AI) |
| [ChatAI](https://github.com/NewLifeX/NewLife.AI/tree/master/NewLife.ChatAI) | Système de chat Web standard open source et passerelle d'IA basés sur NewLife.AI : ils gèrent les dialogues multi-modèles ainsi que les compétences et la consommation, et peuvent être déployés de façon autonome ou intégrés à ASP.NET Core. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ChatAI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ChatAI) |
| [NewLife.Imaging](https://github.com/NewLifeX/NewLife.Imaging) | Bibliothèque fondamentale d'imagerie .NET entièrement managée : encodage et décodage de nombreux formats, traitement des pixels et rendu 2D sans composants graphiques système ; prend en charge NativeAOT. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Imaging?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Imaging) |
| [NewLife.UI](https://github.com/NewLifeX/NewLife.UI) | Framework d'interface multiplateforme pour les HMI industriels, les tableaux de bord de supervision et la bureautique souveraine : entièrement managé, il fournit un arbre d'interface, la disposition, les styles et le routage des entrées, en privilégiant les ponts natifs et en se rabattant sur son propre rendu. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UI) |
| [NewLife.Vision](https://github.com/NewLifeX/NewLife.Vision) | Bibliothèque de compréhension visuelle pour .NET : convertit les pixels en résultats de texte, de codes-barres, d'objets et de visages, consultables et exploitables pour la décision, avec des moteurs de reconnaissance interchangeables. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Vision?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Vision) |
| [NewLife.ML](https://github.com/NewLifeX/NewLife.ML) | Bibliothèque d'apprentissage automatique pour .NET dédiée aux données tabulaires et aux flux : transforme une table métier en modèle déployable en quatre étapes (extraction, entraînement, sauvegarde et prédiction) et réutilise des modèles entraînés ailleurs grâce à ONNX. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ML?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ML) |
| **Industrie et IoT** | | |
| [NewLife.IoT](https://github.com/NewLifeX/NewLife.IoT) | Bibliothèque standard pour l'IoT : définit des interfaces de pilotes, un modèle d'appareils et des contrats de transport unifiés, découple les plateformes IoT des pilotes matériels et fournit des pilotes génériques pour le port série, TCP, HTTP, etc. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IoT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IoT) |
| [NewLife.Modbus](https://github.com/NewLifeX/NewLife.Modbus) | Bibliothèque du protocole Modbus pour les environnements industriels : rôles maître et esclave, 19 codes de fonction et transports TCP/UDP/RTU/ASCII pris en charge, avec fusion des adresses contiguës pour des acquisitions par lots. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Modbus?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Modbus) |
| [NewLife.Siemens](https://github.com/NewLifeX/NewLife.Siemens) | Bibliothèque du protocole Siemens S7 : accès entièrement managé aux séries S7-200 à S7-1500, lecture et écriture des blocs DB et des zones d'entrées/sorties, simulateur d'automate programmable (PLC) intégré et utilisation possible comme pilote IoT standard. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Siemens?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Siemens) |
| [NewLife.Omron](https://github.com/NewLifeX/NewLife.Omron) | Bibliothèque de protocoles pour les automates programmables Omron : FINS/TCP, FINS/UDP et HostLink couvrent les modèles Ethernet et série ; lecture et écriture des zones mémoire et supervision des équipements sans aucune dépendance tierce. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Omron?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Omron) |
| [NewLife.Melsec](https://github.com/NewLifeX/NewLife.Melsec) | Bibliothèque de communication pour les automates programmables Mitsubishi : FxLinks en série et trames Ethernet MC et SLMP couvrent les séries FX, Q, iQ-R, etc. ; entièrement managée et sans dépendance à une bibliothèque à licence commerciale. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Melsec?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Melsec) |
| [NewLife.Schneider](https://github.com/NewLifeX/NewLife.Schneider) | Pilote de communication pour automates programmables Schneider : s'appuie sur Modbus TCP pour interpréter les adresses natives %MW, %M, %I, %QW, etc. ; la lecture et l'écriture par tags ainsi que la conversion automatique des types masquent les détails du protocole. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Schneider?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Schneider) |
| [NewLife.OPC](https://github.com/NewLifeX/NewLife.OPC) | Pilotes pour les protocoles OPC UA et OPC DA : unifient les deux types de serveurs OPC derrière une interface de lecture et d'écriture de points IoT, avec un code de qualité et un horodatage dans les résultats ; destinés au contrôle des procédés et à la collecte dans l'industrie manufacturière. | [![OPC UA](https://img.shields.io/nuget/dt/NewLife.OpcUa?style=flat-square&logo=nuget&label=OPC%20UA)](https://www.nuget.org/packages/NewLife.OpcUa) [![OPC DA](https://img.shields.io/nuget/dt/NewLife.OpcDa?style=flat-square&logo=nuget&label=OPC%20DA)](https://www.nuget.org/packages/NewLife.OpcDa) |
| [NewLife.BACnet](https://github.com/NewLifeX/NewLife.BACnet) | Pile de protocoles BACnet/IP pour l'automatisation des bâtiments : implémentation entièrement managée de la découverte d'équipements, de la lecture et de l'écriture de propriétés, de l'abonnement aux changements de valeur (COV) et du traitement des alarmes ; rôles client et serveur disponibles, utilisable comme pilote de plateforme IoT. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.BACnet?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.BACnet) |
| [NewLife.LoRa](https://github.com/NewLifeX/NewLife.LoRa) | Pile LoRaWAN complète, du serveur réseau au serveur applicatif : implémentée en C# pur, elle se connecte aux passerelles Semtech et assure l'activation OTAA/ABP, l'ordonnancement descendant de classe A/C et la persistance des données. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.LoRa?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.LoRa) |
| [ZeroIoT](https://github.com/NewLifeX/ZeroIoT) | Plateforme IoT légère et passerelle de périphérie : collecte les données des équipements côté sud via les pilotes NewLife.IoT, les remonte et envoie les commandes côté nord via HTTP/MQTT ; peut servir de base à une plateforme personnalisée. | — |
| **Télématique embarquée** | | |
| [NewLife.JT808](https://github.com/NewLifeX/NewLife.JT808) | Chaîne complète de localisation et de supervision de véhicules JT/T 808 : couvre les trois versions 2011/2013/2019 du protocole et plus de 70 corps de messages, avec passerelle TCP, administration Web et services de consommation des messages. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT808?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT808) |
| [NewLife.JT809](https://github.com/NewLifeX/NewLife.JT809) | Protocole d'interconnexion des plateformes JT/T 809 : fournit les rôles client et serveur pour les plateformes de supervision des transports de niveaux supérieur et inférieur, avec chiffrement des liaisons et prise en charge des messages métier des versions 2011, 2013 et 2019. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT809?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT809) |
| [NewLife.JT1078](https://github.com/NewLifeX/NewLife.JT1078) | Protocole de vidéo embarquée JT/T 1078 : analyse les flux RTP et les réencapsule en FLV/fMP4 ; fournit l'accès TCP/UDP, la diffusion en direct via HTTP/WebSocket et la lecture des enregistrements vidéo. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT1078?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT1078) |
| **Composants métier** | | |
| [NewLife.Office](https://github.com/NewLifeX/NewLife.Office) | Bibliothèque open source de documents bureautiques pour .NET : lit et écrit de manière unifiée les formats Excel, Word, PPT, PDF, etc., sans aucune dépendance externe ; fournit à l'édition assistée par IA des instantanés de structure et des correctifs par points d'ancrage. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Office?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Office) |
| [NewLife.Audio](https://github.com/NewLifeX/NewLife.Audio) | Bibliothèque de traitement audio multiplateforme pour .NET : privilégie une implémentation entièrement managée pour l'encodage et le décodage, le DSP, le prétraitement vocal, ainsi que la lecture et l'écriture de conteneurs ; la chaîne de signal est librement composable. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Audio?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Audio) |
| [NewLife.Video](https://github.com/NewLifeX/NewLife.Video) | Bibliothèque vidéo .NET pour la surveillance IoT et la diffusion multimédia en temps réel : organise l'encodage et le décodage, les conteneurs et la diffusion de flux via une API au niveau des images ; couvre des scénarios vidéo comme ONVIF, GB/T 28181, etc. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Video?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Video) |
| [NewLife.Map](https://github.com/NewLifeX/NewLife.Map) | L'interface IMap unifie les services géographiques Baidu, AMap, Tencent, Tianditu, etc., avec conversion des coordonnées et disjoncteur multi-clés intégrés ; changer de fournisseur ne nécessite aucune modification du code métier. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Map?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Map) |
| [NewLife.IP](https://github.com/NewLifeX/NewLife.IP) | Base de localisation d'adresses IPv4 côté serveur : la recherche dichotomique hors ligne sur un fichier mappé en mémoire évite de charger toute la table ; recherche en ligne optionnelle avec cache et mise à jour automatique du fichier de données. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IP?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IP) |
| [NewLife.Holiday](https://github.com/NewLifeX/NewLife.Holiday) | Bibliothèque hors ligne des jours fériés chinois pour le suivi des présences, la planification des équipes et la facturation : intègre les congés et les jours de compensation des années écoulées, peut calculer les années futures et inclut le calendrier lunaire ainsi que les vingt-quatre termes solaires. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Holiday?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Holiday) |
| **Outils et produits** | | |
| [CrazyCoder](https://github.com/NewLifeX/XCoder) | Boîte à outils hors ligne multiplateforme pour les développeurs et les équipes d'exploitation : génération de code, débogage des réseaux et des équipements industriels, chiffrement et déchiffrement, expressions régulières et traitement de texte, entre autres. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCoder?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCoder) |
| [NewLife.UnitTest](https://github.com/NewLifeX/NewLife.UnitTest) | Bibliothèque de contrôle de l'ordre d'exécution des tests xUnit : permet de suivre l'ordre du code source ou de définir une priorité avec l'attribut TestOrder, afin que les tests qui dépendent les uns des autres s'exécutent dans l'ordre prévu. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UnitTest?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UnitTest) |
| [XProxy](https://github.com/NewLifeX/XProxy) | Hôte de serveurs proxy : héberge dans un seul processus la redirection de ports NAT ainsi que les proxies HTTP direct et inverse ; installable comme service système, avec rechargement à chaud de la configuration et prise en charge de NativeAOT. | — |
| [GitCandy](https://github.com/NewLifeX/GitCandy) | Plateforme Git auto-hébergée prête à l'emploi : dépôts publics et privés, permissions à deux niveaux (équipe et individu), navigation dans le code, revue Blame et audit des opérations intégrés. | — |
| [LuckyClover](https://github.com/NewLifeX/LuckyClover) | Programme d'installation du runtime .NET capable de démarrer depuis un hôte plus ancien : choisit automatiquement la version LTS ou STS adaptée au système et l'installe en mode silencieux, y compris sur les anciennes versions de Windows et sous Linux. | — |

> Les badges correspondent au paquet NuGet principal de chaque projet ; pour OPC, les deux paquets UA et DA sont affichés côte à côte. Les autres paquets de thèmes, d'extensions et satellites sont répertoriés sur leurs pages NuGet. Les autres composants absents du tableau (extensions Office, pilotes de protocoles, habillages, etc.) sont disponibles dans l'[organisation NewLifeX](https://github.com/NewLifeX) et sur [newlifex.com](https://newlifex.com).

## Équipe

<img src="https://newlifex.com/logo.png" width="48" align="right" alt="NewLife" />

NewLife a été fondée en 2002. Depuis plus de vingt ans, l'équipe se consacre à l'écosystème technologique .NET, à l'IoT et à l'IA, et pilote près d'une centaine de projets open source, dont 48 projets principaux recensés dans la carte de l'écosystème. Sa devise : « l'apprentissage ne connaît pas l'ancienneté ; celui qui maîtrise devient maître ».

Les projets open source couvrent l'énergie, la logistique et la livraison express, la santé, l'électronique automobile, le contrôle industriel, l'éducation, le commerce électronique transfrontalier, la gestion d'entreprise, l'Internet, le big data et l'informatique souveraine, entre autres secteurs. Ils fournissent à ces industries des solutions matérielles et logicielles intégrées.

Les composants open source cumulent <!--nuget-total:start-->6.97M<!--nuget-total:end--> téléchargements sur NuGet (ensemble de l'écosystème, chiffres arrêtés en 2026-12).

Site web : https://newlifex.com · Organisation open source : https://github.com/NewLifeX · NuGet : https://www.nuget.org/profiles/newlife

<details>
<summary>Compte officiel WeChat : 智能大石头 (scannez pour suivre)</summary>

![智能大石头](https://newlifex.com/stone.jpg)

</details>

## Licence

Ce projet est distribué sous licence [MIT](LICENSE).
