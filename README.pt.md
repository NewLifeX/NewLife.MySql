# NewLife.MySql — Driver MySQL de Alto Desempenho em C# Puro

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
🌐 [English](README.md) | [简体中文](README.zh-CN.md) | [繁體中文](README.zh-TW.md) | [Español](README.es.md) | [Deutsch](README.de.md) | [日本語](README.ja.md) | [Français](README.fr.md) | [Русский](README.ru.md) | [한국어](README.ko.md) | [العربية](README.ar.md)
<!-- lang:end -->

**NewLife.MySql** é um driver cliente MySQL em C# puro da equipe NewLife. Construído sobre as interfaces padrão do ADO.NET, implementa a camada de protocolo MySQL (Protocol Version 10) diretamente sobre TCP. Depende apenas de `NewLife.Core`, com **zero dependências de terceiros**, **async verdadeiramente de ponta a ponta** e **licença MIT** para uso comercial sem preocupações.

Sua **Execução em Lote com Pipeline** (Pipeline) reduz gravações em lote de 1.000 linhas de 2.473 ms para 70 ms em testes locais (35× em relação a uma linha de base linha por linha com autocommit); o ganho cresce com o tamanho do lote e a latência de rede, o que a torna adequada para operações massivas e cenários de substituição doméstica (信创).

---

## Objetivos de design

| Objetivo | Descrição |
|------|------|
| **Leve e minimalista** | Apenas CRUD padrão ADO.NET, transações, consultas parametrizadas, procedures armazenadas e operações em lote |
| **Alto desempenho** | Zero alocações extras de memória (`ArrayPool` / `OwnerPacket`), E/S assíncrona real, execução em lote com pipeline |
| **Stack doméstico (chinês) puro** | Código central totalmente autocontrolado, com licença MIT e sem obrigações de copyleft, adequado a ambientes 信创 |
| **Amigável a big data** | Conjuntos de parâmetros por dicionário / binding de array / pipeline / VALUES multilinha / DbBatch, cobrindo de dezenas de milhares a milhões de linhas |
| **Ampla compatibilidade** | `net45` ~ `net11` em todas as versões, MySQL 5.x ~ 9.0+, compatível com OceanBase / TiDB / Doris / Aurora / CloudSQL, e suporte a NativeAOT em `net8.0+` |

## Recursos principais

| Recurso | Descrição |
|------|------|
| Gerenciamento de conexões | MySQL 5.x / 8.0 / 9.0+, vários métodos de autenticação: `mysql_native_password` + `caching_sha2_password` + `authentication_webauthn` |
| Unix Socket | Suporta conexões locais por Unix Domain Socket, sem overhead de TCP |
| Protocolo de compressão | Suporta transporte comprimido com zlib (`UseCompression`) e zstd opcional via pacote `NewLife.MySql.Zstd` |
| Execução de consultas | `ExecuteReader` / `ExecuteScalar` / `ExecuteNonQuery`, interfaces ADO.NET completas |
| Consultas parametrizadas | Substituição de parâmetros no cliente com a sintaxe `@nome-do-parametro` e escape automático para evitar injeção |
| Prepared statements | `Prepare()` usa o protocolo binário `COM_STMT_PREPARE`, com uma opção global `UseServerPrepare` |
| Operações em lote | `ExecuteBatch` / `ExecuteArrayBatch` / pipeline / VALUES multilinha / DbBatch / `MySqlBulkCopy` |
| Execução com pipeline | `Pipeline=true` envia e recebe em lote com apenas uma ida e volta de rede; 35× em lotes de 1.000 linhas em testes locais, e o ganho cresce com o tamanho do lote e a latência |
| Transações | `BeginTransaction` / `Commit` / `Rollback`, quatro níveis de isolamento, rollback automático |
| Procedures armazenadas | `CommandType.StoredProcedure`, suporta parâmetros IN/OUT |
| SSL/TLS | `SslMode=Preferred/Required`, suporta TLS 1.2/1.3 |
| Pool de conexões | Habilitado por padrão, pool por string de conexão, tempo de vida e validação de ociosidade configuráveis, verificação de integridade e reciclagem automáticas |
| Métodos assíncronos | `async/await` em toda a cadeia: `OpenAsync` / `ExecuteReaderAsync` / `ReadAsync`, etc. |
| Consultas de schema | Metadados como Tables / Columns / Indexes / Databases, além de consultas estendidas de índices e chaves estrangeiras |
| DbDataSource | `MySqlDataSource` no estilo .NET 7+, com suporte a injeção de dependência |
| Rastreamento | Instrumentação `ActivitySource` integrada (nome da fonte `NewLife.MySql`), emitindo spans de Open / Execute / Commit / Rollback que seguem as convenções semânticas estáveis do OpenTelemetry, sem overhead quando não há assinantes |
| DbBatch | API de lote ADO.NET padrão do .NET 6+ |
| Dados espaciais | Tipos Geometry do MySQL, wrapper WKB `MySqlGeometry` |
| EF Core | Suportado pelo pacote separado `NewLife.MySql.EntityFrameworkCore` |
| Integração com XCode | Registro automático via `MySqlClientFactory`, integrando-se sem atrito ao ORM XCode |

---

## Destaques

### 🚀 Execução em Lote com Pipeline (Pipeline)

Um modo de pipeline inovador baseado no protocolo binário `COM_STMT_PREPARE + COM_STMT_EXECUTE`:

- **Fase 1**: monta e envia todos os pacotes EXECUTE em lote, com flush apenas do último pacote
- **Fase 2**: lê todas as respostas OK/Error em ordem, em lote, acumulando a contagem de linhas afetadas
- A pilha TCP agrupa pacotes pequenos (algoritmo de Nagle), então há apenas uma ida e volta de rede

**Dados medidos** (.NET 10 + MySQL 8.0.26 localhost, pipeline + transação vs linha de base linha por linha com autocommit):

| Cenário | Linha de base linha por linha | Pipeline(tx) | Ganho |
|------|------:|------:|------:|
| INSERT de 100 linhas | 244ms | 20ms | 12,2× |
| INSERT de 1.000 linhas | 2.473ms | 70ms | **35,3×** |

**Dados de desempenho dos três drivers** (operações em lote de 10.000 linhas):

| Operação | NewLife pipeline + binding de array (tx) | MySql.Data loop preparado (tx) | MySqlConnector loop preparado (tx) |
|------|------:|------:|------:|
| INSERT | 814ms | 1.089ms | 1.135ms |
| UPDATE | 856ms | 1.151ms | 1.196ms |
| DELETE | 816ms | 1.091ms | 1.126ms |

> Milhares de linhas já alcançam **35×** de ganho em LAN local; o ganho cresce com o tamanho do lote e a latência. MySql.Data e MySqlConnector não têm API equivalente de binding de array/pipeline; seus números usam um loop de comandos preparados dentro de uma transação. Os caminhos multi-instrução `MySqlBatch`/`AllowBatch` não fazem parte deste teste. Consulte o [Relatório de Testes de Desempenho](Doc/性能测试报告.md) para dados e metodologia.

### 📊 Caminho de leitura e trade-offs

**Desempenho de leitura** (10.000 linhas, ms, menor é melhor; NewLife usa `ReadTableAsync`/`ReadModelsAsync` integrados ao driver, enquanto os outros dois usam o mesmo helper `DbTable` da NewLife sobre seus leitores ADO.NET):

| Cenário | NewLife | MySql.Data | MySqlConnector | Observação |
|------|------:|------:|------:|------|
| Leitura em massa (BulkRead) | **6.61** | 9.11 | 6.98 | 5% menor que MySqlConnector, 27% menor que MySql.Data |
| Preenchimento de DbTable | **6.67** | 22.34 | 6.95 | 4% menor que MySqlConnector, 70% menor que MySql.Data |
| Mapeamento de entidades (ReadModels) | **6.72** | 24.38 | 10.01 | 33% menor que MySqlConnector, 72% menor que MySql.Data |
| Consulta pontual linha a linha | 1,181 | 1,374 | **1,141** | 3,5% maior que MySqlConnector, 14% menor que MySql.Data |

> MySqlConnector é um driver maduro e de alto desempenho, e uma excelente opção geral; estes números vêm de um único ambiente local e devem ser validados com seu próprio esquema e rede. Metodologia completa: [Relatório de Testes de Desempenho](Doc/性能测试报告.md).

**Como escolher**

| Se sua prioridade for... | Driver sugerido |
|------|------|
| DML em lote de grande volume, mapeamento de entidades integrado, alvos net45 ou adaptação a bancos nacionais | NewLife.MySql |
| A maior comunidade e ecossistema de ORM/ferramentas, com excelente desempenho geral | MySqlConnector |
| Suporte comercial e certificação oficial da Oracle | MySql.Data |

Os três drivers são adequados para produção. As diferenças de benchmark dependem de hardware, rede, esquema e carga de trabalho.

### 🔧 Seis opções de operações em lote

| Opção | API | Caso de uso |
|------|-----|---------|
| Conjuntos de parâmetros por dicionário | `ExecuteBatch` | Parâmetros dinâmicos fornecidos por uma coleção |
| Binding de array de valores | `ExecuteBatchValues` | Importação em massa (interno do `MySqlBulkCopy`), zero alocações de dicionário/objeto de parâmetro |
| Binding de array | `ExecuteArrayBatch` | DML de grande volume, estilo Oracle |
| Pipeline | `Pipeline=true` | Dezenas de milhares / centenas de milhares de linhas, entre data centers |
| VALUES multilinha | SQL concatenado | Lotes somente de INSERT |
| DbBatch (.NET 6+) | `CreateBatch` | Lotes mistos de instruções SQL diferentes |

### 🛡️ Zero dependências de terceiros

Depende apenas de `NewLife.Core` (também da equipe NewLife), com licença MIT e sem obrigações de copyleft, para uso comercial sem preocupações e adequado a ambientes 信创 e a cenários com auditorias de segurança rigorosas.

### ⚡ Otimizações extremas de desempenho

- `ArrayPool<T>` + `OwnerPacket` para zero alocações extras
- `Pool.StringBuilder` / `Pool.MemoryStream` totalmente reutilizados via pool
- `async/await` em toda a cadeia, sem o antipadrão `sync-over-async`
- Análise de protocolo enxuta que lê apenas os campos necessários

### 🌐 Ampla compatibilidade

- **Frameworks**: `net45` / `net461` / `netstandard2.0` / `netstandard2.1` / `net6.0` / `net8.0` / `net10.0` / `net11.0`
- **NativeAOT**: `net8.0+` suporta trimming e NativeAOT (`IsAotCompatible`, com um teste de fumaça `AotSmoke` e uma matriz de CI de RIDs + modos de trimming para proteção contra regressões; obrigatórios win-x64 / linux-x64 / linux-arm64; trimming partial/full e LoongArch linux-la64 estão em período de observação), consulte [Avaliação de Compatibilidade AOT](Doc/AOT兼容性评估.md)
- **MySQL**: 5.5 ~ 9.0+, `mysql_native_password` + `caching_sha2_password`
- **Bancos compatíveis**: OceanBase, TiDB, Doris (detecção automática), Aurora / CloudSQL (bancos em nuvem), MariaDB (básico)
- **Compilação condicional**: seleciona automaticamente a implementação ideal para cada framework

---

## Comparativo de recursos

Os três drivers são mantidos ativamente e adequados para produção. “—” significa que não há capacidade integrada equivalente, não que seja impossível. Os recursos foram verificados no código-fonte e na documentação de cada projeto (2026-11).

| Recurso | NewLife.MySql | MySqlConnector | MySql.Data (Oracle) |
|------|:---:|:---:|:---:|
| **Manutenção / comunidade** | Equipe NewLife, ecossistema focado | Comunidade open source, ampla adoção | Oracle, suporte comercial |
| **Licença** | **MIT** | MIT | GPLv2 + exceção FOSS, ou licença comercial |
| **Dependências do pacote** | **1** (NewLife.Core) | 1~4 (varia por alvo) | 5~6 |
| **Frameworks alvo** | net45~net11 | net462~net11 | net462~net11 |
| **E/S assíncrona real** | ✅ | ✅ | ✅ (8.0.33+) |
| **Lote preparado em pipeline** | ✅ `Pipeline` + binding de array | — (`MySqlBatch` concatena comandos) | — (`AllowBatch` multi-instrução) |
| **Lote com conjuntos de parâmetros por dicionário** | ✅ | — | — |
| **Lote com binding de array** | ✅ | — | — |
| **DbBatch (.NET 6+)** | ✅ | ✅ | — |
| **DbDataSource (.NET 7+)** | ✅ | ✅ | — |
| **DataAdapter** | ✅ | ✅ (somente síncrono) | ✅ |
| **Importação em massa** | ✅ MySqlBulkCopy | ✅ MySqlBulkCopy | ✅ MySqlBulkLoader |
| **Autenticação WebAuthn** | ✅ | — | ✅ |
| **Unix Socket** | ✅ | ✅ | ✅ |
| **Compressão** | ✅ zlib + zstd opcional | ✅ zlib; zstd no .NET 11 | ✅ zlib |
| **Rastreamento OpenTelemetry** | ✅ integrado | ✅ integrado | ✅ pacote separado (8.1+) |
| **EF Core / EF6** | ✅ ambos, desenvolvimento próprio | ✅ EF Core via Pomelo | ✅ oficial |
| **NativeAOT (net8.0+)** | ✅ | ✅ | — |
| **Integração com o ORM XCode** | ✅ | — | — |
| **Detecção automática de bancos nacionais (OceanBase/TiDB/Doris)** | ✅ | — (utilizável como compatível com MySQL) | — (utilizável como compatível com MySQL) |

> As contagens de dependências vêm dos metadados do NuGet (2026-11). Menos dependências facilitam a auditoria de segurança; mais dependências podem trazer recursos adicionais. Para a análise completa de recursos e arquitetura, consulte [Arquitetura](Doc/架构设计.md) e [Análise competitiva](Doc/竞品分析报告.md).

---

## Instalação

```shell
dotnet add package NewLife.MySql
```

```xml
<PackageReference Include="NewLife.MySql" Version="1.0.*" />
```

Para compactação zstd, instale também o pacote opcional e selecione o algoritmo:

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

## Início rápido

### String de conexão

```
Server=localhost;Port=3306;Database=mydb;User Id=root;******;
```

| Parâmetro | Aliases | Padrão | Descrição |
|------|------|--------|------|
| Server | DataSource, Data Source | - | Endereço do servidor |
| Port | - | 3306 | Número da porta |
| Database | - | - | Nome do banco de dados |
| UserID | Uid, User Id, User | - | Nome de usuário |
| Password | Pass, Pwd | - | Senha |
| ConnectionTimeout | Connection Timeout | 15 | Timeout de conexão (segundos) |
| CommandTimeout | Default Command Timeout | 30 | Timeout de comando (segundos) |
| SslMode | Ssl Mode | Preferred | Modo SSL (None/Preferred/Required/VerifyCA/VerifyFull/VerifyIdentity) |
| UseServerPrepare | Use Server Prepare | false | Chave global de prepare no servidor |
| Pipeline | Pipelining | false | Chave de execução com pipeline |

### Abrindo uma conexão

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=mydb;User Id=root;******;");
conn.Open();
// The connection is closed automatically and returned to the pool when the using scope ends
```

### Consultando um conjunto de resultados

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

### Consultando um escalar

```csharp
using var cmd = new MySqlCommand(conn, "SELECT COUNT(*) FROM users");
var count = cmd.ExecuteScalar();
```

### Executando DML

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES('Tom', 25)");
var affectedRows = cmd.ExecuteNonQuery();

// Shortcut
var rows = conn.ExecuteNonQuery("DELETE FROM logs WHERE created < '2024-01-01'");
```

---

## Consultas parametrizadas

Use a sintaxe `@nome-do-parametro` para vincular parâmetros; os valores são escapados automaticamente para evitar injeção:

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

**Tipos de parâmetro suportados**:

| Tipo .NET | Exemplo de literal SQL |
|-----------|---------------|
| `String` | `'hello'` (caracteres especiais escapados automaticamente) |
| `Int32` / `Int64` e outros tipos numéricos | `42` |
| `Boolean` | `1` ou `0` |
| `DateTime` | `'2025-07-01 12:30:00'` |
| `Byte[]` | `X'CAFE'` |
| `MySqlGeometry` | Dados de geometria em formato WKB |
| `Guid` | `'01234567-89ab-cdef-...'` |
| `Enum` | Convertido em número |
| `null` / `DBNull.Value` | `NULL` |

---

## Transações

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

Quatro níveis de isolamento são suportados: `ReadUncommitted` / `ReadCommitted` / `RepeatableRead` (padrão) / `Serializable`

```csharp
using var tr = conn.BeginTransaction(IsolationLevel.ReadCommitted);
```

Se uma transação for descartada sem commit nem rollback, ela sofre rollback automaticamente.

---

## Procedures armazenadas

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

## Prepared statements

Use `Prepare()` para compilar o SQL no servidor; as execuções seguintes usam o protocolo binário:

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

Você também pode habilitá-lo globalmente pela string de conexão, para que toda consulta parametrizada use o protocolo binário automaticamente:

```
UseServerPrepare=true;
```

---

## Operações em lote

### Opção A: Conjuntos de parâmetros por dicionário

Executa o mesmo SQL com vários conjuntos de parâmetros vinculados; o prepare é feito internamente e de forma automática:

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

### Opção B: Binding de array (estilo Oracle)

Defina valores de parâmetros como arrays e informe a contagem de execução:

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES(@name, @age)");
cmd.Parameters.AddWithValue("name", new[] { "Alice", "Bob", "Charlie" });
cmd.Parameters.AddWithValue("age", new[] { 25, 30, 22 });

var totalAffected = cmd.ExecuteArrayBatch(3);
// or await cmd.ExecuteArrayBatchAsync(3);
```

### Opção C: Execução com pipeline

Habilite `Pipeline=true` na string de conexão para enviar em lote e receber em lote com apenas uma ida e volta de rede:

```csharp
var connStr = "Server=localhost;Database=mydb;User Id=root;******;Pipeline=true;";
using var conn = new MySqlConnection(connStr);
conn.Open();

using var cmd = new MySqlCommand(conn, "UPDATE users SET age=@age WHERE name=@name");
cmd.Parameters.AddWithValue("age", agesArray);    // Int32[10000]
cmd.Parameters.AddWithValue("name", namesArray);   // String[10000]
var totalAffected = cmd.ExecuteArrayBatch(10000);
```

O pipeline funciona para INSERT / UPDATE / DELETE e pode ser combinado com conjuntos de parâmetros por dicionário ou binding de array. Quanto maior a latência de rede (por exemplo, entre data centers), maior o benefício.

### Opção D: VALUES multilinha

```csharp
var sql = "INSERT INTO users(name, age) VALUES('Alice', 25), ('Bob', 30), ('Charlie', 22)";
conn.ExecuteNonQuery(sql);
```

### Opção E: API DbBatch (.NET 6+)

```csharp
var batch = conn.CreateBatch();
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X1', 10)"));
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X2', 20)"));
batch.BatchCommands.Add(new MySqlBatchCommand("UPDATE users SET age = age + 1 WHERE name = 'X1'"));

using var reader = batch.ExecuteReader();
```

---

## Suporte a EF Core

O pacote `NewLife.MySql.EntityFrameworkCore` fornece um provedor de banco de dados EF Core com suporte a .NET 6 / .NET 8 / .NET 10 / .NET 11.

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

**Recursos suportados**:

| Recurso | Descrição |
|------|------|
| Mapeamento de tipos | Int / Long / String / DateTime / Decimal / Guid / Boolean / Byte[] |
| Tradução de consultas | LINQ → sintaxe MySQL (backticks, LIMIT/OFFSET) |
| Tradução de métodos | Contains / StartsWith / EndsWith / ToUpper / ToLower / Trim / Replace / Substring / Length |
| Tradução de membros | DateTime.Year / Month / Day / Hour / Minute / Second |
| Suporte a migrações | CreateTable / AlterColumn / AddColumn / DropColumn / RenameTable / CreateIndex / DropIndex |
| Estratégia de geração de valores | Chaves primárias de identidade AUTO_INCREMENT |

---

## Conexões criptografadas SSL/TLS

```csharp
// Encrypt if the server supports it, otherwise use plaintext
var connStr = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Preferred;";

// Require encryption; throw if the server does not support it
var connStr2 = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Required;";
```

| SslMode | Comportamento |
|---------|------|
| `None` / `Disabled` | Não usar SSL |
| `Preferred` | Preferir criptografia, recorrendo a texto simples se não houver suporte (padrão) |
| `Required` | Forçar criptografia |
| `VerifyCA` / `VerifyFull` / `VerifyIdentity` | Verifica a cadeia de certificados e o nome do host; lança exceção se não corresponderem |

---

## Consultas de informações de schema

```csharp
var databases = conn.GetSchema("Databases");  // Database list
var tables = conn.GetSchema("Tables");         // Table list
var columns = conn.GetSchema("Columns");       // Column information
var indexes = conn.GetSchema("Indexes");       // Index information
```

---

## Métodos assíncronos

Todas as operações principais têm versões assíncronas:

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

## Rastreamento (OpenTelemetry)

O driver tem instrumentação `ActivitySource` integrada (nome da fonte `NewLife.MySql`), emitindo quatro tipos de spans: `Open` (conexão), `Execute` (comando, cobrindo o ciclo de vida do reader), `Commit` / `Rollback` (transações). Os atributos seguem as convenções semânticas estáveis de banco de dados do OpenTelemetry (`db.system.name` / `db.query.text` / `server.address` / `error.type`, etc.). O SDK do OpenTelemetry é fornecido pelo consumidor; o driver não adiciona dependências:

```csharp
using var tracerProvider = Sdk.CreateTracerProviderBuilder()
    .AddSource("NewLife.MySql")
    .AddOtlpExporter()
    .Build();
```

- **Escopo**: `net6.0` e superiores; em versões inferiores e sem assinantes é um no-op sem overhead
- **Aviso de privacidade**: `db.query.text` registra o texto do comando; prefira consultas parametrizadas para que literais não entrem na telemetria

---

## Pool de conexões

O pool de conexões é habilitado por padrão, sem necessidade de configuração adicional. Cada string de conexão única mapeia para o seu próprio pool independente.

- As conexões são obtidas do pool automaticamente ao abrir
- As conexões são devolvidas automaticamente ao fechar (a conexão TCP não é descartada)
- Conexões inválidas são removidas automaticamente
- Novas conexões são criadas sob demanda
- **Reconexão automática após queda de rede**: tenta novamente de forma automática ao detectar uma conexão perdida, melhorando a estabilidade em cenários de longa duração

### Parâmetros do pool de conexões

| Parâmetro | Padrão | Descrição |
|------|--------|------|
| MinPoolSize | 0 | Número mínimo de conexões |
| MaxPoolSize | 100 | Número máximo de conexões |
| ConnectionLifeTime | 0 | Tempo de vida da conexão (segundos); 0 significa que nunca expira |
| ConnectionIdleTime | 300 | Timeout de ociosidade (segundos); as conexões são recuperadas após esse período |
| ValidationInterval | 30 | Intervalo de validação de ociosidade (segundos) |
| PoolExpireTime | 600 | Expiração por ociosidade do pool inteiro (segundos); `0` desativa a limpeza |

```csharp
var connStr = "Server=localhost;Database=mydb;...;MinPoolSize=5;MaxPoolSize=50;ConnectionLifeTime=3600;";
```

---

## Integração com o ORM XCode

Registrado automaticamente como o driver MySQL do XCode por meio de `MySqlClientFactory`:

```csharp
using XCode.DataAccessLayer;

DAL.AddConnStr("mysql", "Server=localhost;Database=mydb;User Id=root;******;", null, "MySql");

var dal = DAL.Create("mysql");
var tables = dal.Tables;
```

---

## Troca de banco de dados

### ChangeDatabase (recomendado)

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=db1;...");
conn.Open();
conn.ChangeDatabase("db2"); // Internally Close + Reopen
```

> ⚠️ A troca no meio de uma transação não é suportada (a transação é perdida); crie uma conexão independente para cada banco de dados.

### SqlClient.SetDatabaseAsync (API de baixo nível)

```csharp
await conn.Client.SetDatabaseAsync("information_schema"); // COM_INIT_DB
```

Não fecha a conexão; apenas troca o banco de dados atual no lado do servidor, adequado a cenários de consulta temporária.

---

## Suporte a OceanBase / TiDB

O driver detecta o tipo de banco de dados automaticamente a partir da string de versão no pacote de handshake; o método de conexão é exatamente o mesmo do MySQL:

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

SQL básico, transações, consultas parametrizadas e operações em lote são todos compatíveis.

---

## Frameworks alvo

| Framework | Descrição |
|------|------|
| `net45` / `net461` | .NET Framework, compatível com projetos legados |
| `netstandard2.0` / `netstandard2.1` | Compatibilidade multiplataforma, suporta Dispose assíncrono |
| `net6.0` | Suporta adicionalmente a API DbBatch |
| `net10.0` / `net11.0` | .NET mais recente, desempenho ideal |

---

## Implantação NativeAOT

Com os frameworks alvo `net8.0+`, o driver passou por validação real de publicação NativeAOT (medições locais e CI em win-x64 e linux-x64; todos os 27 cenários de fumaça passaram com 0 avisos do ILC, e o caminho de mapeamento de entidades é executado com `IsDynamicCodeSupported=False`). Publicar binários nativos **não exige nenhum patch no lado do chamador**; o CI protege continuamente contra regressões em uma matriz de RIDs (win-x64 / linux-x64 / linux-arm64 / win-arm64 / osx-x64 / osx-arm64 / musl, além de um teste de fumaça em emulação QEMU para LoongArch linux-la64) e nos modos de trimming (`TrimMode=partial` e `full`; período de observação para os dois últimos grupos):

```xml
<PropertyGroup>
  <PublishAot>true</PublishAot>
</PropertyGroup>
```

```powershell
dotnet publish -c Release -r linux-x64
```

| Item | Conteúdo |
|------|------|
| Escopo | `net8.0+`; `net6.0` requer uma chave experimental, e frameworks anteriores não são suportados |
| Capacidades verificadas | Conexão/autenticação (incluindo os atributos de conexão do handshake), consultas síncronas e assíncronas, prepare no servidor, lote (dicionário/array/array de valores/pipeline), transações, procedures armazenadas, metadados de Schema, DbDataSource, DataAdapter, MySqlBulkCopy, protocolo de compressão, assinatura de binlog, rastreamento |
| Observações | A família Fill/FillSchema/Update do `MySqlDataAdapter` carrega anotações `RequiresUnreferencedCode` (igual ao `DbDataAdapter`); aplicações com trimming declaram a responsabilidade de preservação no ponto de chamada, conforme a semântica do System.Data. O mapeamento de entidades (`ReadModelsAsync<T>`) ramifica em tempo de execução: `Expression.Compile` no JIT, reflexão em builds NativeAOT/com trimming — nenhum dos dois caminhos precisa do interpretador |
| Modos de trimming | Além do NativeAOT com trimming completo, `PublishTrimmed=true` com o `TrimMode=partial` padrão do .NET 8 é verificado (sem avisos de IL, teste de fumaça aprovado); consulte o job `native-smoke-trim` do CI |
| Móvel | iOS exige AOT e as publicações na loja Android usam trimming por padrão; o exemplo `MobileSmoke` pode ser executado com `-p:MobileSmokeLinkMode=SdkOnly` para exercitar o trimming real do linker |
| Avaliação detalhada | [Avaliação de Compatibilidade AOT](Doc/AOT兼容性评估.md) |

---

## Observações

1. **Versão do MySQL**: 5.x e superiores suportadas, 8.0+ recomendada
2. **Codificação de caracteres**: UTF-8 por padrão
3. **ChangeDatabase**: implementado via Close/Reopen; a troca no meio de uma transação não é suportada, então use uma conexão independente
4. **Execução com pipeline**: apenas para operações DML em lote, não para consultas SELECT

---

## Documentação relacionada

| Documento | Descrição |
|------|------|
| [Requisitos](Doc/需求文档.md) | Visão, objetivos principais, direções funcionais |
| [Lista de recursos](Doc/功能清单.md) | Acompanhamento tridimensional do estado de implementação/testes/comentários |
| [Arquitetura](Doc/架构设计.md) | Visão geral da arquitetura, implementação do protocolo, escolhas tecnológicas, decisões de design, comparativo de drivers |
| [Relatório de Testes de Desempenho](Doc/性能测试报告.md) | Dados detalhados de benchmark para gravações em lote e caminhos de leitura |
| [Análise competitiva](Doc/竞品分析报告.md) | Comparação de recursos, posicionamento, pontos fortes e lacunas |
| [Registro de alterações (中文)](Doc/ChangeLog.md) | Registro de versões em chinês |
| [Registro de alterações (EN)](Doc/ChangeLog.en.md) | Registro de versões em inglês |
| [README em chinês simplificado](README.zh-CN.md) | Documentação em chinês, mantida no mesmo lote desta versão em inglês |
| [Guia de migração: MySql.Data → NL](Doc/迁移指南_MySqlData.md) | Passos e observações para migrar do driver oficial da Oracle |
| [Guia de migração: MySqlConnector → NL](Doc/迁移指南_MySqlConnector.md) | Passos e observações para migrar do principal driver da comunidade |

## Mapa do ecossistema

O ecossistema NewLife organiza-se em camadas por dependências, com versões e lançamentos independentes para cada projeto. O mapa seguinte é idêntico, palavra por palavra, em todos os repositórios NewLife; cada projeto apresenta ligações para o seu repositório de código e para o pacote NuGet correspondente.

| Projeto | O que faz | Transferências |
| --- | --- | --- |
| **Base fundamental** | | |
| [NewLife.Core](https://github.com/NewLifeX/X) | A biblioteca central do ecossistema NewLife: reúne, de forma unificada, registo de eventos, configuração, cache, rede, serialização, agendamento e rastreio APM, com elevado desempenho e baixa alocação. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Core?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Core) |
| [NewLife.XCode](https://github.com/NewLifeX/NewLife.XCode) | Middleware de dados .NET de elevado desempenho: usa cache multinível, fragmentação automática de tabelas e bases de dados e consultas fortemente tipadas para suportar tabelas individuais de dezenas de mil milhões de linhas, com compatibilidade com dezenas de motores de bases de dados. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCode?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCode) |
| [NewLife.Net](https://github.com/NewLifeX/NewLife.Net) | Biblioteca de comunicações de rede .NET de elevado desempenho, com suporte para TCP/UDP e SRMP; medições numa única máquina registam 1,77 milhões de pps e 4 milhões de ligações persistentes. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Net?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Net) |
| [NewLife.Remoting](https://github.com/NewLifeX/NewLife.Remoting) | Framework unificado de comunicação remota para .NET: suporta RPC, envio de dados em fluxo, envio de comandos para dispositivos e atualizações automáticas através de SRMP, HTTP e WebSocket. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Remoting?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Remoting) |
| [NewLife.Agent](https://github.com/NewLifeX/NewLife.Agent) | Framework de serviços multiplataforma para aplicações .NET de longa duração: instala o programa como serviço do sistema e gere de forma unificada o arranque, a paragem, a monitorização, o reinício e a autorrecuperação. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Agent?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Agent) |
| [NewLife.Templates](https://github.com/NewLifeX/NewLife.Zero) | Conjunto de modelos `dotnet new` para projetos NewLife: abrange painéis de administração, WebApi, camada de dados, tarefas em segundo plano, daemons do sistema e serviços de rede. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Templates?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Templates) |
| **Armazenamento de dados e mensagens** | | |
| [NewLife.Redis](https://github.com/NewLifeX/NewLife.Redis) | Cliente Redis para .NET de elevado desempenho: latência na ordem dos microssegundos, pool de ligações e filas de mensagens integrados, com adaptação ao Redis da Alibaba Cloud, Tencent Cloud e Huawei Cloud. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Redis?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Redis) |
| [NewLife.RocketMQ](https://github.com/NewLifeX/NewLife.RocketMQ) | Cliente RocketMQ .NET totalmente gerido: suporta Remoting e gRPC, não tem dependências de terceiros e é compatível com o Apache RocketMQ e com vários serviços de filas de mensagens na nuvem. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.RocketMQ?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.RocketMQ) |
| [NewLife.MQTT](https://github.com/NewLifeX/NewLife.MQTT) | Implementação do protocolo MQTT sem dependências de terceiros: o mesmo pacote fornece cliente e broker, abrange as versões 3.1 a 5.0 e inclui clusters, bridge e motor de regras. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MQTT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MQTT) |
| [NewLife.NovaDb](https://github.com/NewLifeX/NewLife.NovaDb) | Base de dados híbrida em C# puro: funciona em modo incorporado ou em rede e combina num único motor armazenamento relacional, séries temporais, filas de mensagens e chave-valor; basta copiar a pasta para criar cópias de segurança e migrar. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.NovaDb?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.NovaDb) |
| [NewLife.MySql](https://github.com/NewLifeX/NewLife.MySql) | Driver ADO.NET MySQL em C# puro, sem dependências de terceiros: melhora o débito com escritas em lote canalizadas e assincronismo de ponta a ponta, e suporta XCode e EF. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MySql?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MySql) |
| [NewLife.TDengine](https://github.com/NewLifeX/NewLife.TDengine) | Driver ADO.NET TDengine em C# puro: seleciona automaticamente REST, WebSocket ou RPC nativo conforme o endereço; os dois primeiros dispensam bibliotecas dinâmicas locais. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.TDengine?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.TDengine) |
| [NewLife.Presto](https://github.com/NewLifeX/NewLife.Presto) | Driver ADO.NET em C# puro e sem dependências de terceiros: um único pacote é compatível com PrestoDB e Trino, dá prioridade à adaptação ao XCode e suporta EF Core/EF6 em modo apenas de leitura. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Presto?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Presto) |
| **Web e distribuído** | | |
| [NewLife.Cube](https://github.com/NewLifeX/NewLife.Cube) | Infraestrutura de desenvolvimento rápido de back office para .NET: ao definir uma entidade, obtém-se um painel de administração com permissões de utilizador e API normalizada, com SSO, servidor OAuth e suporte multi-inquilino integrados. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube) |
| [NewLife.Cube.Vue](https://github.com/NewLifeX/NewLife.Cube/tree/master/NewLife.Cube.Vue) | Tema de front-end Vue 3 + Element Plus para o Cube: depois de definir os controladores e os metadados dos campos no back end, obtêm-se páginas CRUD prontas a usar, com suporte para sobreposições parciais e montagem em micro frontends. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.Vue?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.Vue) |
| [NewLife.Cube.React](https://github.com/NewLifeX/NewLife.Cube.React) | Tema de front-end React 19 + Ant Design 6 para o Cube: gera listas e formulários a partir dos metadados dos campos do back end; em conjunto com o NewLife.Cube, basta referenciar o pacote para obter um painel de administração completo. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.React?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.React) |
| [Stardust](https://github.com/NewLifeX/Stardust) | Plataforma única para registo e descoberta de serviços, configuração, monitorização, publicação e gateway de aplicações distribuídas: basta acrescentar duas linhas de código à aplicação e instalar um agente em cada nó para ficar integrada. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Stardust?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Stardust) |
| [AntJob](https://github.com/NewLifeX/AntJob) | Plataforma distribuída de agendamento de tarefas e processamento de dados em tempo real, totalmente em .NET: divide grandes tarefas em partições paralelas e repete automaticamente as tentativas falhadas; do lado do negócio, basta escrever um Handler. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AntJob?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AntJob) |
| **IA, interfaces e visão** | | |
| [NewLife.AI](https://github.com/NewLifeX/NewLife.AI) | Biblioteca de base de IA de código aberto para .NET: integra 47 fornecedores de serviços de modelos através da interface unificada IChatClient e oferece chamadas a funções, MCP, multimodalidade e capacidades multiagente. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AI) |
| [ChatAI](https://github.com/NewLifeX/NewLife.AI/tree/master/NewLife.ChatAI) | Conjunto de código aberto formado por um sistema padrão de conversação Web e um gateway de IA baseados no NewLife.AI: oferece conversas com vários modelos, gestão de competências e de consumo, e pode ser implementado de forma autónoma ou incorporado no ASP.NET Core. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ChatAI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ChatAI) |
| [NewLife.Imaging](https://github.com/NewLifeX/NewLife.Imaging) | Biblioteca de base de imagens para .NET, totalmente gerida: realiza codificação e descodificação de vários formatos, processamento de píxeis e renderização 2D sem necessidade de componentes gráficos do sistema, com suporte para NativeAOT. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Imaging?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Imaging) |
| [NewLife.UI](https://github.com/NewLifeX/NewLife.UI) | Framework de interface multiplataforma para HMI de controlo industrial, painéis de monitorização e aplicações de escritório assentes em tecnologias de informação nacionais: oferece, em modo totalmente gerido, árvore de interface, layout, estilos e encaminhamento de entrada, com pontes nativas como primeira opção e desenho próprio como alternativa. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UI) |
| [NewLife.Vision](https://github.com/NewLifeX/NewLife.Vision) | Biblioteca de compreensão visual para .NET: transforma píxeis em texto, códigos de barras, objetos e rostos pesquisáveis e úteis para a tomada de decisões, com motores de reconhecimento substituíveis. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Vision?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Vision) |
| [NewLife.ML](https://github.com/NewLifeX/NewLife.ML) | Biblioteca de aprendizagem automática para .NET dedicada a dados tabulares e em fluxo: em quatro passos — obter os dados, treinar, guardar e prever — transforma tabelas de negócio em modelos prontos a implementar, e reaproveita resultados de treino externos através do ONNX. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ML?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ML) |
| **Indústria e Internet das Coisas** | | |
| [NewLife.IoT](https://github.com/NewLifeX/NewLife.IoT) | Biblioteca padrão da Internet das Coisas: define interfaces de driver, modelos de dispositivos (thing models) e contratos de transporte uniformes, desacopla as plataformas IoT dos drivers de hardware e fornece drivers genéricos para porta série, TCP, HTTP e outros meios. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IoT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IoT) |
| [NewLife.Modbus](https://github.com/NewLifeX/NewLife.Modbus) | Biblioteca do protocolo industrial Modbus: disponibiliza mestre e escravo, abrange 19 códigos de função e os transportes TCP/UDP/RTU/ASCII e suporta aquisição em lote com agregação de endereços contíguos. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Modbus?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Modbus) |
| [NewLife.Siemens](https://github.com/NewLifeX/NewLife.Siemens) | Biblioteca do protocolo Siemens S7: acede de forma totalmente gerida às séries S7-200 a S7-1500 e a outras, permite ler e escrever nas áreas DB e de entradas/saídas, inclui um simulador de PLC e pode ser utilizada como driver normalizado de IoT. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Siemens?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Siemens) |
| [NewLife.Omron](https://github.com/NewLifeX/NewLife.Omron) | Biblioteca de protocolos para PLC Omron: abrange modelos com ligação em rede e por porta série através de FINS/TCP, FINS/UDP e HostLink, e realiza leitura e escrita de áreas de memória e monitorização de dispositivos sem dependências de terceiros. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Omron?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Omron) |
| [NewLife.Melsec](https://github.com/NewLifeX/NewLife.Melsec) | Biblioteca de comunicação para PLC Mitsubishi: cobre as séries FX, Q, iQ-R e outras através de FxLinks por porta série e de frames Ethernet MC e SLMP, é totalmente gerida e não depende de bibliotecas comerciais licenciadas. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Melsec?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Melsec) |
| [NewLife.Schneider](https://github.com/NewLifeX/NewLife.Schneider) | Driver de comunicação para PLC Schneider: interpreta endereços nativos como %MW, %M, %I e %QW sobre Modbus TCP e oculta os detalhes do protocolo através de leitura e escrita por etiquetas e de conversão automática de tipos. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Schneider?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Schneider) |
| [NewLife.OPC](https://github.com/NewLifeX/NewLife.OPC) | Drivers dos protocolos OPC UA e OPC DA: unificam os dois tipos de servidores OPC numa interface de leitura e escrita de pontos IoT, devolvem resultados com código de qualidade e marca temporal e destinam-se ao controlo de processos e à aquisição de dados na indústria transformadora. | [![OPC UA](https://img.shields.io/nuget/dt/NewLife.OpcUa?style=flat-square&logo=nuget&label=OPC%20UA)](https://www.nuget.org/packages/NewLife.OpcUa) [![OPC DA](https://img.shields.io/nuget/dt/NewLife.OpcDa?style=flat-square&logo=nuget&label=OPC%20DA)](https://www.nuget.org/packages/NewLife.OpcDa) |
| [NewLife.BACnet](https://github.com/NewLifeX/NewLife.BACnet) | Pilha do protocolo BACnet/IP para automação de edifícios: implementada de forma totalmente gerida, disponibiliza descoberta de dispositivos, leitura e escrita de propriedades, subscrição de alterações COV e tratamento de alarmes, com cliente e servidor, podendo servir como driver de plataformas IoT. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.BACnet?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.BACnet) |
| [NewLife.LoRa](https://github.com/NewLifeX/NewLife.LoRa) | Pilha completa de servidor de rede e de aplicação LoRaWAN: implementada em C# puro, liga gateways Semtech e realiza a adesão à rede por OTAA/ABP, o agendamento de downlinks em Class A/C e a persistência de dados. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.LoRa?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.LoRa) |
| [ZeroIoT](https://github.com/NewLifeX/ZeroIoT) | Plataforma de Internet das Coisas e gateway de edge leve: na interface southbound, recolhe dados dos dispositivos com drivers NewLife.IoT; na interface northbound, reporta dados e envia comandos por HTTP/MQTT; pode servir de esqueleto para plataformas personalizadas. | — |
| **Telemática veicular** | | |
| [NewLife.JT808](https://github.com/NewLifeX/NewLife.JT808) | Cadeia completa do protocolo JT/T 808 de localização e monitorização de veículos: abrange as três versões de 2011, 2013 e 2019 e mais de 70 corpos de mensagem, com gateway TCP, administração Web e serviços de consumo de dados associados. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT808?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT808) |
| [NewLife.JT809](https://github.com/NewLifeX/NewLife.JT809) | Protocolo de interligação de plataformas JT/T 809: fornece cliente e servidor para plataformas de supervisão de transportes de nível superior e inferior, suporta cifragem da ligação e abrange as mensagens de serviço das três versões de 2011, 2013 e 2019. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT809?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT809) |
| [NewLife.JT1078](https://github.com/NewLifeX/NewLife.JT1078) | Protocolo de vídeo a bordo JT/T 1078: analisa RTP e reencapsula em FLV/fMP4, oferece acesso TCP/UDP, transmissão em direto por HTTP/WebSocket e reprodução de gravações. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT1078?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT1078) |
| **Componentes de domínio** | | |
| [NewLife.Office](https://github.com/NewLifeX/NewLife.Office) | Biblioteca de documentos de escritório de código aberto para .NET: lê e escreve Excel, Word, PPT, PDF e outros formatos de forma unificada e sem dependências externas, e fornece snapshots estruturais e patches por âncoras para edição com IA. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Office?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Office) |
| [NewLife.Audio](https://github.com/NewLifeX/NewLife.Audio) | Biblioteca de processamento de áudio multiplataforma para .NET: prioriza uma implementação totalmente gerida de codificação e descodificação, DSP, pré-processamento de voz e leitura e escrita de contentores, com uma cadeia de sinal livremente combinável. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Audio?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Audio) |
| [NewLife.Video](https://github.com/NewLifeX/NewLife.Video) | Biblioteca de vídeo .NET para monitorização IoT e streaming em tempo real: organiza codificação e descodificação, contentores e publicação de fluxos através de uma API ao nível do frame, cobrindo cenários de vídeo como ONVIF e GB/T 28181. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Video?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Video) |
| [NewLife.Map](https://github.com/NewLifeX/NewLife.Map) | Unifica serviços de mapas como Baidu, AMap, Tencent e Tianditu através de uma única interface IMap, com conversão mútua de coordenadas e proteção por disjuntor para várias chaves integradas; mudar de fornecedor não exige alterar o código de negócio. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Map?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Map) |
| [NewLife.IP](https://github.com/NewLifeX/NewLife.IP) | Biblioteca de localização geográfica de IPv4 para servidores: em modo offline, usa pesquisa binária em memória mapeada para evitar carregar a tabela inteira; a opção online usa cache e os ficheiros de dados são atualizados automaticamente. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IP?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IP) |
| [NewLife.Holiday](https://github.com/NewLifeX/NewLife.Holiday) | Biblioteca offline de feriados chineses para assiduidade, escalas e faturação: integra os feriados e os dias de trabalho compensatório de vários anos, permite calcular anos futuros e inclui ainda o calendário lunar e os 24 termos solares. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Holiday?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Holiday) |
| **Ferramentas e produtos** | | |
| [CrazyCoder](https://github.com/NewLifeX/XCoder) | Caixa de ferramentas offline multiplataforma para programadores e operações de TI: integra geração de código, depuração de redes e equipamentos industriais, cifragem e decifragem, expressões regulares e processamento de texto, entre outras capacidades de uso corrente. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCoder?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCoder) |
| [NewLife.UnitTest](https://github.com/NewLifeX/NewLife.UnitTest) | Biblioteca de controlo da ordem de execução de testes xUnit: permite executar segundo a ordem do código-fonte ou definir prioridades com o atributo TestOrder, para que os casos de teste com dependências de ordem sejam executados como esperado. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UnitTest?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UnitTest) |
| [XProxy](https://github.com/NewLifeX/XProxy) | Host de servidores proxy: aloja simultaneamente no mesmo processo o encaminhamento de portas NAT e os proxies HTTP diretos e reversos, pode ser instalado como serviço do sistema e suporta atualização a quente da configuração e NativeAOT. | — |
| [GitCandy](https://github.com/NewLifeX/GitCandy) | Plataforma Git auto-hospedada pronta a usar: suporta repositórios públicos e privados e permissões de dois níveis, de equipa e pessoal, e inclui navegação de código, revisão Blame e auditoria de operações. | — |
| [LuckyClover](https://github.com/NewLifeX/LuckyClover) | Instalador do runtime .NET que pode ser executado a partir de um host mais antigo: seleciona automaticamente a versão LTS/STS adequada ao sistema e instala-a silenciosamente, abrangendo versões antigas do Windows e do Linux. | — |

> Os emblemas correspondem ao pacote NuGet principal de cada projeto; no OPC, são apresentados lado a lado os dois pacotes, UA e DA. Outros pacotes de temas, extensões e satélites encontram-se nas respetivas páginas do NuGet. Os restantes componentes não incluídos na tabela (extensões do Office, vários drivers de protocolo, temas e outros) estão disponíveis na [organização NewLifeX](https://github.com/NewLifeX) e em [newlifex.com](https://newlifex.com).

## Equipe

<img src="https://newlifex.com/logo.png" width="48" align="right" alt="NewLife" />

A equipa NewLife foi fundada em 2002 e dedica-se há mais de duas décadas ao ecossistema tecnológico de .NET, Internet das Coisas (IoT) e IA. Lidera perto de uma centena de projetos de código aberto, dos quais 48 são projetos principais incluídos no mapa do ecossistema, e tem como lema «não há primeiro nem último na aprendizagem — o domínio conquista o respeito».

Os projetos de código aberto abrangem energia, logística e entrega de encomendas, saúde, eletrónica automóvel, controlo industrial, educação, comércio eletrónico transfronteiriço, gestão empresarial, Internet, big data e tecnologias de informação de origem nacional, para os quais oferecem soluções integradas de software e hardware.

Os componentes de código aberto já foram descarregados <!--nuget-total:start-->6.97M<!--nuget-total:end--> vezes do NuGet (dados de todo o ecossistema, até dezembro de 2026).

Site oficial: https://newlifex.com · Organização de código aberto: https://github.com/NewLifeX · NuGet: https://www.nuget.org/profiles/newlife

<details>
<summary>Conta oficial no WeChat: 智能大石头 (escaneie para seguir)</summary>

![智能大石头](https://newlifex.com/stone.jpg)

</details>

## Licença

Este projeto está licenciado ao abrigo da licença [MIT](LICENSE).
