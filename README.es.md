# NewLife.MySql — Driver MySQL de Alto Rendimiento en C# Puro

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
🌐 [English](README.md) | [简体中文](README.zh-CN.md) | [繁體中文](README.zh-TW.md) | [Deutsch](README.de.md) | [日本語](README.ja.md) | [Français](README.fr.md) | [Português](README.pt.md) | [Русский](README.ru.md) | [한국어](README.ko.md) | [العربية](README.ar.md)
<!-- lang:end -->

**NewLife.MySql** es un driver cliente de MySQL en C# puro del equipo NewLife. Construido sobre las interfaces estándar de ADO.NET, implementa la capa de protocolo de MySQL (Protocol Version 10) directamente sobre TCP. Solo depende de `NewLife.Core`, con **cero dependencias de terceros**, **asincronía real de extremo a extremo** y **licencia MIT** para un uso comercial sin preocupaciones.

Su **ejecución por lotes en pipeline** (Pipeline) reduce las escrituras por lotes de 1.000 filas de 2.473 ms a 70 ms en pruebas locales (35× frente a una base fila por fila con autocommit); la ventaja crece con el tamaño del lote y la latencia de red, lo que la hace adecuada para operaciones masivas y escenarios de sustitución nacional (信创).

---

## Objetivos de diseño

| Objetivo | Descripción |
|------|------|
| **Ligero y minimalista** | Solo CRUD estándar de ADO.NET, transacciones, consultas parametrizadas, procedimientos almacenados y operaciones por lotes |
| **Alto rendimiento** | Cero asignaciones de memoria adicionales (`ArrayPool` / `OwnerPacket`), E/S asíncrona real, ejecución por lotes en pipeline |
| **Pila nacional china (信创)** | El código central es totalmente autocontrolado, con licencia MIT y sin obligaciones de copyleft, apto para entornos 信创 |
| **Amigable para big data** | Conjuntos de parámetros por diccionario / enlace de arrays / pipeline / VALUES de varias filas / DbBatch, cubriendo desde decenas de miles hasta millones de filas |
| **Amplia compatibilidad** | `net45` ~ `net11` en todas las versiones, MySQL 5.x ~ 9.0+, compatible con OceanBase / TiDB / Doris / Aurora / CloudSQL, y soporte NativeAOT en `net8.0+` |

## Funciones principales

| Función | Descripción |
|------|------|
| Gestión de conexiones | MySQL 5.x / 8.0 / 9.0+, múltiples métodos de autenticación: `mysql_native_password` + `caching_sha2_password` + `authentication_webauthn` |
| Unix Socket | Admite conexiones locales mediante Unix Domain Socket con cero sobrecoste de TCP |
| Protocolo de compresión | Admite transporte comprimido con zlib (`UseCompression`) y zstd opcional mediante el paquete `NewLife.MySql.Zstd` |
| Ejecución de consultas | `ExecuteReader` / `ExecuteScalar` / `ExecuteNonQuery`, interfaces ADO.NET completas |
| Consultas parametrizadas | Sustitución de parámetros en el cliente con la sintaxis `@nombre-de-parámetro` y escape automático para prevenir inyecciones |
| Sentencias preparadas | `Prepare()` usa el protocolo binario `COM_STMT_PREPARE`, con un interruptor global opcional `UseServerPrepare` |
| Operaciones por lotes | `ExecuteBatch` / `ExecuteArrayBatch` / pipeline / VALUES de varias filas / DbBatch / `MySqlBulkCopy` |
| Ejecución en pipeline | `Pipeline=true` envía y recibe por lotes con una sola ida y vuelta de red; 35× en lotes de 1.000 filas en pruebas locales, y el beneficio crece con el tamaño del lote y la latencia |
| Transacciones | `BeginTransaction` / `Commit` / `Rollback`, cuatro niveles de aislamiento, reversión automática |
| Procedimientos almacenados | `CommandType.StoredProcedure`, admite parámetros IN/OUT |
| SSL/TLS | `SslMode=Preferred/Required`, admite TLS 1.2/1.3 |
| Pool de conexiones | Habilitado por defecto, agrupado por cadena de conexión, con vida útil y validación en inactividad configurables, comprobación de estado y reciclaje automáticos |
| Métodos asíncronos | Cadena completa `async/await`: `OpenAsync` / `ExecuteReaderAsync` / `ReadAsync`, etc. |
| Consultas de esquema | Metadatos como Tables / Columns / Indexes / Databases, además de consultas ampliadas de índices y claves externas |
| DbDataSource | Estilo `MySqlDataSource` de .NET 7+, admite inyección de dependencias |
| Trazado | Instrumentación `ActivitySource` integrada (nombre de origen `NewLife.MySql`), que emite spans Open / Execute / Commit / Rollback siguiendo las convenciones semánticas estables de OpenTelemetry, con coste cero cuando no hay suscriptores |
| DbBatch | API estándar de lotes de ADO.NET de .NET 6+ |
| Datos espaciales | Tipos Geometry de MySQL, envoltorio WKB `MySqlGeometry` |
| EF Core | Compatible mediante el paquete independiente `NewLife.MySql.EntityFrameworkCore` |
| Integración con XCode | Registro automático mediante `MySqlClientFactory`, integración perfecta con el ORM XCode |

---

## Aspectos destacados

### 🚀 Ejecución por lotes en pipeline (Pipeline)

Un innovador modo de pipeline basado en el protocolo binario `COM_STMT_PREPARE + COM_STMT_EXECUTE`:

- **Fase 1**: Construir y enviar todos los paquetes EXECUTE por lotes, vaciando solo el último paquete
- **Fase 2**: Leer todas las respuestas OK/Error en orden y por lotes, acumulando el número de filas afectadas
- La pila TCP agrupa los paquetes pequeños (algoritmo de Nagle), por lo que solo hay una ida y vuelta de red

**Datos medidos** (.NET 10 + MySQL 8.0.26 localhost, pipeline + transacción frente a la base fila por fila con autocommit):

| Escenario | Línea base fila por fila | Pipeline(tx) | Aceleración |
|------|------:|------:|------:|
| INSERT de 100 filas | 244ms | 20ms | 12,2× |
| INSERT de 1.000 filas | 2.473ms | 70ms | **35,3×** |

**Datos de rendimiento de tres drivers** (operaciones por lotes de 10.000 filas):

| Operación | NewLife pipeline + enlace de arrays (tx) | MySql.Data bucle preparado (tx) | MySqlConnector bucle preparado (tx) |
|------|------:|------:|------:|
| INSERT | 814ms | 1.089ms | 1.135ms |
| UPDATE | 856ms | 1.151ms | 1.196ms |
| DELETE | 816ms | 1.091ms | 1.126ms |

> Miles de filas ya logran una aceleración de **35×** en una LAN local; la ventaja crece con el tamaño del lote y la latencia. MySql.Data y MySqlConnector no tienen una API equivalente de enlace de arrays/pipeline, así que sus cifras usan un bucle de sentencias preparadas dentro de una transacción; las rutas multi-sentencia `MySqlBatch`/`AllowBatch` no forman parte de esta prueba. Consulta el [Informe de pruebas de rendimiento](Doc/性能测试报告.md) para ver los datos y la metodología.

### 📊 Ruta de lectura y compensaciones

**Rendimiento de lectura** (10.000 filas, ms, menos es mejor; NewLife usa `ReadTableAsync`/`ReadModelsAsync` integrados en el driver, mientras que los otros dos usan el mismo helper `DbTable` de NewLife sobre sus lectores ADO.NET):

| Escenario | NewLife | MySql.Data | MySqlConnector | Nota |
|------|------:|------:|------:|------|
| Lectura masiva (BulkRead) | **6.61** | 9.11 | 6.98 | 5% menos que MySqlConnector, 27% menos que MySql.Data |
| Relleno de DbTable | **6.67** | 22.34 | 6.95 | 4% menos que MySqlConnector, 70% menos que MySql.Data |
| Mapeo de entidades (ReadModels) | **6.72** | 24.38 | 10.01 | 33% menos que MySqlConnector, 72% menos que MySql.Data |
| Consulta puntual fila por fila | 1,181 | 1,374 | **1,141** | 3,5% más que MySqlConnector, 14% menos que MySql.Data |

> MySqlConnector es un driver maduro y de alto rendimiento, y una excelente opción general; estas cifras provienen de un único entorno local y deben validarse con tu propio esquema y red. Metodología completa: [Informe de pruebas de rendimiento](Doc/性能测试报告.md).

**Cómo elegir**

| Si tu prioridad es... | Driver sugerido |
|------|------|
| DML por lotes de gran volumen, mapeo de entidades integrado, destinos net45 o adaptación a bases de datos nacionales | NewLife.MySql |
| La mayor comunidad y ecosistema de ORM/herramientas, con un rendimiento excelente en todos los escenarios | MySqlConnector |
| Soporte comercial y certificación oficial de Oracle | MySql.Data |

Los tres drivers son aptos para producción. Las diferencias de rendimiento dependen del hardware, la red, el esquema y la carga de trabajo.

### 🔧 Seis opciones de operaciones por lotes

| Opción | API | Caso de uso |
|------|-----|---------|
| Conjuntos de parámetros por diccionario | `ExecuteBatch` | Parámetros dinámicos proporcionados por una colección |
| Enlace de arrays de valores | `ExecuteBatchValues` | Importación masiva (interno de `MySqlBulkCopy`), cero asignaciones de diccionarios u objetos de parámetro |
| Enlace de arrays | `ExecuteArrayBatch` | DML de gran volumen, estilo Oracle |
| Pipeline | `Pipeline=true` | Decenas de miles / cientos de miles de filas, entre centros de datos |
| VALUES de varias filas | SQL concatenado | Lotes de solo INSERT |
| DbBatch (.NET 6+) | `CreateBatch` | Lotes mixtos de distintas sentencias SQL |

### 🛡️ Cero dependencias de terceros

Solo depende de `NewLife.Core` (también del equipo NewLife), con licencia MIT y sin obligaciones de copyleft, para un uso comercial sin preocupaciones y apto para entornos 信创 y escenarios con auditorías de seguridad estrictas.

### ⚡ Optimizaciones de rendimiento extremas

- `ArrayPool<T>` + `OwnerPacket` para cero asignaciones adicionales
- `Pool.StringBuilder` / `Pool.MemoryStream` totalmente agrupados en pool
- Cadena completa `async/await`, sin el antipatrón `sync-over-async`
- Análisis de protocolo ágil que lee solo los campos necesarios

### 🌐 Amplia compatibilidad

- **Frameworks**: `net45` / `net461` / `netstandard2.0` / `netstandard2.1` / `net6.0` / `net8.0` / `net10.0` / `net11.0`
- **NativeAOT**: `net8.0+` admite recorte de código y NativeAOT (`IsAotCompatible`, con una prueba de humo `AotSmoke` y una matriz de CI de RID + modos de recorte para proteger contra regresiones; win-x64 / linux-x64 / linux-arm64 obligatorios; el recorte partial/full y LoongArch linux-la64 están en periodo de observación), consulta la [Evaluación de compatibilidad AOT](Doc/AOT兼容性评估.md)
- **MySQL**: 5.5 ~ 9.0+, `mysql_native_password` + `caching_sha2_password`
- **Bases de datos compatibles**: OceanBase, TiDB, Doris (detección automática), Aurora / CloudSQL (bases de datos en la nube), MariaDB (básico)
- **Compilación condicional**: selecciona automáticamente la implementación óptima para cada framework

---

## Comparativa de funciones

Los tres drivers se mantienen activamente y son aptos para producción. «—» significa que no hay una capacidad integrada equivalente, no que sea imposible. Las capacidades se verificaron con el código y la documentación de cada proyecto (2026-11).

| Función | NewLife.MySql | MySqlConnector | MySql.Data (Oracle) |
|------|:---:|:---:|:---:|
| **Mantenimiento / comunidad** | Equipo NewLife, ecosistema enfocado | Comunidad open source, amplia adopción | Oracle, soporte comercial |
| **Licencia** | **MIT** | MIT | GPLv2 + excepción FOSS, o licencia comercial |
| **Dependencias del paquete** | **1** (NewLife.Core) | 1~4 (según destino) | 5~6 |
| **Frameworks de destino** | net45~net11 | net462~net11 | net462~net11 |
| **E/S asíncrona real** | ✅ | ✅ | ✅ (8.0.33+) |
| **Lote precompilado en pipeline** | ✅ `Pipeline` + enlace de arrays | — (`MySqlBatch` concatena comandos) | — (`AllowBatch` multi-sentencia) |
| **Lote con conjuntos de parámetros por diccionario** | ✅ | — | — |
| **Lote con enlace de arrays** | ✅ | — | — |
| **DbBatch (.NET 6+)** | ✅ | ✅ | — |
| **DbDataSource (.NET 7+)** | ✅ | ✅ | — |
| **DataAdapter** | ✅ | ✅ (solo sincrónico) | ✅ |
| **Importación masiva** | ✅ MySqlBulkCopy | ✅ MySqlBulkCopy | ✅ MySqlBulkLoader |
| **Autenticación WebAuthn** | ✅ | — | ✅ |
| **Unix Socket** | ✅ | ✅ | ✅ |
| **Compresión** | ✅ zlib + zstd opcional | ✅ zlib; zstd en .NET 11 | ✅ zlib |
| **Trazado OpenTelemetry** | ✅ integrado | ✅ integrado | ✅ paquete aparte (8.1+) |
| **EF Core / EF6** | ✅ ambos, desarrollo propio | ✅ EF Core vía Pomelo | ✅ oficial |
| **NativeAOT (net8.0+)** | ✅ | ✅ | — |
| **Integración con XCode ORM** | ✅ | — | — |
| **Detección automática de bases nacionales (OceanBase/TiDB/Doris)** | ✅ | — (funciona como compatible con MySQL) | — (funciona como compatible con MySQL) |

> Los recuentos de dependencias provienen de los metadatos de NuGet (2026-11). Menos dependencias facilitan la auditoría de seguridad; más dependencias pueden aportar capacidades adicionales. Para el análisis completo de funciones y arquitectura, consulta [Arquitectura](Doc/架构设计.md) y [Análisis competitivo](Doc/竞品分析报告.md).

---

## Instalación

```shell
dotnet add package NewLife.MySql
```

```xml
<PackageReference Include="NewLife.MySql" Version="1.0.*" />
```

Para compresión zstd, instale también el paquete opcional y seleccione el algoritmo:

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

## Inicio rápido

### Cadena de conexión

```
Server=localhost;Port=3306;Database=mydb;User Id=root;******;
```

| Parámetro | Alias | Valor predeterminado | Descripción |
|------|------|--------|------|
| Server | DataSource, Data Source | - | Dirección del servidor |
| Port | - | 3306 | Número de puerto |
| Database | - | - | Nombre de la base de datos |
| UserID | Uid, User Id, User | - | Nombre de usuario |
| Password | Pass, Pwd | - | Contraseña |
| ConnectionTimeout | Connection Timeout | 15 | Tiempo de espera de conexión (segundos) |
| CommandTimeout | Default Command Timeout | 30 | Tiempo de espera de comando (segundos) |
| SslMode | Ssl Mode | Preferred | Modo SSL (None/Preferred/Required/VerifyCA/VerifyFull/VerifyIdentity) |
| UseServerPrepare | Use Server Prepare | false | Interruptor global de preparación en el servidor |
| Pipeline | Pipelining | false | Interruptor de ejecución en pipeline |

### Abrir una conexión

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=mydb;User Id=root;******;");
conn.Open();
// The connection is closed automatically and returned to the pool when the using scope ends
```

### Consultar un conjunto de resultados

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

### Consultar un escalar

```csharp
using var cmd = new MySqlCommand(conn, "SELECT COUNT(*) FROM users");
var count = cmd.ExecuteScalar();
```

### Ejecutar DML

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES('Tom', 25)");
var affectedRows = cmd.ExecuteNonQuery();

// Shortcut
var rows = conn.ExecuteNonQuery("DELETE FROM logs WHERE created < '2024-01-01'");
```

---

## Consultas parametrizadas

Usa la sintaxis `@nombre-de-parámetro` para enlazar parámetros; los valores se escapan automáticamente para evitar inyecciones:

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

**Tipos de parámetros admitidos**:

| Tipo .NET | Ejemplo de literal SQL |
|-----------|---------------|
| `String` | `'hello'` (los caracteres especiales se escapan automáticamente) |
| `Int32` / `Int64` y otros tipos numéricos | `42` |
| `Boolean` | `1` o `0` |
| `DateTime` | `'2025-07-01 12:30:00'` |
| `Byte[]` | `X'CAFE'` |
| `MySqlGeometry` | Datos de geometría en formato WKB |
| `Guid` | `'01234567-89ab-cdef-...'` |
| `Enum` | Se convierte a un número |
| `null` / `DBNull.Value` | `NULL` |

---

## Transacciones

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

Se admiten cuatro niveles de aislamiento: `ReadUncommitted` / `ReadCommitted` / `RepeatableRead` (predeterminado) / `Serializable`

```csharp
using var tr = conn.BeginTransaction(IsolationLevel.ReadCommitted);
```

Si una transacción se libera sin confirmarla ni revertirla, se revierte automáticamente.

---

## Procedimientos almacenados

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

## Sentencias preparadas

Usa `Prepare()` para compilar el SQL en el servidor; las ejecuciones posteriores usan el protocolo binario:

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

También puedes habilitarlo globalmente mediante la cadena de conexión, de modo que cada consulta parametrizada use automáticamente el protocolo binario:

```
UseServerPrepare=true;
```

---

## Operaciones por lotes

### Opción A: Conjuntos de parámetros por diccionario

Ejecuta el mismo SQL con varios conjuntos de parámetros enlazados; se prepara internamente de forma automática:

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

### Opción B: Enlace de arrays (estilo Oracle)

Establece los valores de los parámetros como arrays e indica el número de ejecuciones:

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES(@name, @age)");
cmd.Parameters.AddWithValue("name", new[] { "Alice", "Bob", "Charlie" });
cmd.Parameters.AddWithValue("age", new[] { 25, 30, 22 });

var totalAffected = cmd.ExecuteArrayBatch(3);
// or await cmd.ExecuteArrayBatchAsync(3);
```

### Opción C: Ejecución en pipeline

Habilita `Pipeline=true` en la cadena de conexión para enviar por lotes y recibir por lotes con una sola ida y vuelta de red:

```csharp
var connStr = "Server=localhost;Database=mydb;User Id=root;******;Pipeline=true;";
using var conn = new MySqlConnection(connStr);
conn.Open();

using var cmd = new MySqlCommand(conn, "UPDATE users SET age=@age WHERE name=@name");
cmd.Parameters.AddWithValue("age", agesArray);    // Int32[10000]
cmd.Parameters.AddWithValue("name", namesArray);   // String[10000]
var totalAffected = cmd.ExecuteArrayBatch(10000);
```

El pipeline funciona para INSERT / UPDATE / DELETE y puede combinarse con conjuntos de parámetros por diccionario o con enlace de arrays. Cuanto mayor sea la latencia de red (por ejemplo, entre centros de datos), mayor será el beneficio.

### Opción D: VALUES de varias filas

```csharp
var sql = "INSERT INTO users(name, age) VALUES('Alice', 25), ('Bob', 30), ('Charlie', 22)";
conn.ExecuteNonQuery(sql);
```

### Opción E: API DbBatch (.NET 6+)

```csharp
var batch = conn.CreateBatch();
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X1', 10)"));
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X2', 20)"));
batch.BatchCommands.Add(new MySqlBatchCommand("UPDATE users SET age = age + 1 WHERE name = 'X1'"));

using var reader = batch.ExecuteReader();
```

---

## Soporte de EF Core

El paquete `NewLife.MySql.EntityFrameworkCore` proporciona un proveedor de base de datos de EF Core compatible con .NET 6 / .NET 8 / .NET 10 / .NET 11.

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

**Funciones admitidas**:

| Función | Descripción |
|------|------|
| Mapeo de tipos | Int / Long / String / DateTime / Decimal / Guid / Boolean / Byte[] |
| Traducción de consultas | LINQ → sintaxis de MySQL (comillas invertidas, LIMIT/OFFSET) |
| Traducción de métodos | Contains / StartsWith / EndsWith / ToUpper / ToLower / Trim / Replace / Substring / Length |
| Traducción de miembros | DateTime.Year / Month / Day / Hour / Minute / Second |
| Soporte de migraciones | CreateTable / AlterColumn / AddColumn / DropColumn / RenameTable / CreateIndex / DropIndex |
| Estrategia de generación de valores | Claves primarias de identidad AUTO_INCREMENT |

---

## Conexiones cifradas SSL/TLS

```csharp
// Encrypt if the server supports it, otherwise use plaintext
var connStr = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Preferred;";

// Require encryption; throw if the server does not support it
var connStr2 = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Required;";
```

| SslMode | Comportamiento |
|---------|------|
| `None` / `Disabled` | No usar SSL |
| `Preferred` | Preferir cifrado y volver a texto plano si no es compatible (predeterminado) |
| `Required` | Forzar cifrado |
| `VerifyCA` / `VerifyFull` / `VerifyIdentity` | Verifica la cadena de certificados y el nombre del host; lanza si no coinciden |

---

## Consultas de información de esquema

```csharp
var databases = conn.GetSchema("Databases");  // Database list
var tables = conn.GetSchema("Tables");         // Table list
var columns = conn.GetSchema("Columns");       // Column information
var indexes = conn.GetSchema("Indexes");       // Index information
```

---

## Métodos asíncronos

Todas las operaciones principales admiten versiones asíncronas:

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

## Trazado (OpenTelemetry)

El driver incluye instrumentación `ActivitySource` integrada (nombre de origen `NewLife.MySql`), que emite cuatro tipos de spans: `Open` (conexión), `Execute` (comando, que cubre la vida útil del reader), `Commit` / `Rollback` (transacciones). Los atributos siguen las convenciones semánticas estables de bases de datos de OpenTelemetry (`db.system.name` / `db.query.text` / `server.address` / `error.type`, etc.). El SDK de OpenTelemetry lo aporta el consumidor; el driver no añade dependencias:

```csharp
using var tracerProvider = Sdk.CreateTracerProviderBuilder()
    .AddSource("NewLife.MySql")
    .AddOtlpExporter()
    .Build();
```

- **Ámbito**: `net6.0` y superiores; en versiones inferiores y sin suscriptores es una operación nula de coste cero
- **Nota de privacidad**: `db.query.text` registra el texto del comando; prefiere consultas parametrizadas para que los literales no entren en la telemetría

---

## Pool de conexiones

El pool de conexiones está habilitado de forma predeterminada y no necesita configuración adicional. Cada cadena de conexión única se asigna a su propio pool independiente.

- Las conexiones se toman del pool automáticamente al abrirlas
- Las conexiones se devuelven automáticamente al cerrarlas (la conexión TCP no se descarta)
- Las conexiones no válidas se eliminan automáticamente
- Las conexiones nuevas se crean bajo demanda
- **Reconexión automática tras una desconexión de red**: reintenta automáticamente cuando detecta una conexión caída, lo que mejora la estabilidad en escenarios de larga duración

### Parámetros del pool de conexiones

| Parámetro | Valor predeterminado | Descripción |
|------|--------|------|
| MinPoolSize | 0 | Número mínimo de conexiones |
| MaxPoolSize | 100 | Número máximo de conexiones |
| ConnectionLifeTime | 0 | Vida útil de la conexión (segundos); 0 significa que nunca caduca |
| ConnectionIdleTime | 300 | Tiempo de espera de inactividad (segundos); las conexiones se recuperan al transcurrir |
| ValidationInterval | 30 | Intervalo de validación en inactividad (segundos) |
| PoolExpireTime | 600 | Expiración por inactividad del grupo completo (segundos); `0` desactiva la limpieza |

```csharp
var connStr = "Server=localhost;Database=mydb;...;MinPoolSize=5;MaxPoolSize=50;ConnectionLifeTime=3600;";
```

---

## Integración con XCode ORM

Se registra automáticamente como driver MySQL para XCode mediante `MySqlClientFactory`:

```csharp
using XCode.DataAccessLayer;

DAL.AddConnStr("mysql", "Server=localhost;Database=mydb;User Id=root;******;", null, "MySql");

var dal = DAL.Create("mysql");
var tables = dal.Tables;
```

---

## Cambio de base de datos

### ChangeDatabase (recomendado)

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=db1;...");
conn.Open();
conn.ChangeDatabase("db2"); // Internally Close + Reopen
```

> ⚠️ No se admite el cambio en medio de una transacción (la transacción se pierde); crea una conexión independiente para cada base de datos.

### SqlClient.SetDatabaseAsync (API de bajo nivel)

```csharp
await conn.Client.SetDatabaseAsync("information_schema"); // COM_INIT_DB
```

No cierra la conexión; solo cambia la base de datos actual en el servidor, adecuado para escenarios de consultas temporales.

---

## Soporte de OceanBase / TiDB

El driver detecta automáticamente el tipo de base de datos a partir de la cadena de versión del paquete de handshake; el método de conexión es exactamente el mismo que para MySQL:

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

El SQL básico, las transacciones, las consultas parametrizadas y las operaciones por lotes son totalmente compatibles.

---

## Frameworks de destino

| Framework | Descripción |
|------|------|
| `net45` / `net461` | .NET Framework, compatible con proyectos heredados |
| `netstandard2.0` / `netstandard2.1` | Compatibilidad multiplataforma, admite Dispose asíncrono |
| `net6.0` | Admite además la API DbBatch |
| `net10.0` / `net11.0` | Último .NET, rendimiento óptimo |

---

## Despliegue con NativeAOT

Con los frameworks de destino `net8.0+`, el driver ha superado la validación real de publicación NativeAOT (mediciones locales y CI en win-x64 y linux-x64; los 27 escenarios de humo pasaron con 0 advertencias de ILC y la ruta de mapeo de entidades se ejecuta con `IsDynamicCodeSupported=False`). Publicar binarios nativos **no requiere parches en el lado del llamador**; la CI protege contra regresiones de forma continua en una matriz de RID (win-x64 / linux-x64 / linux-arm64 / win-arm64 / osx-x64 / osx-arm64 / musl, además de una prueba de humo emulada con QEMU para LoongArch linux-la64) y en los modos de recorte (`TrimMode=partial` y `full`; periodo de observación para los dos últimos grupos):

```xml
<PropertyGroup>
  <PublishAot>true</PublishAot>
</PropertyGroup>
```

```powershell
dotnet publish -c Release -r linux-x64
```

| Elemento | Contenido |
|------|------|
| Ámbito | `net8.0+`; `net6.0` requiere un interruptor experimental y los frameworks anteriores no son compatibles |
| Capacidades verificadas | Conexión/autenticación (incluidos los atributos de conexión del handshake), consultas sincrónicas y asíncronas, preparación en el servidor, lotes (diccionario/array/array de valores/pipeline), transacciones, procedimientos almacenados, metadatos de esquema, DbDataSource, DataAdapter, MySqlBulkCopy, protocolo de compresión, suscripción binlog, trazado |
| Notas | La familia Fill/FillSchema/Update de `MySqlDataAdapter` lleva anotaciones `RequiresUnreferencedCode` (igual que `DbDataAdapter`); las aplicaciones recortadas declaran la responsabilidad de preservación en el punto de llamada según la semántica de System.Data. El mapeo de entidades (`ReadModelsAsync<T>`) se bifurca en tiempo de ejecución: `Expression.Compile` en JIT, reflexión en compilaciones NativeAOT/recortadas; ninguna de las dos rutas necesita el intérprete |
| Modos de recorte | Además de NativeAOT con recorte completo, está verificado `PublishTrimmed=true` con el `TrimMode=partial` predeterminado de .NET 8 (sin advertencias de IL, la prueba de humo pasa); consulta el job `native-smoke-trim` de la CI |
| Móvil | iOS exige AOT y las publicaciones en la tienda de Android se recortan por defecto; el ejemplo `MobileSmoke` puede ejecutarse con `-p:MobileSmokeLinkMode=SdkOnly` para ejercitar el recorte real del enlazador |
| Evaluación detallada | [Evaluación de compatibilidad AOT](Doc/AOT兼容性评估.md) |

---

## Notas

1. **Versión de MySQL**: se admite 5.x y superiores; se recomienda 8.0+
2. **Codificación de caracteres**: UTF-8 por defecto
3. **ChangeDatabase**: se implementa con Close/Reopen; no se admite el cambio en medio de una transacción, así que usa una conexión independiente
4. **Ejecución en pipeline**: solo para operaciones DML por lotes, no para consultas SELECT

---

## Documentación relacionada

| Documento | Descripción |
|------|------|
| [Requisitos](Doc/需求文档.md) | Visión, objetivos principales, direcciones funcionales |
| [Lista de funciones](Doc/功能清单.md) | Seguimiento tridimensional del estado de implementación/pruebas/comentarios |
| [Arquitectura](Doc/架构设计.md) | Visión general de la arquitectura, implementación del protocolo, decisiones tecnológicas, decisiones de diseño, comparativa de drivers |
| [Informe de pruebas de rendimiento](Doc/性能测试报告.md) | Datos detallados de benchmark para escrituras por lotes y rutas de lectura |
| [Análisis competitivo](Doc/竞品分析报告.md) | Comparación de capacidades, posicionamiento, ventajas y brechas |
| [Registro de cambios (中文)](Doc/ChangeLog.md) | Registro de versiones en chino |
| [Registro de cambios (EN)](Doc/ChangeLog.en.md) | Registro de versiones en inglés |
| [README en chino simplificado](README.zh-CN.md) | Documentación en chino, mantenida en el mismo lote que esta versión en inglés |
| [Guía de migración: MySql.Data → NL](Doc/迁移指南_MySqlData.md) | Pasos y notas para migrar desde el driver oficial de Oracle |
| [Guía de migración: MySqlConnector → NL](Doc/迁移指南_MySqlConnector.md) | Pasos y notas para migrar desde el driver comunitario más extendido |

## Mapa del ecosistema

El ecosistema NewLife se organiza en capas según sus dependencias, y cada proyecto tiene su propio versionado y ciclo de publicación. El siguiente mapa es idéntico literalmente en todos los repositorios de NewLife; cada proyecto enlaza a su repositorio de código y a su paquete de NuGet correspondiente.

| Proyecto | Qué hace | Descargas |
| --- | --- | --- |
| **Fundación** | | |
| [NewLife.Core](https://github.com/NewLifeX/X) | Biblioteca núcleo que sustenta el ecosistema NewLife: reúne en un solo lugar registro de logs, configuración, caché, red, serialización, programación de tareas y seguimiento APM, con alto rendimiento y bajas asignaciones de memoria. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Core?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Core) |
| [NewLife.XCode](https://github.com/NewLifeX/NewLife.XCode) | Middleware de datos .NET de alto rendimiento: sostiene tablas individuales de escala de diez mil millones de filas mediante caché multinivel, particionado automático de tablas y bases de datos, y consultas fuertemente tipadas; compatible con decenas de bases de datos. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCode?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCode) |
| [NewLife.Net](https://github.com/NewLifeX/NewLife.Net) | Biblioteca de comunicación de red .NET de alto rendimiento: compatible con TCP/UDP y el protocolo SRMP, con mediciones en una sola máquina de 1,77 millones de pps y 4 millones de conexiones persistentes. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Net?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Net) |
| [NewLife.Remoting](https://github.com/NewLifeX/NewLife.Remoting) | Framework unificado de comunicación remota para .NET: transporta RPC, notificaciones en streaming, comandos a dispositivos y actualizaciones automáticas mediante SRMP, HTTP y WebSocket. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Remoting?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Remoting) |
| [NewLife.Agent](https://github.com/NewLifeX/NewLife.Agent) | Framework de servicios multiplataforma para aplicaciones .NET de ejecución prolongada: instala el programa como servicio del sistema y ofrece de forma unificada arranque, parada, supervisión, reinicio y recuperación automática. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Agent?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Agent) |
| [NewLife.Templates](https://github.com/NewLifeX/NewLife.Zero) | Conjunto de plantillas `dotnet new` para proyectos NewLife: cubre paneles de administración, WebApi, capas de datos, tareas en segundo plano, servicios del sistema y servicios de red. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Templates?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Templates) |
| **Almacenamiento de datos y mensajería** | | |
| [NewLife.Redis](https://github.com/NewLifeX/NewLife.Redis) | Cliente Redis .NET de alto rendimiento: latencia de microsegundos, grupo de conexiones y cola de mensajes integrados, y adaptación a Redis de Alibaba Cloud, Tencent Cloud y Huawei Cloud. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Redis?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Redis) |
| [NewLife.RocketMQ](https://github.com/NewLifeX/NewLife.RocketMQ) | Cliente RocketMQ .NET totalmente administrado: accede mediante los protocolos Remoting y gRPC, sin dependencias de terceros, y se adapta a Apache RocketMQ y a numerosas colas de mensajes en la nube. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.RocketMQ?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.RocketMQ) |
| [NewLife.MQTT](https://github.com/NewLifeX/NewLife.MQTT) | Implementación del protocolo MQTT sin dependencias de terceros: el mismo paquete incluye cliente y Broker, cubre de la versión 3.1 a la 5.0 e incorpora clúster, puente y motor de reglas. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MQTT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MQTT) |
| [NewLife.NovaDb](https://github.com/NewLifeX/NewLife.NovaDb) | Base de datos híbrida escrita en C# puro: funciona en modo embebido o en red y combina en un solo motor almacenamiento relacional, series temporales, colas de mensajes y clave-valor; copiar la carpeta basta para respaldar y migrar. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.NovaDb?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.NovaDb) |
| [NewLife.MySql](https://github.com/NewLifeX/NewLife.MySql) | Controlador ADO.NET de MySQL en C# puro y sin dependencias de terceros: mejora el rendimiento con escritura por lotes canalizada y asincronía de extremo a extremo, y es compatible con XCode y EF. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MySql?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MySql) |
| [NewLife.TDengine](https://github.com/NewLifeX/NewLife.TDengine) | Controlador ADO.NET de TDengine en C# puro: elige automáticamente REST, WebSocket o RPC nativo según la dirección; los dos primeros no requieren bibliotecas dinámicas locales. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.TDengine?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.TDengine) |
| [NewLife.Presto](https://github.com/NewLifeX/NewLife.Presto) | Controlador ADO.NET en C# puro y sin dependencias de terceros: un solo paquete es compatible con PrestoDB y Trino, se integra preferentemente con XCode y admite EF Core/EF6 en modo de solo lectura. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Presto?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Presto) |
| **Web y distribuido** | | |
| [NewLife.Cube](https://github.com/NewLifeX/NewLife.Cube) | Infraestructura para el desarrollo rápido de paneles de administración .NET: definir una entidad basta para obtener un panel con permisos de usuario y API estándar; incluye SSO, servidor OAuth y soporte para múltiples inquilinos. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube) |
| [NewLife.Cube.Vue](https://github.com/NewLifeX/NewLife.Cube/tree/master/NewLife.Cube.Vue) | Interfaz frontend Vue 3 + Element Plus para Cube: basta con definir controladores y metadatos de campos en el backend para obtener páginas CRUD utilizables; admite sobrescritura parcial y ensamblaje de microfrontends. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.Vue?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.Vue) |
| [NewLife.Cube.React](https://github.com/NewLifeX/NewLife.Cube.React) | Interfaz frontend React 19 + Ant Design 6 para Cube: genera listas y formularios a partir de los metadatos de campos del backend; basta con referenciar el paquete junto a NewLife.Cube para obtener un panel de administración completo. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.React?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.React) |
| [Stardust](https://github.com/NewLifeX/Stardust) | Reúne en una sola plataforma el registro y descubrimiento de servicios, la configuración, la supervisión, el despliegue y la puerta de enlace de aplicaciones distribuidas; basta con añadir dos líneas de código a la aplicación e instalar un agente en cada nodo para integrarse. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Stardust?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Stardust) |
| [AntJob](https://github.com/NewLifeX/AntJob) | Plataforma .NET pura de programación distribuida de tareas y cálculo de datos en tiempo real: divide las tareas grandes en fragmentos paralelos y reintenta automáticamente los fallos; el negocio solo necesita escribir un Handler. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AntJob?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AntJob) |
| **IA, interfaz y visión** | | |
| [NewLife.AI](https://github.com/NewLifeX/NewLife.AI) | Biblioteca base de IA de código abierto para .NET: conecta 47 proveedores de servicios de modelos mediante la interfaz unificada IChatClient y ofrece llamadas a funciones, MCP, capacidades multimodales y multiagente. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AI) |
| [ChatAI](https://github.com/NewLifeX/NewLife.AI/tree/master/NewLife.ChatAI) | Sistema web de conversación estándar y puerta de enlace de IA de código abierto basado en NewLife.AI: ofrece conversación con varios modelos, gestión de habilidades y de uso, y puede desplegarse por separado o incrustarse en ASP.NET Core. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ChatAI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ChatAI) |
| [NewLife.Imaging](https://github.com/NewLifeX/NewLife.Imaging) | Biblioteca de imágenes .NET totalmente administrada: decodifica y codifica varios formatos, procesa píxeles y realiza renderizado 2D sin componentes gráficos del sistema, y es compatible con NativeAOT. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Imaging?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Imaging) |
| [NewLife.UI](https://github.com/NewLifeX/NewLife.UI) | Framework de interfaz multiplataforma para HMI de control industrial, paneles de supervisión y ofimática con tecnología nacional: ofrece árbol de interfaz, diseño, estilos y enrutamiento de entrada totalmente administrados, con puente nativo preferente y dibujo propio como respaldo. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UI) |
| [NewLife.Vision](https://github.com/NewLifeX/NewLife.Vision) | Biblioteca de comprensión visual para .NET: transforma píxeles en resultados de texto, códigos de barras, objetos y rostros que se pueden consultar y utilizar para tomar decisiones, con motor de reconocimiento intercambiable. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Vision?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Vision) |
| [NewLife.ML](https://github.com/NewLifeX/NewLife.ML) | Biblioteca de aprendizaje automático para .NET sobre datos tabulares y de flujo continuo: convierte tablas de negocio en modelos desplegables en cuatro pasos —cargar datos, entrenar, guardar y predecir— y reutiliza entrenamientos externos mediante ONNX. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ML?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ML) |
| **Industrial e IoT** | | |
| [NewLife.IoT](https://github.com/NewLifeX/NewLife.IoT) | Biblioteca estándar de Internet de las Cosas: define interfaces de controlador, modelos de dispositivos y contratos de transporte unificados que desacoplan la plataforma IoT de los controladores de hardware, e incluye controladores comunes como puerto serie, TCP y HTTP. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IoT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IoT) |
| [NewLife.Modbus](https://github.com/NewLifeX/NewLife.Modbus) | Biblioteca del protocolo industrial Modbus: incluye maestro y esclavo, cubre 19 códigos de función y transportes TCP/UDP/RTU/ASCII, y admite adquisición por lotes combinando direcciones contiguas. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Modbus?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Modbus) |
| [NewLife.Siemens](https://github.com/NewLifeX/NewLife.Siemens) | Biblioteca del protocolo Siemens S7: accede de forma totalmente administrada a las series S7-200 a S7-1500, lee y escribe bloques de datos (DB) y áreas de entradas y salidas, incluye un simulador de PLC y puede usarse como controlador estándar de IoT. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Siemens?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Siemens) |
| [NewLife.Omron](https://github.com/NewLifeX/NewLife.Omron) | Biblioteca del protocolo de PLC Omron: cubre modelos de Ethernet y de puerto serie mediante FINS/TCP, FINS/UDP y HostLink, con lectura y escritura de áreas de memoria y supervisión de dispositivos sin dependencias de terceros. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Omron?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Omron) |
| [NewLife.Melsec](https://github.com/NewLifeX/NewLife.Melsec) | Biblioteca de comunicación para PLC Mitsubishi: cubre las series FX, Q, iQ-R y otras mediante FxLinks por puerto serie y tramas Ethernet MC y SLMP; es totalmente administrada y no depende de bibliotecas comerciales con licencia. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Melsec?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Melsec) |
| [NewLife.Schneider](https://github.com/NewLifeX/NewLife.Schneider) | Controlador de comunicación para PLC Schneider: analiza direcciones nativas como %MW, %M, %I y %QW mediante Modbus TCP y oculta los detalles del protocolo con lectura y escritura por etiquetas y conversión automática de tipos. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Schneider?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Schneider) |
| [NewLife.OPC](https://github.com/NewLifeX/NewLife.OPC) | Controlador de los protocolos OPC UA y OPC DA: unifica ambos tipos de servidor OPC tras una interfaz de lectura y escritura de puntos IoT que devuelve códigos de calidad y marcas de tiempo, pensada para control de procesos y adquisición en la industria manufacturera. | [![OPC UA](https://img.shields.io/nuget/dt/NewLife.OpcUa?style=flat-square&logo=nuget&label=OPC%20UA)](https://www.nuget.org/packages/NewLife.OpcUa) [![OPC DA](https://img.shields.io/nuget/dt/NewLife.OpcDa?style=flat-square&logo=nuget&label=OPC%20DA)](https://www.nuget.org/packages/NewLife.OpcDa) |
| [NewLife.BACnet](https://github.com/NewLifeX/NewLife.BACnet) | Pila del protocolo de automatización de edificios BACnet/IP: implementación totalmente administrada con descubrimiento de dispositivos, lectura y escritura de propiedades, suscripción a cambios COV y tratamiento de alarmas; dispone de cliente y servidor y puede actuar como controlador de plataformas IoT. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.BACnet?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.BACnet) |
| [NewLife.LoRa](https://github.com/NewLifeX/NewLife.LoRa) | Pila completa de servidores de red y de aplicación LoRaWAN: implementada en C# puro, conecta puertas de enlace Semtech y realiza el registro OTAA/ABP, la programación de enlaces descendentes Class A/C y la persistencia de datos. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.LoRa?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.LoRa) |
| [ZeroIoT](https://github.com/NewLifeX/ZeroIoT) | Plataforma IoT ligera y puerta de enlace de borde: recoge datos de dispositivos con los controladores de NewLife.IoT, los comunica por HTTP/MQTT y transmite órdenes de control; puede usarse como base para plataformas personalizadas. | — |
| **Telemática vehicular** | | |
| [NewLife.JT808](https://github.com/NewLifeX/NewLife.JT808) | Cadena completa de localización y supervisión vehicular JT/T 808: cubre las tres versiones del protocolo (2011, 2013 y 2019) y más de 70 cuerpos de mensaje, e incluye puerta de enlace TCP, gestión web y servicios de consumo. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT808?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT808) |
| [NewLife.JT809](https://github.com/NewLifeX/NewLife.JT809) | Protocolo de interconexión entre plataformas regulatorias JT/T 809: proporciona cliente y servidor para plataformas de supervisión de transporte de nivel superior e inferior, admite cifrado del enlace y cubre las tres versiones 2011/2013/2019 de mensajes de negocio. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT809?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT809) |
| [NewLife.JT1078](https://github.com/NewLifeX/NewLife.JT1078) | Protocolo de vídeo a bordo JT/T 1078: analiza RTP y lo remultiplexa a FLV/fMP4; ofrece acceso TCP/UDP, transmisión en directo por HTTP/WebSocket y reproducción de grabaciones. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT1078?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT1078) |
| **Componentes de dominio** | | |
| [NewLife.Office](https://github.com/NewLifeX/NewLife.Office) | Biblioteca de documentos de oficina de código abierto para .NET: lee y escribe Excel, Word, PPT, PDF y otros formatos sin dependencias externas, y ofrece instantáneas estructurales y parches por anclas para la edición asistida por IA. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Office?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Office) |
| [NewLife.Audio](https://github.com/NewLifeX/NewLife.Audio) | Biblioteca multiplataforma de procesamiento de audio para .NET: prioriza la implementación totalmente administrada de códecs, DSP, preprocesamiento de voz y lectura y escritura de contenedores, con una cadena de señal que se puede combinar libremente. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Audio?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Audio) |
| [NewLife.Video](https://github.com/NewLifeX/NewLife.Video) | Biblioteca de vídeo .NET para supervisión IoT y streaming en tiempo real: organiza códecs, contenedores y envío de flujos mediante una API a nivel de fotograma, y cubre escenarios como ONVIF y GB/T 28181. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Video?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Video) |
| [NewLife.Map](https://github.com/NewLifeX/NewLife.Map) | Unifica los servicios geográficos de Baidu, AMap, Tencent, Tianditu y otros mediante una sola interfaz IMap, con conversión de coordenadas y protección por circuit breaker para varias claves; cambiar de proveedor no requiere modificar el código de negocio. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Map?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Map) |
| [NewLife.IP](https://github.com/NewLifeX/NewLife.IP) | Biblioteca de geolocalización IPv4 para servidores: sin conexión realiza búsquedas binarias sobre memoria mapeada para evitar cargar toda la tabla, en línea es opcional y usa caché, y los archivos de datos se actualizan automáticamente. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IP?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IP) |
| [NewLife.Holiday](https://github.com/NewLifeX/NewLife.Holiday) | Biblioteca sin conexión de festivos chinos para control de asistencia, turnos y facturación: incluye los calendarios de vacaciones y días de ajuste laboral de cada año, puede calcular años futuros y añade el calendario lunar y los veinticuatro términos solares. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Holiday?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Holiday) |
| **Herramientas y productos** | | |
| [CrazyCoder](https://github.com/NewLifeX/XCoder) | Caja de herramientas sin conexión y multiplataforma para desarrolladores y operaciones: reúne generación de código, depuración de redes y dispositivos industriales, cifrado y descifrado, expresiones regulares y procesamiento de texto, entre otras capacidades habituales. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCoder?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCoder) |
| [NewLife.UnitTest](https://github.com/NewLifeX/NewLife.UnitTest) | Biblioteca para controlar el orden de ejecución de pruebas xUnit: permite ejecutarlas en el orden del código fuente o establecer prioridades con el atributo TestOrder, para que las pruebas con dependencias se ejecuten según lo esperado. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UnitTest?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UnitTest) |
| [XProxy](https://github.com/NewLifeX/XProxy) | Host de servidor proxy: un solo proceso aloja a la vez reenvío de puertos NAT, proxy HTTP directo e inverso; puede instalarse como servicio del sistema y admite recarga en caliente de la configuración y NativeAOT. | — |
| [GitCandy](https://github.com/NewLifeX/GitCandy) | Plataforma Git autoalojada lista para usar: admite repositorios públicos y privados, permisos de equipo y personales en dos niveles, y ofrece navegación de código, revisión con Blame y auditoría de operaciones. | — |
| [LuckyClover](https://github.com/NewLifeX/LuckyClover) | Instalador del entorno de ejecución .NET que puede iniciarse desde hosts antiguos: elige automáticamente la versión LTS/STS según el sistema y la instala de forma silenciosa, incluso en Windows y Linux antiguos. | — |

> Las insignias corresponden al paquete NuGet principal de cada proyecto; OPC muestra juntos los dos paquetes UA y DA, y los demás paquetes de temas, extensiones y satélites figuran en su página de NuGet. Los demás componentes no incluidos en la tabla (extensiones de Office, controladores de protocolo, temas de interfaz, etc.) están en la [organización NewLifeX](https://github.com/NewLifeX) y en [newlifex.com](https://newlifex.com).

## Equipo

<img src="https://newlifex.com/logo.png" width="48" align="right" alt="NewLife" />

El equipo NewLife se fundó en 2002 y lleva más de veinte años dedicado al ecosistema tecnológico .NET, Internet de las Cosas e IA. Lidera cerca de cien proyectos de código abierto, de los cuales 48 son proyectos principales recogidos en el mapa del ecosistema, y se guía por el lema «en el aprendizaje no hay antigüedad: quien domina es maestro».

Los proyectos de código abierto abarcan sectores como energía eléctrica, logística y paquetería, salud, electrónica automotriz, control industrial, educación, comercio electrónico transfronterizo, gestión empresarial, Internet, big data y tecnología de la información de innovación nacional, y ofrecen a estos sectores soluciones integradas de software y hardware.

Los componentes de código abierto acumulan <!--nuget-total:start-->6.97M<!--nuget-total:end--> descargas en NuGet (cómputo de todo el ecosistema, a fecha de 2026-12).

Sitio web: https://newlifex.com · Organización de código abierto: https://github.com/NewLifeX · NuGet: https://www.nuget.org/profiles/newlife

<details>
<summary>Cuenta oficial de WeChat: 智能大石头 (escanea para seguir)</summary>

![智能大石头](https://newlifex.com/stone.jpg)

</details>

## Licencia

Este proyecto se distribuye bajo la licencia [MIT](LICENSE).
