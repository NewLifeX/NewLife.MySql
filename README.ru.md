# NewLife.MySql — Чистый C# высокопроизводительный драйвер MySQL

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
🌐 [English](README.md) | [简体中文](README.zh-CN.md) | [繁體中文](README.zh-TW.md) | [Español](README.es.md) | [Deutsch](README.de.md) | [日本語](README.ja.md) | [Français](README.fr.md) | [Português](README.pt.md) | [한국어](README.ko.md) | [العربية](README.ar.md)
<!-- lang:end -->

**NewLife.MySql** — это драйвер клиента MySQL на чистом C# от команды NewLife. Построенный на стандартных интерфейсах ADO.NET, он реализует протокольный уровень MySQL (Protocol Version 10) напрямую поверх TCP. Он зависит только от `NewLife.Core`, обеспечивая **нулевые сторонние зависимости**, **настоящую сквозную асинхронность** и **лицензию MIT**, чтобы коммерческое использование было беззаботным.

Его **конвейерное пакетное выполнение** (Pipeline) сокращает пакетную запись 1 000 строк с 2 473 мс до 70 мс в локальных тестах (35× относительно построчной базовой линии с autocommit); выигрыш растёт с размером пакета и задержкой сети, что делает его подходящим для массовых операций и сценариев импортозамещения (信创).

---

## Цели дизайна

| Цель | Описание |
|------|------|
| **Лёгкость и минимализм** | Только стандартные для ADO.NET CRUD, транзакции, параметризованные запросы, хранимые процедуры и пакетные операции |
| **Высокая производительность** | Никаких лишних выделений памяти (`ArrayPool` / `OwnerPacket`), настоящий асинхронный ввод-вывод, конвейерное пакетное выполнение |
| **Полностью отечественный (китайский) стек** | Код ядра полностью контролируется самостоятельно, под лицензией MIT без обязательств copyleft, подходит для сред 信创 |
| **Дружелюбность к большим данным** | Словарные наборы параметров / привязка массивов / конвейеризация / многострочные VALUES / DbBatch — от десятков тысяч до миллионов строк |
| **Широкая совместимость** | `net45` ~ `net11` во всех версиях, MySQL 5.x ~ 9.0+, совместимость с OceanBase / TiDB / Doris / Aurora / CloudSQL, поддержка NativeAOT на `net8.0+` |

## Ключевые возможности

| Возможность | Описание |
|------|------|
| Управление соединениями | MySQL 5.x / 8.0 / 9.0+, несколько методов аутентификации: `mysql_native_password` + `caching_sha2_password` + `authentication_webauthn` |
| Unix Socket | Поддержка локальных подключений через Unix Domain Socket без накладных расходов TCP |
| Протокол сжатия | Поддержка сжатой передачи zlib (`UseCompression`) и zstd через необязательный пакет `NewLife.MySql.Zstd` |
| Выполнение запросов | `ExecuteReader` / `ExecuteScalar` / `ExecuteNonQuery`, полный набор интерфейсов ADO.NET |
| Параметризованные запросы | Клиентская подстановка параметров с синтаксисом `@parameter-name` и автоматическим экранированием для защиты от инъекций |
| Подготовленные выражения | `Prepare()` использует бинарный протокол `COM_STMT_PREPARE`, есть необязательный глобальный переключатель `UseServerPrepare` |
| Пакетные операции | `ExecuteBatch` / `ExecuteArrayBatch` / конвейеризация / многострочные VALUES / DbBatch / `MySqlBulkCopy` |
| Конвейерное выполнение | `Pipeline=true` — пакетная отправка и приём с одним сетевым round trip; 35× на пакетах из 1 000 строк в локальных тестах, выигрыш растёт с размером пакета и задержкой |
| Транзакции | `BeginTransaction` / `Commit` / `Rollback`, четыре уровня изоляции, автоматический откат |
| Хранимые процедуры | `CommandType.StoredProcedure`, поддержка параметров IN/OUT |
| SSL/TLS | `SslMode=Preferred/Required`, поддержка TLS 1.2/1.3 |
| Пул соединений | Включён по умолчанию, отдельный пул для каждой строки подключения, настраиваемое время жизни и проверка простоя, автоматические проверки работоспособности и переработка соединений |
| Асинхронные методы | Полная цепочка `async/await`: `OpenAsync` / `ExecuteReaderAsync` / `ReadAsync` и т. д. |
| Запросы схемы | Метаданные Tables / Columns / Indexes / Databases, плюс расширенные запросы индексов и внешних ключей |
| DbDataSource | `MySqlDataSource` в стиле .NET 7+, поддерживает внедрение зависимостей |
| Трассировка | Встроенная инструментация `ActivitySource` (имя источника `NewLife.MySql`), создающая спаны Open / Execute / Commit / Rollback по стабильным семантическим соглашениям OpenTelemetry, без накладных расходов при отсутствии подписчиков |
| DbBatch | Стандартный пакетный API ADO.NET из .NET 6+ |
| Пространственные данные | Типы Geometry MySQL, оболочка WKB `MySqlGeometry` |
| EF Core | Поддерживается отдельным пакетом `NewLife.MySql.EntityFrameworkCore` |
| Интеграция с XCode | Автоматическая регистрация через `MySqlClientFactory`, бесшовная работа с ORM XCode |

---

## Ключевые преимущества

### 🚀 Конвейерное пакетное выполнение (Pipeline)

Инновационный конвейерный режим на основе бинарного протокола `COM_STMT_PREPARE + COM_STMT_EXECUTE`:

- **Этап 1**: собрать и отправить все пакеты EXECUTE сразу, выполняя flush только для последнего пакета
- **Этап 2**: последовательно прочитать все ответы OK/Error, накапливая число затронутых строк
- Стек TCP объединяет мелкие пакеты (алгоритм Нагла), поэтому получается всего один сетевой round trip

**Измеренные данные** (.NET 10 + MySQL 8.0.26 localhost, конвейеризация + транзакция против построчной базовой линии с autocommit):

| Сценарий | Построчная базовая линия | Pipeline(tx) | Ускорение |
|------|------:|------:|------:|
| INSERT на 100 строк | 244ms | 20ms | 12.2× |
| INSERT на 1 000 строк | 2 473ms | 70ms | **35.3×** |

**Данные по трём драйверам** (пакетные операции на 10 000 строк):

| Операция | NewLife конвейер + привязка массивов (tx) | MySql.Data подготовленный цикл (tx) | MySqlConnector подготовленный цикл (tx) |
|------|------:|------:|------:|
| INSERT | 814ms | 1 089ms | 1 135ms |
| UPDATE | 856ms | 1 151ms | 1 196ms |
| DELETE | 816ms | 1 091ms | 1 126ms |

> Уже на тысячах строк достигается ускорение **35×** в локальной сети; выигрыш растёт с размером пакета и задержкой. У MySql.Data и MySqlConnector нет эквивалентного API привязки массивов/конвейера, поэтому их цифры получены циклом подготовленных команд внутри транзакции; пути многооператорных `MySqlBatch`/`AllowBatch` в этот тест не входят. Подробные данные и методика — в [Отчёте о тестировании производительности](Doc/性能测试报告.md).

### 📊 Путь чтения и компромиссы

**Производительность чтения** (10 000 строк, мс, меньше — лучше; NewLife использует встроенные `ReadTableAsync`/`ReadModelsAsync`, а два других — общий помощник NewLife `DbTable` поверх своих читателей ADO.NET):

| Сценарий | NewLife | MySql.Data | MySqlConnector | Примечание |
|------|------:|------:|------:|------|
| Массовое чтение (BulkRead) | **6.61** | 9.11 | 6.98 | на 5% ниже MySqlConnector, на 27% ниже MySql.Data |
| Заполнение DbTable | **6.67** | 22.34 | 6.95 | на 4% ниже MySqlConnector, на 70% ниже MySql.Data |
| Отображение сущностей (ReadModels) | **6.72** | 24.38 | 10.01 | на 33% ниже MySqlConnector, на 72% ниже MySql.Data |
| Построчный точечный запрос | 1,181 | 1,374 | **1,141** | на 3,5% выше MySqlConnector, на 14% ниже MySql.Data |

> MySqlConnector — зрелый высокопроизводительный драйвер и отличный выбор общего назначения; эти цифры получены в одной локальной среде и должны быть проверены на вашей схеме и сети. Полная методика: [Отчёт о тестировании производительности](Doc/性能测试报告.md).

**Как выбрать драйвер**

| Если ваш приоритет... | Рекомендуемый драйвер |
|------|------|
| Большой объём пакетного DML, встроенное отображение сущностей, цели net45 или адаптация к отечественным БД | NewLife.MySql |
| Самое большое сообщество и экосистема ORM/инструментов при отличной общей производительности | MySqlConnector |
| Коммерческая поддержка Oracle и официальная сертификация | MySql.Data |

Все три драйвера подходят для production. Различия в бенчмарках зависят от оборудования, сети, схемы и нагрузки.

### 🔧 Шесть вариантов пакетных операций

| Вариант | API | Сценарий применения |
|------|-----|---------|
| Наборы параметров в словаре | `ExecuteBatch` | Динамические параметры, задаваемые коллекцией |
| Привязка массива значений | `ExecuteBatchValues` | Массовый импорт (внутри `MySqlBulkCopy`), без выделения объектов словарей и параметров |
| Привязка массива | `ExecuteArrayBatch` | Массовые DML-операции в стиле Oracle |
| Конвейеризация | `Pipeline=true` | Десятки и сотни тысяч строк, межцентровый обмен |
| Многострочные VALUES | Конкатенация SQL | Чистые пакеты INSERT |
| DbBatch (.NET 6+) | `CreateBatch` | Смешанные пакеты разных SQL-выражений |

### 🛡️ Нулевые сторонние зависимости

Зависит только от `NewLife.Core` (тоже от команды NewLife), под лицензией MIT без обязательств copyleft, для беззаботного коммерческого использования; подходит для сред 信创 и сценариев со строгим аудитом безопасности.

### ⚡ Экстремальные оптимизации производительности

- `ArrayPool<T>` + `OwnerPacket` — никаких лишних выделений памяти
- Полностью пулированные `Pool.StringBuilder` / `Pool.MemoryStream`
- Полная цепочка `async/await`, без антипаттерна `sync-over-async`
- Компактный разбор протокола, читаются только необходимые поля

### 🌐 Широкая совместимость

- **Платформы**: `net45` / `net461` / `netstandard2.0` / `netstandard2.1` / `net6.0` / `net8.0` / `net10.0` / `net11.0`
- **NativeAOT**: `net8.0+` поддерживает тримминг и NativeAOT (`IsAotCompatible`, есть smoke-тест `AotSmoke` и CI-матрица RID + режимов тримминга для защиты от регрессий; обязательны win-x64 / linux-x64 / linux-arm64; тримминг partial/full и LoongArch linux-la64 находятся в периоде наблюдения), см. [Оценку совместимости с AOT](Doc/AOT兼容性评估.md)
- **MySQL**: 5.5 ~ 9.0+, `mysql_native_password` + `caching_sha2_password`
- **Совместимые базы данных**: OceanBase, TiDB, Doris (автоопределение), Aurora / CloudSQL (облачные базы данных), MariaDB (базово)
- **Условная компиляция**: автоматический выбор оптимальной реализации для каждой платформы

---

## Сравнение возможностей

Все три драйвера активно поддерживаются и подходят для production. «—» означает отсутствие встроенного эквивалента, а не невозможность реализации. Возможности сверены с исходным кодом и документацией проектов (2026-11).

| Возможность | NewLife.MySql | MySqlConnector | MySql.Data (Oracle) |
|------|:---:|:---:|:---:|
| **Сопровождение / сообщество** | Команда NewLife, фокус на экосистеме | Открытое сообщество, широкое adoption | Oracle, коммерческая поддержка |
| **Лицензия** | **MIT** | MIT | GPLv2 + исключение FOSS или коммерческая лицензия |
| **Зависимости пакета** | **1** (NewLife.Core) | 1~4 (зависит от цели) | 5~6 |
| **Целевые платформы** | net45~net11 | net462~net11 | net462~net11 |
| **Настоящий асинхронный ввод-вывод** | ✅ | ✅ | ✅ (8.0.33+) |
| **Конвейерный пакет подготовленных команд** | ✅ `Pipeline` + привязка массивов | — (`MySqlBatch` объединяет команды) | — (`AllowBatch` несколько операторов) |
| **Пакет с наборами параметров-словарей** | ✅ | — | — |
| **Пакетная привязка массива** | ✅ | — | — |
| **DbBatch (.NET 6+)** | ✅ | ✅ | — |
| **DbDataSource (.NET 7+)** | ✅ | ✅ | — |
| **DataAdapter** | ✅ | ✅ (только синхронный) | ✅ |
| **Массовый импорт** | ✅ MySqlBulkCopy | ✅ MySqlBulkCopy | ✅ MySqlBulkLoader |
| **Аутентификация WebAuthn** | ✅ | — | ✅ |
| **Unix Socket** | ✅ | ✅ | ✅ |
| **Сжатие** | ✅ zlib + опционально zstd | ✅ zlib; zstd в .NET 11 | ✅ zlib |
| **Трассировка OpenTelemetry** | ✅ встроенная | ✅ встроенная | ✅ отдельный пакет (8.1+) |
| **EF Core / EF6** | ✅ оба, собственная разработка | ✅ EF Core через Pomelo | ✅ официальный |
| **NativeAOT (net8.0+)** | ✅ | ✅ | — |
| **Интеграция с ORM XCode** | ✅ | — | — |
| **Автоопределение отечественных БД (OceanBase/TiDB/Doris)** | ✅ | — (можно использовать как MySQL-совместимую) | — (можно использовать как MySQL-совместимую) |

> Количество зависимостей взято из метаданных NuGet (2026-11). Меньше зависимостей — проще аудит безопасности; больше зависимостей может дать дополнительные возможности. Полный анализ возможностей и архитектуры см. в разделе [Архитектура](Doc/架构设计.md) и [Анализ конкурентов](Doc/竞品分析报告.md).

---

## Установка

```shell
dotnet add package NewLife.MySql
```

```xml
<PackageReference Include="NewLife.MySql" Version="1.0.*" />
```

Для сжатия zstd дополнительно установите необязательный пакет и выберите алгоритм:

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

## Быстрый старт

### Строка подключения

```
Server=localhost;Port=3306;Database=mydb;User Id=root;******;
```

| Параметр | Псевдонимы | По умолчанию | Описание |
|------|------|--------|------|
| Server | DataSource, Data Source | - | Адрес сервера |
| Port | - | 3306 | Номер порта |
| Database | - | - | Имя базы данных |
| UserID | Uid, User Id, User | - | Имя пользователя |
| Password | Pass, Pwd | - | Пароль |
| ConnectionTimeout | Connection Timeout | 15 | Тайм-аут подключения (секунды) |
| CommandTimeout | Default Command Timeout | 30 | Тайм-аут команды (секунды) |
| SslMode | Ssl Mode | Preferred | Режим SSL (None/Preferred/Required/VerifyCA/VerifyFull/VerifyIdentity) |
| UseServerPrepare | Use Server Prepare | false | Глобальный переключатель подготовки на сервере |
| Pipeline | Pipelining | false | Переключатель конвейерного выполнения |

### Открытие соединения

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=mydb;User Id=root;******;");
conn.Open();
// The connection is closed automatically and returned to the pool when the using scope ends
```

### Запрос набора результатов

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

### Запрос скалярного значения

```csharp
using var cmd = new MySqlCommand(conn, "SELECT COUNT(*) FROM users");
var count = cmd.ExecuteScalar();
```

### Выполнение DML

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES('Tom', 25)");
var affectedRows = cmd.ExecuteNonQuery();

// Shortcut
var rows = conn.ExecuteNonQuery("DELETE FROM logs WHERE created < '2024-01-01'");
```

---

## Параметризованные запросы

Используйте синтаксис `@parameter-name` для привязки параметров; значения экранируются автоматически, что предотвращает инъекции:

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

**Поддерживаемые типы параметров**:

| Тип .NET | Пример SQL-литерала |
|-----------|---------------|
| `String` | `'hello'` (специальные символы экранируются автоматически) |
| `Int32` / `Int64` и другие числовые типы | `42` |
| `Boolean` | `1` или `0` |
| `DateTime` | `'2025-07-01 12:30:00'` |
| `Byte[]` | `X'CAFE'` |
| `MySqlGeometry` | Геометрические данные в формате WKB |
| `Guid` | `'01234567-89ab-cdef-...'` |
| `Enum` | Преобразуется в число |
| `null` / `DBNull.Value` | `NULL` |

---

## Транзакции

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

Поддерживаются четыре уровня изоляции: `ReadUncommitted` / `ReadCommitted` / `RepeatableRead` (по умолчанию) / `Serializable`

```csharp
using var tr = conn.BeginTransaction(IsolationLevel.ReadCommitted);
```

Если транзакция освобождается без фиксации или отката, откат выполняется автоматически.

---

## Хранимые процедуры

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

## Подготовленные выражения

Используйте `Prepare()` для компиляции SQL на сервере; последующие выполнения идут по бинарному протоколу:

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

Включить это глобально можно через строку подключения, тогда каждый параметризованный запрос автоматически использует бинарный протокол:

```
UseServerPrepare=true;
```

---

## Пакетные операции

### Вариант A: наборы параметров в словаре

Выполнение одного и того же SQL с несколькими наборами привязанных параметров; подготовка внутри выполняется автоматически:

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

### Вариант B: привязка массивов (в стиле Oracle)

Задайте значения параметров массивами и укажите количество выполнений:

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES(@name, @age)");
cmd.Parameters.AddWithValue("name", new[] { "Alice", "Bob", "Charlie" });
cmd.Parameters.AddWithValue("age", new[] { 25, 30, 22 });

var totalAffected = cmd.ExecuteArrayBatch(3);
// or await cmd.ExecuteArrayBatchAsync(3);
```

### Вариант C: конвейерное выполнение

Включите `Pipeline=true` в строке подключения, чтобы отправлять и принимать данные пакетами всего за один сетевой round trip:

```csharp
var connStr = "Server=localhost;Database=mydb;User Id=root;******;Pipeline=true;";
using var conn = new MySqlConnection(connStr);
conn.Open();

using var cmd = new MySqlCommand(conn, "UPDATE users SET age=@age WHERE name=@name");
cmd.Parameters.AddWithValue("age", agesArray);    // Int32[10000]
cmd.Parameters.AddWithValue("name", namesArray);   // String[10000]
var totalAffected = cmd.ExecuteArrayBatch(10000);
```

Конвейеризация работает для INSERT / UPDATE / DELETE и может сочетаться со словарными наборами параметров или привязкой массивов. Чем выше сетевая задержка (например, между центрами обработки данных), тем больше выигрыш.

### Вариант D: многострочные VALUES

```csharp
var sql = "INSERT INTO users(name, age) VALUES('Alice', 25), ('Bob', 30), ('Charlie', 22)";
conn.ExecuteNonQuery(sql);
```

### Вариант E: API DbBatch (.NET 6+)

```csharp
var batch = conn.CreateBatch();
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X1', 10)"));
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X2', 20)"));
batch.BatchCommands.Add(new MySqlBatchCommand("UPDATE users SET age = age + 1 WHERE name = 'X1'"));

using var reader = batch.ExecuteReader();
```

---

## Поддержка EF Core

Пакет `NewLife.MySql.EntityFrameworkCore` предоставляет провайдер базы данных EF Core с поддержкой .NET 6 / .NET 8 / .NET 10 / .NET 11.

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

**Поддерживаемые возможности**:

| Возможность | Описание |
|------|------|
| Сопоставление типов | Int / Long / String / DateTime / Decimal / Guid / Boolean / Byte[] |
| Трансляция запросов | LINQ → синтаксис MySQL (обратные кавычки, LIMIT/OFFSET) |
| Трансляция методов | Contains / StartsWith / EndsWith / ToUpper / ToLower / Trim / Replace / Substring / Length |
| Трансляция членов | DateTime.Year / Month / Day / Hour / Minute / Second |
| Поддержка миграций | CreateTable / AlterColumn / AddColumn / DropColumn / RenameTable / CreateIndex / DropIndex |
| Стратегия генерации значений | Первичные ключи-идентификаторы AUTO_INCREMENT |

---

## Шифрованные соединения SSL/TLS

```csharp
// Encrypt if the server supports it, otherwise use plaintext
var connStr = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Preferred;";

// Require encryption; throw if the server does not support it
var connStr2 = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Required;";
```

| SslMode | Поведение |
|---------|------|
| `None` / `Disabled` | Не использовать SSL |
| `Preferred` | Предпочитать шифрование, при отсутствии поддержки переходить на открытый текст (по умолчанию) |
| `Required` | Требовать шифрование |
| `VerifyCA` / `VerifyFull` / `VerifyIdentity` | Проверяет цепочку сертификатов и имя хоста; при несовпадении выбрасывает исключение |

---

## Запросы метаданных схемы

```csharp
var databases = conn.GetSchema("Databases");  // Database list
var tables = conn.GetSchema("Tables");         // Table list
var columns = conn.GetSchema("Columns");       // Column information
var indexes = conn.GetSchema("Indexes");       // Index information
```

---

## Асинхронные методы

Все основные операции поддерживают асинхронные версии:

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

## Трассировка (OpenTelemetry)

В драйвер встроена инструментация `ActivitySource` (имя источника `NewLife.MySql`), создающая спаны четырёх видов: `Open` (соединение), `Execute` (команда, охватывающая время жизни reader), `Commit` / `Rollback` (транзакции). Атрибуты соответствуют стабильным семантическим соглашениям OpenTelemetry для баз данных (`db.system.name` / `db.query.text` / `server.address` / `error.type` и т. д.). OpenTelemetry SDK предоставляет потребитель; драйвер не добавляет зависимостей:

```csharp
using var tracerProvider = Sdk.CreateTracerProviderBuilder()
    .AddSource("NewLife.MySql")
    .AddOtlpExporter()
    .Build();
```

- **Область действия**: `net6.0` и выше; на более низких версиях и при отсутствии подписчиков — no-op без накладных расходов
- **Замечание о приватности**: `db.query.text` записывает текст команды; предпочитайте параметризованные запросы, чтобы литералы не попадали в телеметрию

---

## Пул соединений

Пул соединений включён по умолчанию и не требует дополнительной настройки. Каждая уникальная строка подключения соответствует своему независимому пулу.

- Соединения берутся из пула автоматически при открытии
- Соединения возвращаются автоматически при закрытии (TCP-соединение не разрывается)
- Некорректные соединения удаляются автоматически
- Новые соединения создаются по требованию
- **Автоматическое переподключение после обрыва сети**: при обнаружении разорванного соединения выполняется автоматический повтор, что повышает стабильность в долгоживущих сценариях

### Параметры пула соединений

| Параметр | По умолчанию | Описание |
|------|--------|------|
| MinPoolSize | 0 | Минимальное количество соединений |
| MaxPoolSize | 100 | Максимальное количество соединений |
| ConnectionLifeTime | 0 | Время жизни соединения (секунды); 0 означает, что срок не истекает |
| ConnectionIdleTime | 300 | Тайм-аут простоя (секунды); по его истечении соединения изымаются |
| ValidationInterval | 30 | Интервал проверки простоя (секунды) |
| PoolExpireTime | 600 | Время простоя всего пула до истечения (секунды); `0` отключает очистку |

```csharp
var connStr = "Server=localhost;Database=mydb;...;MinPoolSize=5;MaxPoolSize=50;ConnectionLifeTime=3600;";
```

---

## Интеграция с ORM XCode

Автоматически регистрируется как драйвер MySQL для XCode через `MySqlClientFactory`:

```csharp
using XCode.DataAccessLayer;

DAL.AddConnStr("mysql", "Server=localhost;Database=mydb;User Id=root;******;", null, "MySql");

var dal = DAL.Create("mysql");
var tables = dal.Tables;
```

---

## Переключение баз данных

### ChangeDatabase (рекомендуется)

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=db1;...");
conn.Open();
conn.ChangeDatabase("db2"); // Internally Close + Reopen
```

> ⚠️ Переключение посреди транзакции не поддерживается (транзакция теряется); создавайте отдельное соединение для каждой базы данных.

### SqlClient.SetDatabaseAsync (низкоуровневый API)

```csharp
await conn.Client.SetDatabaseAsync("information_schema"); // COM_INIT_DB
```

Соединение не закрывается; переключается только текущая база данных на сервере, что подходит для временных сценариев запросов.

---

## Поддержка OceanBase / TiDB

Драйвер автоматически определяет тип базы данных по строке версии в пакете рукопожатия; способ подключения полностью совпадает с MySQL:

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

Базовый SQL, транзакции, параметризованные запросы и пакетные операции полностью совместимы.

---

## Целевые платформы

| Платформа | Описание |
|------|------|
| `net45` / `net461` | .NET Framework, совместимость с унаследованными проектами |
| `netstandard2.0` / `netstandard2.1` | Кроссплатформенность, поддержка асинхронного Dispose |
| `net6.0` | Дополнительно поддерживает API DbBatch |
| `net10.0` / `net11.0` | Новейший .NET, оптимальная производительность |

---

## Развёртывание NativeAOT

На целевых платформах `net8.0+` драйвер прошёл реальную проверку публикации NativeAOT (локальные измерения и CI на win-x64 и linux-x64; все 27 smoke-сценариев пройдены с 0 предупреждений ILC, а путь маппинга сущностей выполняется с `IsDynamicCodeSupported=False`). Публикация нативных бинарников **не требует патчей на стороне вызывающего кода**; CI непрерывно защищает от регрессий по матрице RID (win-x64 / linux-x64 / linux-arm64 / win-arm64 / osx-x64 / osx-arm64 / musl, а также smoke-тест LoongArch linux-la64 под эмуляцией QEMU) и по режимам тримминга (`TrimMode=partial` и `full`; для двух последних групп — период наблюдения):

```xml
<PropertyGroup>
  <PublishAot>true</PublishAot>
</PropertyGroup>
```

```powershell
dotnet publish -c Release -r linux-x64
```

| Пункт | Содержание |
|------|------|
| Область | `net8.0+`; для `net6.0` требуется экспериментальный переключатель, более ранние платформы не поддерживаются |
| Проверенные возможности | Подключение и аутентификация (включая атрибуты соединения при рукопожатии), синхронные и асинхронные запросы, подготовка на сервере, пакетные операции (словарь/массив/массив значений/конвейер), транзакции, хранимые процедуры, метаданные схемы, DbDataSource, DataAdapter, MySqlBulkCopy, протокол сжатия, подписка на binlog, трассировка |
| Примечания | Семейство `MySqlDataAdapter` Fill/FillSchema/Update снабжено аннотациями `RequiresUnreferencedCode` (аналогично `DbDataAdapter`); приложения с триммингом объявляют ответственность за сохранение кода в месте вызова согласно семантике System.Data. Маппинг сущностей (`ReadModelsAsync<T>`) ветвится во время выполнения: `Expression.Compile` в JIT, рефлексия в сборках NativeAOT/с триммингом — ни одному из путей не нужен интерпретатор |
| Режимы тримминга | Помимо NativeAOT с полным триммингом, проверен `PublishTrimmed=true` с `TrimMode=partial` по умолчанию в .NET 8 (без предупреждений IL, smoke-тест проходит); см. задание `native-smoke-trim` в CI |
| Мобильные устройства | iOS требует AOT, а публикация в магазине Android по умолчанию использует тримминг; пример `MobileSmoke` можно запустить с `-p:MobileSmokeLinkMode=SdkOnly`, чтобы проверить реальный тримминг линкера |
| Подробная оценка | [Оценка совместимости с AOT](Doc/AOT兼容性评估.md) |

---

## Примечания

1. **Версия MySQL**: поддерживаются 5.x и выше, рекомендуется 8.0+
2. **Кодировка символов**: по умолчанию UTF-8
3. **ChangeDatabase**: реализован через Close/Reopen; переключение посреди транзакции не поддерживается, используйте отдельное соединение
4. **Конвейерное выполнение**: только для пакетных DML-операций, не для запросов SELECT

---

## Связанная документация

| Документ | Описание |
|------|------|
| [Требования](Doc/需求文档.md) | Видение, ключевые цели, направления возможностей |
| [Список функций](Doc/功能清单.md) | Трёхмерное отслеживание статуса реализации/тестирования/комментариев |
| [Архитектура](Doc/架构设计.md) | Обзор архитектуры, реализация протокола, выбор технологий, проектные решения, сравнение драйверов |
| [Отчёт о тестировании производительности](Doc/性能测试报告.md) | Подробные данные бенчмарков для пакетной записи и путей чтения |
| [Анализ конкурентов](Doc/竞品分析报告.md) | Сравнение возможностей, позиционирования, сильных и слабых сторон |
| [Журнал изменений (中文)](Doc/ChangeLog.md) | Китайский журнал релизов |
| [Журнал изменений (EN)](Doc/ChangeLog.en.md) | Английский журнал релизов |
| [README на упрощённом китайском](README.zh-CN.md) | Китайская документация, поддерживаемая в том же выпуске, что и эта английская версия |
| [Руководство по миграции: MySql.Data → NL](Doc/迁移指南_MySqlData.md) | Шаги и замечания по миграции с официального драйвера Oracle |
| [Руководство по миграции: MySqlConnector → NL](Doc/迁移指南_MySqlConnector.md) | Шаги и замечания по миграции с популярного community-драйвера |

## Карта экосистемы

Экосистема NewLife организована по уровням зависимостей: каждый проект версионируется и выпускается независимо. Приведённая ниже карта дословно совпадает во всех репозиториях NewLife; каждый проект ссылается на репозиторий с исходным кодом и соответствующий пакет NuGet.

| Проект | Что делает | Загрузки |
| --- | --- | --- |
| **Базовый слой** | | |
| [NewLife.Core](https://github.com/NewLifeX/X) | Базовая библиотека экосистемы NewLife: логирование, конфигурация, кэширование, сетевые функции, сериализация, планировщик задач и APM-трассировка в одном наборе, сочетающем высокую производительность с минимальными выделениями памяти. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Core?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Core) |
| [NewLife.XCode](https://github.com/NewLifeX/NewLife.XCode) | Высокопроизводительное промежуточное ПО для данных на .NET: многоуровневый кэш, автоматическое секционирование таблиц и баз данных и строго типизированные запросы позволяют работать с таблицами в десятки миллиардов строк; поддерживаются десятки СУБД. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCode?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCode) |
| [NewLife.Net](https://github.com/NewLifeX/NewLife.Net) | Высокопроизводительная библиотека сетевого взаимодействия для .NET с поддержкой TCP/UDP и SRMP: на одной машине измерено 1,77 млн pps и 4 млн долгоживущих TCP-соединений. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Net?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Net) |
| [NewLife.Remoting](https://github.com/NewLifeX/NewLife.Remoting) | Единая платформа удалённого взаимодействия для .NET: на базе SRMP, HTTP и WebSocket реализованы RPC, потоковая передача, доставка команд устройствам и автоматическое обновление. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Remoting?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Remoting) |
| [NewLife.Agent](https://github.com/NewLifeX/NewLife.Agent) | Кроссплатформенная сервисная платформа для длительно работающих .NET-приложений: устанавливает программу как системную службу и централизованно обеспечивает запуск, остановку, мониторинг, перезапуск и самовосстановление. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Agent?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Agent) |
| [NewLife.Templates](https://github.com/NewLifeX/NewLife.Zero) | Набор шаблонов dotnet new для проектов NewLife: панели администрирования, WebApi, уровень данных, фоновые задачи, системные демоны и сетевые сервисы. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Templates?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Templates) |
| **Хранение данных и обмен сообщениями** | | |
| [NewLife.Redis](https://github.com/NewLifeX/NewLife.Redis) | Высокопроизводительный клиент Redis для .NET: задержка в микросекундах, встроенные пул соединений и очереди сообщений, поддержка Redis в Alibaba Cloud, Tencent Cloud и Huawei Cloud. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Redis?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Redis) |
| [NewLife.RocketMQ](https://github.com/NewLifeX/NewLife.RocketMQ) | Полностью управляемый клиент RocketMQ для .NET: подключение по двум протоколам, Remoting и gRPC, без сторонних зависимостей; совместим с Apache RocketMQ и облачными очередями сообщений разных провайдеров. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.RocketMQ?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.RocketMQ) |
| [NewLife.MQTT](https://github.com/NewLifeX/NewLife.MQTT) | Реализация протокола MQTT без сторонних зависимостей: один пакет предоставляет и клиент, и брокер, охватывает версии 3.1–5.0 и включает кластеризацию, мосты и движок правил. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MQTT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MQTT) |
| [NewLife.NovaDb](https://github.com/NewLifeX/NewLife.NovaDb) | Гибридная база данных на чистом C#: работает во встраиваемом и сетевом режимах; единый движок объединяет реляционное хранилище, временные ряды, очередь сообщений и хранилище «ключ — значение». Для резервной копии и переноса достаточно скопировать папку. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.NovaDb?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.NovaDb) |
| [NewLife.MySql](https://github.com/NewLifeX/NewLife.MySql) | Драйвер MySQL ADO.NET на чистом C# без сторонних зависимостей: конвейерная пакетная запись и асинхронность на всём пути выполнения повышают пропускную способность; поддерживает XCode и EF. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MySql?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MySql) |
| [NewLife.TDengine](https://github.com/NewLifeX/NewLife.TDengine) | Драйвер TDengine ADO.NET на чистом C#: по адресу автоматически выбирает REST, WebSocket или нативный RPC; для первых двух локальные динамические библиотеки не требуются. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.TDengine?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.TDengine) |
| [NewLife.Presto](https://github.com/NewLifeX/NewLife.Presto) | Драйвер ADO.NET на чистом C# без сторонних зависимостей: один пакет поддерживает PrestoDB и Trino, в первую очередь адаптирован к XCode, а также поддерживает EF Core/EF6 в режиме только для чтения. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Presto?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Presto) |
| **Web и распределённые системы** | | |
| [NewLife.Cube](https://github.com/NewLifeX/NewLife.Cube) | Инфраструктура для быстрой разработки административных панелей на .NET: достаточно определить сущности, чтобы получить панель с правами пользователей и стандартным API; встроены SSO, сервер OAuth и мультиарендность. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube) |
| [NewLife.Cube.Vue](https://github.com/NewLifeX/NewLife.Cube/tree/master/NewLife.Cube.Vue) | Интерфейсная тема Cube на Vue 3 и Element Plus: после определения контроллеров и метаданных полей на сервере сразу получаются готовые CRUD-страницы; поддерживаются локальные переопределения и подключение в качестве микрофронтенда. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.Vue?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.Vue) |
| [NewLife.Cube.React](https://github.com/NewLifeX/NewLife.Cube.React) | Интерфейсная тема Cube на React 19 и Ant Design 6: по метаданным полей с сервера строит списки и формы; вместе с NewLife.Cube достаточно подключить пакет, чтобы получить полноценную административную панель. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.React?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.React) |
| [Stardust](https://github.com/NewLifeX/Stardust) | Единая платформа для распределённых приложений: регистрация и обнаружение, конфигурация, мониторинг, публикация и шлюз; для подключения достаточно двух строк кода в приложении и одного агента на узле. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Stardust?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Stardust) |
| [AntJob](https://github.com/NewLifeX/AntJob) | Платформа распределённого планирования задач и вычислений над данными в реальном времени на чистом .NET: большие задачи делятся на параллельные шарды, при сбое выполнение автоматически повторяется, а бизнес-логике достаточно написать один Handler. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AntJob?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AntJob) |
| **AI, пользовательские интерфейсы и компьютерное зрение** | | |
| [NewLife.AI](https://github.com/NewLifeX/NewLife.AI) | Открытая базовая библиотека AI для .NET: единый интерфейс IChatClient для подключения 47 поставщиков моделей; поддерживает вызов функций, MCP, мультимодальность и мультиагентные сценарии. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AI) |
| [ChatAI](https://github.com/NewLifeX/NewLife.AI/tree/master/NewLife.ChatAI) | Открытая стандартная веб-система диалога и AI-шлюз на основе NewLife.AI: диалоги с несколькими моделями, управление навыками и учёт использования; развёртывается отдельно или встраивается в ASP.NET Core. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ChatAI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ChatAI) |
| [NewLife.Imaging](https://github.com/NewLifeX/NewLife.Imaging) | Полностью управляемая базовая библиотека изображений для .NET: кодирование и декодирование многих форматов, обработка пикселей и 2D-рендеринг без системных графических компонентов; поддерживает NativeAOT. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Imaging?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Imaging) |
| [NewLife.UI](https://github.com/NewLifeX/NewLife.UI) | Кроссплатформенный UI-фреймворк для промышленных HMI, панелей мониторинга и офисных приложений на китайском импортозамещающем ИТ-стеке: полностью управляемый, предоставляет дерево интерфейса, компоновку, стили и маршрутизацию ввода; приоритет — нативный мост, запасной вариант — собственная отрисовка. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UI) |
| [NewLife.Vision](https://github.com/NewLifeX/NewLife.Vision) | Библиотека компьютерного зрения для .NET: преобразует пиксели в пригодные для поиска и принятия решений результаты — текст, штрихкоды, объекты и лица; движок распознавания можно заменять. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Vision?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Vision) |
| [NewLife.ML](https://github.com/NewLifeX/NewLife.ML) | Библиотека машинного обучения для табличных и потоковых данных на .NET: четыре шага — получение данных, обучение, сохранение и прогнозирование — превращают бизнес-таблицу в готовую к развёртыванию модель; результаты внешнего обучения можно использовать через ONNX. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ML?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ML) |
| **Промышленность и IoT** | | |
| [NewLife.IoT](https://github.com/NewLifeX/NewLife.IoT) | Стандартная библиотека IoT: унифицированные интерфейсы драйверов, модель устройства и транспортные контракты отделяют IoT-платформу от аппаратных драйверов; содержит общие драйверы для последовательного порта, TCP, HTTP и других каналов. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IoT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IoT) |
| [NewLife.Modbus](https://github.com/NewLifeX/NewLife.Modbus) | Библиотека промышленного протокола Modbus: реализованы ведущая и ведомая стороны, 19 функциональных кодов и передача по TCP/UDP/RTU/ASCII; поддерживает объединение последовательных адресов для пакетного сбора данных. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Modbus?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Modbus) |
| [NewLife.Siemens](https://github.com/NewLifeX/NewLife.Siemens) | Библиотека протокола Siemens S7: полностью управляемый доступ к семействам от S7-200 до S7-1500, чтение и запись DB и областей ввода-вывода, встроенный симулятор ПЛК; может использоваться как стандартный драйвер IoT. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Siemens?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Siemens) |
| [NewLife.Omron](https://github.com/NewLifeX/NewLife.Omron) | Библиотека протоколов ПЛК Omron: FINS/TCP, FINS/UDP и HostLink охватывают модели с сетевым интерфейсом и последовательным портом; без сторонних зависимостей реализованы чтение и запись областей памяти и мониторинг устройств. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Omron?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Omron) |
| [NewLife.Melsec](https://github.com/NewLifeX/NewLife.Melsec) | Библиотека связи с ПЛК Mitsubishi: последовательный FxLinks и кадры MC и SLMP по Ethernet охватывают семейства FX, Q, iQ-R и другие; полностью управляемая, без зависимости от коммерческих лицензируемых библиотек. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Melsec?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Melsec) |
| [NewLife.Schneider](https://github.com/NewLifeX/NewLife.Schneider) | Драйвер связи с ПЛК Schneider: на основе Modbus TCP разбирает нативные адреса %MW, %M, %I, %QW и другие; чтение и запись по тегам и автоматическое преобразование типов скрывают детали протокола. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Schneider?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Schneider) |
| [NewLife.OPC](https://github.com/NewLifeX/NewLife.OPC) | Драйверы протоколов OPC UA и OPC DA: оба типа OPC-серверов объединены в единый интерфейс чтения и записи точек IoT; результаты содержат код качества и метку времени; ориентированы на управление технологическими процессами и сбор данных в производстве. | [![OPC UA](https://img.shields.io/nuget/dt/NewLife.OpcUa?style=flat-square&logo=nuget&label=OPC%20UA)](https://www.nuget.org/packages/NewLife.OpcUa) [![OPC DA](https://img.shields.io/nuget/dt/NewLife.OpcDa?style=flat-square&logo=nuget&label=OPC%20DA)](https://www.nuget.org/packages/NewLife.OpcDa) |
| [NewLife.BACnet](https://github.com/NewLifeX/NewLife.BACnet) | Стек протокола автоматизации зданий BACnet/IP: полностью управляемая реализация обнаружения устройств, чтения и записи свойств, подписки на изменения COV и обработки тревожных событий; есть клиент и сервер, может использоваться как драйвер IoT-платформы. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.BACnet?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.BACnet) |
| [NewLife.LoRa](https://github.com/NewLifeX/NewLife.LoRa) | Полный стек сетевого сервера и сервера приложений LoRaWAN: реализован на чистом C#, подключает шлюзы Semtech, поддерживает активацию OTAA/ABP, нисходящее планирование для классов A/C и сохранение данных. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.LoRa?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.LoRa) |
| [ZeroIoT](https://github.com/NewLifeX/ZeroIoT) | Лёгкая IoT-платформа и пограничный шлюз: собирает данные устройств через драйверы NewLife.IoT, передаёт их внешним системам по HTTP/MQTT и доставляет команды управления; может служить каркасом для собственной платформы. | — |
| **Телематика транспорта** | | |
| [NewLife.JT808](https://github.com/NewLifeX/NewLife.JT808) | Полный контур позиционирования и мониторинга транспорта JT/T 808: три версии протокола — 2011, 2013 и 2019 — и более 70 типов сообщений; в комплекте TCP-шлюз, веб-панель управления и сервис-потребитель. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT808?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT808) |
| [NewLife.JT809](https://github.com/NewLifeX/NewLife.JT809) | Протокол взаимодействия платформ JT/T 809: клиент и сервер для вышестоящих и нижестоящих платформ транспортного надзора, шифрование канала, три версии бизнес-сообщений — 2011, 2013 и 2019. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT809?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT809) |
| [NewLife.JT1078](https://github.com/NewLifeX/NewLife.JT1078) | Протокол автомобильного видео JT/T 1078: разбирает RTP и переупаковывает его в FLV/fMP4, обеспечивает приём по TCP/UDP, прямые трансляции через HTTP/WebSocket и воспроизведение записей. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT1078?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT1078) |
| **Прикладные компоненты** | | |
| [NewLife.Office](https://github.com/NewLifeX/NewLife.Office) | Открытая библиотека офисных документов для .NET: без внешних зависимостей читает и записывает Excel, Word, PPT, PDF и другие форматы; для редактирования с помощью AI предоставляет снимок структуры и патчи по якорям. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Office?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Office) |
| [NewLife.Audio](https://github.com/NewLifeX/NewLife.Audio) | Кроссплатформенная библиотека обработки звука для .NET: кодеки, DSP, предобработка речи и чтение/запись контейнеров реализованы в первую очередь на полностью управляемом коде; сигнальную цепочку можно свободно комбинировать. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Audio?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Audio) |
| [NewLife.Video](https://github.com/NewLifeX/NewLife.Video) | Библиотека видео для .NET, ориентированная на мониторинг IoT и потоковое вещание в реальном времени: покадровый API для работы с кодеками, контейнерами и публикацией потока; охватывает ONVIF, GB/T 28181 и другие видеосценарии. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Video?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Video) |
| [NewLife.Map](https://github.com/NewLifeX/NewLife.Map) | Единый интерфейс IMap объединяет геосервисы Baidu, AMap, Tencent, Tianditu и других: встроены взаимное преобразование координат и механизм автоматического отключения при сбоях для нескольких ключей; сменить поставщика можно без изменений в бизнес-коде. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Map?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Map) |
| [NewLife.IP](https://github.com/NewLifeX/NewLife.IP) | Серверная библиотека геолокации IPv4: в офлайн-режиме двоичный поиск по отображённому в память файлу избавляет от загрузки всей таблицы; онлайн-режим доступен как опция и использует кэш; файлы данных обновляются автоматически. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IP?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IP) |
| [NewLife.Holiday](https://github.com/NewLifeX/NewLife.Holiday) | Офлайн-библиотека китайских праздников для учёта посещаемости, составления графиков и тарификации: содержит праздничные дни и переносы выходных за прошедшие годы, умеет рассчитывать праздники на будущие годы, а также включает лунный календарь и 24 солнечных сезона. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Holiday?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Holiday) |
| **Инструменты и продукты** | | |
| [CrazyCoder](https://github.com/NewLifeX/XCoder) | Кроссплатформенный офлайн-инструментарий для разработчиков и инженеров эксплуатации: генерация кода, отладка сетей и промышленного оборудования, шифрование и расшифровка, работа с регулярными выражениями и текстом, а также другие повседневные задачи. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCoder?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCoder) |
| [NewLife.UnitTest](https://github.com/NewLifeX/NewLife.UnitTest) | Библиотека управления порядком выполнения тестов xUnit: поддерживает запуск в порядке исходного кода и указание приоритета атрибутом TestOrder, чтобы зависимые по порядку тесты выполнялись как ожидается. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UnitTest?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UnitTest) |
| [XProxy](https://github.com/NewLifeX/XProxy) | Хост прокси-сервера: в одном процессе одновременно обслуживает NAT-перенаправление портов, прямой и обратный HTTP-прокси; устанавливается как системная служба, поддерживает горячую перезагрузку конфигурации и NativeAOT. | — |
| [GitCandy](https://github.com/NewLifeX/GitCandy) | Готовая к работе платформа для самостоятельного размещения Git: поддерживает публичные и приватные репозитории, права доступа двух уровней — для команд и отдельных пользователей, встроенные просмотр кода, Blame и аудит операций. | — |
| [LuckyClover](https://github.com/NewLifeX/LuckyClover) | Установщик среды выполнения .NET, запускаемый на старом хосте: автоматически выбирает версию LTS/STS для системы и устанавливает её в тихом режиме; работает в старых версиях Windows и Linux. | — |

> Бейджи показывают основной пакет NuGet каждого проекта; для OPC рядом показаны пакеты UA и DA. Остальные тематические пакеты, пакеты расширений и сопутствующие пакеты смотрите на соответствующих страницах NuGet. Другие компоненты, не перечисленные в таблице (расширения Office, различные драйверы протоколов, темы оформления и т. п.), см. в [организации NewLifeX](https://github.com/NewLifeX) и на [newlifex.com](https://newlifex.com).

## Команда

<img src="https://newlifex.com/logo.png" width="48" align="right" alt="NewLife" />

Команда NewLife основана в 2002 году; более двадцати лет она работает в экосистеме технологий .NET, IoT и AI, ведёт почти сотню открытых проектов (в карту экосистемы входят 48 основных проектов) и следует девизу «в учении нет старших — мастерство приносит уважение».

Открытые проекты охватывают энергетику, логистику и экспресс-доставку, здравоохранение, автомобильную электронику, промышленную автоматизацию, образование, трансграничную электронную коммерцию, управление предприятиями, интернет-индустрию, большие данные и сферу импортозамещения ИТ, предоставляя для этих отраслей интегрированные программно-аппаратные решения.

Компоненты с открытым исходным кодом скачали с NuGet <!--nuget-total:start-->6.97M<!--nuget-total:end--> раз (по всей экосистеме, по состоянию на 2026-12).

Сайт: https://newlifex.com · Организация с открытым исходным кодом: https://github.com/NewLifeX · NuGet: https://www.nuget.org/profiles/newlife

<details>
<summary>Официальный аккаунт WeChat: 智能大石头 (отсканируйте, чтобы подписаться)</summary>

![智能大石头](https://newlifex.com/stone.jpg)

</details>

## Лицензия

Проект распространяется по лицензии [MIT](LICENSE).
