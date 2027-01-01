# NewLife.MySql — برنامج تشغيل MySQL عالي الأداء بلغة C# خالصة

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
🌐 [English](README.md) | [简体中文](README.zh-CN.md) | [繁體中文](README.zh-TW.md) | [Español](README.es.md) | [Deutsch](README.de.md) | [日本語](README.ja.md) | [Français](README.fr.md) | [Português](README.pt.md) | [Русский](README.ru.md) | [한국어](README.ko.md)
<!-- lang:end -->

**NewLife.MySql** برنامج تشغيل عميل MySQL مكتوب بلغة C# خالصة من فريق NewLife. بُني على واجهات ADO.NET القياسية، ويُنفّذ طبقة بروتوكول MySQL (إصدار البروتوكول 10) مباشرةً فوق TCP. يعتمد على `NewLife.Core` فقط، بـ**صفر تبعيات خارجية**، و**غير متزامن حقيقي من الطرف إلى الطرف**، و**ترخيص MIT** يتيح الاستخدام التجاري دون قلق.

تقلّل ميزة **التنفيذ الدفعي المُتدفّق** (Pipeline) زمن كتابة دفعة من 1,000 صف من 2,473ms إلى 70ms في الاختبارات المحلية (35× مقابل أساس صف-بصف بالالتزام التلقائي)؛ ويزداد الفارق مع حجم الدفعة وزمن الشبكة، ما يجعلها مناسبة لعمليات البيانات الضخمة وسيناريوهات الاستبدال المحلي (信创).

---

## أهداف التصميم

| الهدف | الوصف |
|------|------|
| **خفيف وبسيط** | فقط CRUD القياسي في ADO.NET، والمعاملات، والاستعلامات ذات المعاملات، والإجراءات المخزّنة، والعمليات الدفعية |
| **أداء عالٍ** | صفر تخصيصات ذاكرة إضافية (`ArrayPool` / `OwnerPacket`)، وإدخال/إخراج غير متزامن حقيقي، وتنفيذ دفعي مُتدفّق |
| **مكدّس محلي (صيني) خالص** | الشيفرة الأساسية مملوكة بالكامل بترخيص MIT دون التزامات copyleft، ومناسبة لبيئات 信创 |
| **صديق للبيانات الضخمة** | مجموعات معاملات قاموسية / ربط مصفوفات / تنفيذ مُتدفّق / VALUES متعدد الصفوف / DbBatch، ويغطّي من عشرات الآلاف إلى ملايين الصفوف |
| **توافق واسع** | `net45` ~ `net11` عبر جميع الإصدارات، وMySQL 5.x ~ 9.0+، ومتوافق مع OceanBase / TiDB / Doris / Aurora / CloudSQL، ويدعم NativeAOT على `net8.0+` |

## الميزات الأساسية

| الميزة | الوصف |
|------|------|
| إدارة الاتصالات | MySQL 5.x / 8.0 / 9.0+، وطرق مصادقة متعددة: `mysql_native_password` + `caching_sha2_password` + `authentication_webauthn` |
| Unix Socket | يدعم الاتصالات المحلية عبر Unix Domain Socket دون أي كلفة TCP |
| بروتوكول الضغط | يدعم النقل المضغوط zlib (`UseCompression`) وzstd الاختياري عبر حزمة `NewLife.MySql.Zstd` |
| تنفيذ الاستعلامات | `ExecuteReader` / `ExecuteScalar` / `ExecuteNonQuery`، وواجهات ADO.NET كاملة |
| الاستعلامات ذات المعاملات | استبدال المعاملات من جانب العميل بصيغة `@parameter-name` مع تهريب تلقائي لمنع الحقن |
| العبارات المُعدّة مسبقًا | يستخدم `Prepare()` البروتوكول الثنائي `COM_STMT_PREPARE`، مع مفتاح عام اختياري `UseServerPrepare` |
| العمليات الدفعية | `ExecuteBatch` / `ExecuteArrayBatch` / التنفيذ المُتدفّق / VALUES متعدد الصفوف / DbBatch / `MySqlBulkCopy` |
| التنفيذ المُتدفّق | `Pipeline=true` يرسل ويستقبل على شكل دفعات برحلة شبكة واحدة؛ 35× في دفعات من 1,000 صف في الاختبارات المحلية، ويزداد الفارق مع حجم الدفعة وزمن الشبكة |
| المعاملات | `BeginTransaction` / `Commit` / `Rollback`، وأربعة مستويات عزل، وإلغاء تلقائي |
| الإجراءات المخزّنة | `CommandType.StoredProcedure`، وتدعم معاملات IN/OUT |
| SSL/TLS | `SslMode=Preferred/Required`، ويدعم TLS 1.2/1.3 |
| تجمّع الاتصالات | مُفعّل افتراضيًا، ويُجمَّع لكل سلسلة اتصال، مع عمر قابل للضبط وتحقق من الخمول، وفحوص صحة وإعادة تدوير تلقائية |
| الطرق غير المتزامنة | `async/await` على امتداد السلسلة: `OpenAsync` / `ExecuteReaderAsync` / `ReadAsync` وغيرها |
| استعلامات المخطط | بيانات وصفية مثل Tables / Columns / Indexes / Databases، إضافةً إلى استعلامات موسّعة للفهارس والمفاتيح الخارجية |
| DbDataSource | `MySqlDataSource` بأسلوب .NET 7+، ويدعم حقن التبعيات |
| التتبّع | أداة `ActivitySource` مدمجة (اسم المصدر `NewLife.MySql`)، تُصدر مقاطع Open / Execute / Commit / Rollback وفق اصطلاحات OpenTelemetry المستقرة، وبصفر كلفة عند عدم وجود مشتركين |
| DbBatch | واجهة الدفعات القياسية في ADO.NET منذ .NET 6+ |
| البيانات المكانية | أنواع Geometry في MySQL، وغلّاف `MySqlGeometry` بصيغة WKB |
| EF Core | مدعوم عبر حزمة `NewLife.MySql.EntityFrameworkCore` المستقلة |
| دمج XCode | تسجيل تلقائي عبر `MySqlClientFactory`، وتكامل سلس مع ORM الخاص بـXCode |

---

## أبرز المزايا

### 🚀 التنفيذ الدفعي المُتدفّق (Pipeline)

وضع مُتدفّق مبتكر يقوم على البروتوكول الثنائي `COM_STMT_PREPARE + COM_STMT_EXECUTE`:

- **المرحلة الأولى**: بناء وإرسال جميع حزم EXECUTE دفعةً واحدة، مع تفريغ الحزمة الأخيرة فقط
- **المرحلة الثانية**: قراءة جميع استجابات OK/Error بالترتيب دفعةً واحدة، مع تجميع عدد الصفوف المتأثرة
- تُدمج حزمة TCP الحزم الصغيرة (خوارزمية Nagle)، لذا لا تحدث سوى رحلة شبكة واحدة

**بيانات مقاسة** (.NET 10 + MySQL 8.0.26 على localhost، التنفيذ المُتدفّق + معاملة مقابل أساس صف-بصف بالالتزام التلقائي):

| السيناريو | الأساس صف-بصف | Pipeline(tx) | التسريع |
|------|------:|------:|------:|
| INSERT لـ100 صف | 244ms | 20ms | 12.2× |
| INSERT لـ1,000 صف | 2,473ms | 70ms | **35.3×** |

**بيانات أداء برامج التشغيل الثلاثة** (عمليات دفعية من 10,000 صف):

| العملية | NewLife تدفّق + ربط المصفوفات (tx) | MySql.Data حلقة مُعدّة (tx) | MySqlConnector حلقة مُعدّة (tx) |
|------|------:|------:|------:|
| INSERT | 814ms | 1,089ms | 1,135ms |
| UPDATE | 856ms | 1,151ms | 1,196ms |
| DELETE | 816ms | 1,091ms | 1,126ms |

> تحقّق بضعة آلاف من الصفوف تسريعًا بمقدار **35×** على شبكة محلية؛ ويزداد الفارق مع حجم الدفعة والتأخير. لا توفّر MySql.Data وMySqlConnector واجهة مكافئة لربط المصفوفات/التدفّق، لذلك استُخدمت في أرقامهما حلقة أوامر مُعدّة داخل معاملة؛ ولم تشمل هذه التجربة مسارات `MySqlBatch`/`AllowBatch` متعددة العبارات. راجع [تقرير اختبار الأداء](Doc/性能测试报告.md) للبيانات التفصيلية والمنهجية.

### 📊 مسار القراءة والمقايضات

**أداء القراءة** (10,000 صف، ms، الأقل أفضل؛ يستخدم NewLife دوال `ReadTableAsync`/`ReadModelsAsync` المدمجة في المشغّل، بينما يستخدم الآخران نفس المساعد `DbTable` من NewLife فوق قارئات ADO.NET الخاصة بهما):

| السيناريو | NewLife | MySql.Data | MySqlConnector | ملاحظة |
|------|------:|------:|------:|------|
| قراءة دفعية (BulkRead) | **6.61** | 9.11 | 6.98 | أقل من MySqlConnector بنسبة 5%، وأقل من MySql.Data بنسبة 27% |
| تعبئة DbTable | **6.67** | 22.34 | 6.95 | أقل من MySqlConnector بنسبة 4%، وأقل من MySql.Data بنسبة 70% |
| تعيين الكيانات (ReadModels) | **6.72** | 24.38 | 10.01 | أقل من MySqlConnector بنسبة 33%، وأقل من MySql.Data بنسبة 72% |
| استعلام نقطي صف-بصف | 1,181 | 1,374 | **1,141** | أعلى من MySqlConnector بنسبة 3.5%، وأقل من MySql.Data بنسبة 14% |

> MySqlConnector مشغّل ناضج وعالي الأداء وخيار عام ممتاز؛ هذه الأرقام من بيئة محلية واحدة ويجب التحقق منها على المخطط والشبكة الخاصين بك. المنهجية الكاملة: [تقرير اختبار الأداء](Doc/性能测试报告.md).

**اختيار المشغّل**

| إذا كانت أولويتك... | المشغّل المقترح |
|------|------|
| عمليات DML دفعية كبيرة، وتعيين كيانات مدمج، وأهداف net45، أو التكيّف مع قواعد البيانات المحلية | NewLife.MySql |
| أكبر مجتمع ونظام بيئي لغايات ORM/الأدوات، مع أداء عام ممتاز | MySqlConnector |
| دعم Oracle التجاري والاعتماد الرسمي | MySql.Data |

المشغّلات الثلاثة مناسبة لبيئات الإنتاج. تختلف فروق القياس حسب العتاد والشبكة والمخطط وحمل العمل.

### 🔧 ستة خيارات للعمليات الدفعية

| الخيار | واجهة API | حالة الاستخدام |
|------|-----|---------|
| مجموعات معاملات قاموسية | `ExecuteBatch` | معاملات ديناميكية تُقدَّم من مجموعة |
| ربط مصفوفة قيم | `ExecuteBatchValues` | استيراد ضخم (داخل `MySqlBulkCopy`)، بصفر تخصيصات لكائنات القاموس/المعاملات |
| ربط المصفوفات | `ExecuteArrayBatch` | DML بأحجام كبيرة، بأسلوب Oracle |
| التنفيذ المُتدفّق | `Pipeline=true` | عشرات الآلاف / مئات الآلاف من الصفوف، وعبر مراكز البيانات |
| VALUES متعدد الصفوف | SQL مُسلسَل | دفعات INSERT خالصة |
| DbBatch (.NET 6+) | `CreateBatch` | دفعات مختلطة من عبارات SQL مختلفة |

### 🛡️ صفر تبعيات خارجية

يعتمد على `NewLife.Core` فقط (وهو أيضًا من فريق NewLife)، وبرخصة MIT دون التزامات copyleft، ما يتيح الاستخدام التجاري دون قلق، مع ملاءمته لبيئات 信创 والسيناريوهات ذات متطلبات تدقيق أمني صارمة.

### ⚡ تحسينات أداء فائقة

- `ArrayPool<T>` + `OwnerPacket` لصفر تخصيصات إضافية
- `Pool.StringBuilder` / `Pool.MemoryStream` مُجمّعة بالكامل
- `async/await` على امتداد السلسلة، دون نمط `sync-over-async` العكسي
- تحليل بروتوكول مُقتصد يقرأ الحقول الضرورية فقط

### 🌐 توافق واسع

- **أطر العمل**: `net45` / `net461` / `netstandard2.0` / `netstandard2.1` / `net6.0` / `net8.0` / `net10.0` / `net11.0`
- **NativeAOT**: يجري `net8.0+` التشذيب وNativeAOT (خاصية `IsAotCompatible`، مع اختبار دخان `AotSmoke` ومصفوفة RID + أوضاع التشذيب في CI لحماية الانحدار؛ والمطلوب win-x64 / linux-x64 / linux-arm64؛ والتشذيب partial/full وLoongArch linux-la64 ضمن فترة الرصد)، راجع [تقييم توافق AOT](Doc/AOT兼容性评估.md)
- **MySQL**: 5.5 ~ 9.0+، `mysql_native_password` + `caching_sha2_password`
- **قواعد بيانات متوافقة**: OceanBase وTiDB وDoris (كشف تلقائي)، وAurora / CloudSQL (قواعد سحابية)، وMariaDB (دعم أساسي)
- **الترجمة الشرطية**: اختيار التطبيق الأمثل تلقائيًا لكل إطار عمل

---

## مقارنة الميزات

المشغّلات الثلاثة تُصان بنشاط وتصلح لبيئات الإنتاج. تعني «—» عدم وجود قدرة مدمجة مكافئة، وليس استحالة التنفيذ. تم التحقق من القدرات من المصدر والتوثيق لكل مشروع (2026-11).

| الميزة | NewLife.MySql | MySqlConnector | MySql.Data (Oracle) |
|------|:---:|:---:|:---:|
| **الصيانة / المجتمع** | فريق NewLife، نظام بيئي مركّز | مجتمع مفتوح المصدر، اعتماد واسع | Oracle، دعم تجاري |
| **الترخيص** | **MIT** | MIT | GPLv2 + استثناء FOSS، أو ترخيص تجاري |
| **تبعيات الحزمة** | **1** (NewLife.Core) | 1~4 (حسب الإطار الهدف) | 5~6 |
| **أطر الهدف** | net45~net11 | net462~net11 | net462~net11 |
| **إدخال/إخراج غير متزامن حقيقي** | ✅ | ✅ | ✅ (8.0.33+) |
| **دفعات مُعدّة مُتدفّقة** | ✅ `Pipeline` + ربط المصفوفات | — (`MySqlBatch` يدمج الأوامر) | — (`AllowBatch` عبارات متعددة) |
| **دفعات بمجموعات معاملات قاموسية** | ✅ | — | — |
| **دفعات بربط المصفوفات** | ✅ | — | — |
| **DbBatch (.NET 6+)** | ✅ | ✅ | — |
| **DbDataSource (.NET 7+)** | ✅ | ✅ | — |
| **DataAdapter** | ✅ | ✅ (متزامن فقط) | ✅ |
| **استيراد دفعي** | ✅ MySqlBulkCopy | ✅ MySqlBulkCopy | ✅ MySqlBulkLoader |
| **مصادقة WebAuthn** | ✅ | — | ✅ |
| **Unix Socket** | ✅ | ✅ | ✅ |
| **الضغط** | ✅ zlib + zstd اختياري | ✅ zlib؛ zstd في .NET 11 | ✅ zlib |
| **تتبّع OpenTelemetry** | ✅ مدمج | ✅ مدمج | ✅ حزمة منفصلة (8.1+) |
| **EF Core / EF6** | ✅ كلاهما، تطوير داخلي | ✅ EF Core عبر Pomelo | ✅ رسمي |
| **NativeAOT (net8.0+)** | ✅ | ✅ | — |
| **دمج ORM XCode** | ✅ | — | — |
| **الكشف التلقائي عن قواعد البيانات المحلية (OceanBase/TiDB/Doris)** | ✅ | — (يمكن استخدامها كمتوافقة مع MySQL) | — (يمكن استخدامها كمتوافقة مع MySQL) |

> أعداد التبعيات من بيانات NuGet الوصفية (2026-11). التبعيات الأقل تسهّل تدقيق الأمان، والأكثر قد تضيف قدرات إضافية. للتحليل الكامل للميزات والبنية، راجع [البنية](Doc/架构设计.md) و[تحليل المنافسين](Doc/竞品分析报告.md).

---

## التثبيت

```shell
dotnet add package NewLife.MySql
```

```xml
<PackageReference Include="NewLife.MySql" Version="1.0.*" />
```

لضغط zstd، ثبّت الحزمة الاختيارية وحدد الخوارزمية:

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

## البدء السريع

### سلسلة الاتصال

```
Server=localhost;Port=3306;Database=mydb;User Id=root;******;
```

| المعامل | الأسماء البديلة | الافتراضي | الوصف |
|------|------|--------|------|
| Server | DataSource, Data Source | - | عنوان الخادم |
| Port | - | 3306 | رقم المنفذ |
| Database | - | - | اسم قاعدة البيانات |
| UserID | Uid, User Id, User | - | اسم المستخدم |
| Password | Pass, Pwd | - | كلمة المرور |
| ConnectionTimeout | Connection Timeout | 15 | مهلة الاتصال (ثوانٍ) |
| CommandTimeout | Default Command Timeout | 30 | مهلة الأمر (ثوانٍ) |
| SslMode | Ssl Mode | Preferred | وضع SSL (None/Preferred/Required/VerifyCA/VerifyFull/VerifyIdentity) |
| UseServerPrepare | Use Server Prepare | false | مفتاح التحضير من جانب الخادم على مستوى الاتصال |
| Pipeline | Pipelining | false | مفتاح التنفيذ المُتدفّق |

### فتح اتصال

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=mydb;User Id=root;******;");
conn.Open();
// The connection is closed automatically and returned to the pool when the using scope ends
```

### الاستعلام عن مجموعة نتائج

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

### الاستعلام عن قيمة مفردة

```csharp
using var cmd = new MySqlCommand(conn, "SELECT COUNT(*) FROM users");
var count = cmd.ExecuteScalar();
```

### تنفيذ DML

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES('Tom', 25)");
var affectedRows = cmd.ExecuteNonQuery();

// Shortcut
var rows = conn.ExecuteNonQuery("DELETE FROM logs WHERE created < '2024-01-01'");
```

---

## الاستعلامات ذات المعاملات

استخدم الصيغة `@parameter-name` لربط المعاملات؛ وتُهرَّب القيم تلقائيًا لمنع الحقن:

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

**أنواع المعاملات المدعومة**:

| نوع .NET | مثال على القيمة الحرفية في SQL |
|-----------|---------------|
| `String` | `'hello'` (تُهرَّب الأحرف الخاصة تلقائيًا) |
| `Int32` / `Int64` وأنواع رقمية أخرى | `42` |
| `Boolean` | `1` أو `0` |
| `DateTime` | `'2025-07-01 12:30:00'` |
| `Byte[]` | `X'CAFE'` |
| `MySqlGeometry` | بيانات هندسية بصيغة WKB |
| `Guid` | `'01234567-89ab-cdef-...'` |
| `Enum` | يُحوَّل إلى رقم |
| `null` / `DBNull.Value` | `NULL` |

---

## المعاملات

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

تُدعم أربعة مستويات عزل: `ReadUncommitted` / `ReadCommitted` / `RepeatableRead` (الافتراضي) / `Serializable`

```csharp
using var tr = conn.BeginTransaction(IsolationLevel.ReadCommitted);
```

إذا تم التخلص من معاملة دون تنفيذ Commit أو Rollback، فإنها تُلغى تلقائيًا.

---

## الإجراءات المخزّنة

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

## العبارات المُعدّة مسبقًا

استخدم `Prepare()` لتجميع SQL على الخادم؛ وتستخدم عمليات التنفيذ اللاحقة البروتوكول الثنائي:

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

يمكنك أيضًا تفعيله على مستوى الاتصال عبر سلسلة الاتصال، بحيث تستخدم كل استعلامات المعاملات البروتوكول الثنائي تلقائيًا:

```
UseServerPrepare=true;
```

---

## العمليات الدفعية

### الخيار A: مجموعات معاملات قاموسية

نفّذ نفس SQL مع عدة مجموعات معاملات مربوطة؛ وتُحضَّر داخليًا وتلقائيًا:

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

### الخيار B: ربط المصفوفات (بأسلوب Oracle)

اضبط قيم المعاملات كمصفوفات وحدّد عدد مرات التنفيذ:

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES(@name, @age)");
cmd.Parameters.AddWithValue("name", new[] { "Alice", "Bob", "Charlie" });
cmd.Parameters.AddWithValue("age", new[] { 25, 30, 22 });

var totalAffected = cmd.ExecuteArrayBatch(3);
// or await cmd.ExecuteArrayBatchAsync(3);
```

### الخيار C: التنفيذ المُتدفّق

مكّن `Pipeline=true` في سلسلة الاتصال للإرسال الدفعي والاستقبال الدفعي برحلة شبكة واحدة فقط:

```csharp
var connStr = "Server=localhost;Database=mydb;User Id=root;******;Pipeline=true;";
using var conn = new MySqlConnection(connStr);
conn.Open();

using var cmd = new MySqlCommand(conn, "UPDATE users SET age=@age WHERE name=@name");
cmd.Parameters.AddWithValue("age", agesArray);    // Int32[10000]
cmd.Parameters.AddWithValue("name", namesArray);   // String[10000]
var totalAffected = cmd.ExecuteArrayBatch(10000);
```

يعمل التنفيذ المُتدفّق مع INSERT / UPDATE / DELETE ويمكن دمجه مع مجموعات المعاملات القاموسية أو ربط المصفوفات. وكلما زادت زمن انتقال الشبكة (مثلًا عبر مراكز البيانات)، زادت الفائدة.

### الخيار D: VALUES متعدد الصفوف

```csharp
var sql = "INSERT INTO users(name, age) VALUES('Alice', 25), ('Bob', 30), ('Charlie', 22)";
conn.ExecuteNonQuery(sql);
```

### الخيار E: واجهة DbBatch ‏(.NET 6+)

```csharp
var batch = conn.CreateBatch();
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X1', 10)"));
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X2', 20)"));
batch.BatchCommands.Add(new MySqlBatchCommand("UPDATE users SET age = age + 1 WHERE name = 'X1'"));

using var reader = batch.ExecuteReader();
```

---

## دعم EF Core

توفّر حزمة `NewLife.MySql.EntityFrameworkCore` موفّر قاعدة بيانات لـEF Core يدعم .NET 6 / .NET 8 / .NET 10 / .NET 11.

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

**الميزات المدعومة**:

| الميزة | الوصف |
|------|------|
| تعيين الأنواع | Int / Long / String / DateTime / Decimal / Guid / Boolean / Byte[] |
| ترجمة الاستعلامات | LINQ → صيغة MySQL (العلامات الخلفية، LIMIT/OFFSET) |
| ترجمة الدوال | Contains / StartsWith / EndsWith / ToUpper / ToLower / Trim / Replace / Substring / Length |
| ترجمة الأعضاء | DateTime.Year / Month / Day / Hour / Minute / Second |
| دعم ترحيل المخطط | CreateTable / AlterColumn / AddColumn / DropColumn / RenameTable / CreateIndex / DropIndex |
| استراتيجية توليد القيم | مفاتيح أساسية هوية AUTO_INCREMENT |

---

## اتصالات مشفّرة SSL/TLS

```csharp
// Encrypt if the server supports it, otherwise use plaintext
var connStr = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Preferred;";

// Require encryption; throw if the server does not support it
var connStr2 = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Required;";
```

| SslMode | السلوك |
|---------|------|
| `None` / `Disabled` | لا تستخدم SSL |
| `Preferred` | تفضيل التشفير، والرجوع إلى النص الصريح إذا لم يكن مدعومًا (الافتراضي) |
| `Required` | فرض التشفير |
| `VerifyCA` / `VerifyFull` / `VerifyIdentity` | يتحقق من سلسلة الشهادات واسم المضيف ويرمي استثناءً عند عدم التطابق |

---

## استعلامات معلومات المخطط

```csharp
var databases = conn.GetSchema("Databases");  // Database list
var tables = conn.GetSchema("Tables");         // Table list
var columns = conn.GetSchema("Columns");       // Column information
var indexes = conn.GetSchema("Indexes");       // Index information
```

---

## الطرق غير المتزامنة

تدعم جميع العمليات الأساسية إصدارات غير متزامنة:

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

## التتبّع (OpenTelemetry)

يتضمّن برنامج التشغيل أداة `ActivitySource` مدمجة (اسم المصدر `NewLife.MySql`)، وتُصدر أربعة أنواع من المقاطع: `Open` (الاتصال)، و`Execute` (الأمر، ويغطي عمر القارئ)، و`Commit` / `Rollback` (المعاملات). وتتبع السمات اصطلاحات OpenTelemetry المستقرة الدلالية لقواعد البيانات (`db.system.name` / `db.query.text` / `server.address` / `error.type` وغيرها). ويوفّر المستهلك OpenTelemetry SDK؛ أما برنامج التشغيل فلا يضيف أي تبعيات:

```csharp
using var tracerProvider = Sdk.CreateTracerProviderBuilder()
    .AddSource("NewLife.MySql")
    .AddOtlpExporter()
    .Build();
```

- **النطاق**: `net6.0` وما فوق؛ وفي الإصدارات الأدنى ودون مشتركين يكون بلا عملية وبصفر كلفة
- **ملاحظة الخصوصية**: يسجّل `db.query.text` نص الأمر؛ لذا فضّل الاستعلامات ذات المعاملات كي لا تدخل القيم الحرفية إلى بيانات التتبّع

---

## تجمّع الاتصالات

تجمّع الاتصالات مُفعّل افتراضيًا دون أي إعداد إضافي. وكل سلسلة اتصال فريدة تُقابل تجمّعًا مستقلًا خاصًا بها.

- تُؤخذ الاتصالات من التجمّع تلقائيًا عند الفتح
- تُعاد الاتصالات تلقائيًا عند الإغلاق (ولا يُقطع اتصال TCP)
- تُزال الاتصالات غير الصالحة تلقائيًا
- تُنشأ اتصالات جديدة عند الطلب
- **إعادة الاتصال التلقائي بعد انقطاع الشبكة**: إعادة محاولة تلقائية عند اكتشاف اتصال منقطع، ما يحسّن الاستقرار في السيناريوهات طويلة الأمد

### معاملات تجمّع الاتصالات

| المعامل | الافتراضي | الوصف |
|------|--------|------|
| MinPoolSize | 0 | الحد الأدنى لعدد الاتصالات |
| MaxPoolSize | 100 | الحد الأقصى لعدد الاتصالات |
| ConnectionLifeTime | 0 | عمر الاتصال (ثوانٍ)؛ و0 يعني عدم الانتهاء أبدًا |
| ConnectionIdleTime | 300 | مهلة الخمول (ثوانٍ)؛ وتُستعاد الاتصالات بعد انقضائها |
| ValidationInterval | 30 | فاصل التحقق من الخمول (ثوانٍ) |
| PoolExpireTime | 600 | انتهاء صلاحية الخمول لكامل التجمع (ثوانٍ)؛ `0` يعطّل التنظيف |

```csharp
var connStr = "Server=localhost;Database=mydb;...;MinPoolSize=5;MaxPoolSize=50;ConnectionLifeTime=3600;";
```

---

## دمج ORM XCode

يُسجَّل تلقائيًا كبرنامج تشغيل MySQL لـXCode عبر `MySqlClientFactory`:

```csharp
using XCode.DataAccessLayer;

DAL.AddConnStr("mysql", "Server=localhost;Database=mydb;User Id=root;******;", null, "MySql");

var dal = DAL.Create("mysql");
var tables = dal.Tables;
```

---

## تبديل قواعد البيانات

### ChangeDatabase (موصى به)

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=db1;...");
conn.Open();
conn.ChangeDatabase("db2"); // Internally Close + Reopen
```

> ⚠️ التبديل في منتصف معاملة غير مدعوم (تُفقد المعاملة)؛ فأنشئ اتصالًا مستقلًا لكل قاعدة بيانات.

### SqlClient.SetDatabaseAsync (واجهة منخفضة المستوى)

```csharp
await conn.Client.SetDatabaseAsync("information_schema"); // COM_INIT_DB
```

لا يُغلق الاتصال؛ بل يبدّل قاعدة البيانات الحالية من جانب الخادم فقط، وهو مناسب لسيناريوهات الاستعلام المؤقت.

---

## دعم OceanBase / TiDB

يكتشف برنامج التشغيل نوع قاعدة البيانات تلقائيًا من سلسلة الإصدار في حزمة المصافحة؛ وطريقة الاتصال مطابقة تمامًا لـMySQL:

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

جميعها متوافقة مع SQL الأساسي والمعاملات والاستعلامات ذات المعاملات والعمليات الدفعية.

---

## أطر العمل الهدف

| إطار العمل | الوصف |
|------|------|
| `net45` / `net461` | .NET Framework، متوافق مع المشاريع القديمة |
| `netstandard2.0` / `netstandard2.1` | توافق عبر المنصات، ويدعم Dispose غير المتزامن |
| `net6.0` | يدعم إضافةً واجهة DbBatch |
| `net10.0` / `net11.0` | أحدث .NET، وأداء أمثل |

---

## النشر بـNativeAOT

مع أطر العمل الهدف `net8.0+`، اجتاز برنامج التشغيل تحقّقًا حقيقيًا من نشر NativeAOT (قياسات محلية وCI على win-x64 وlinux-x64؛ ونجحت جميع سيناريوهات الدخان الـ27 دون أي تحذير من ILC، ويعمل مسار تعيين الكيانات مع `IsDynamicCodeSupported=False`). ولا يتطلب نشر الثنائيات الأصلية **أي تعديلات من جانب المستدعي**؛ ويحرس CI باستمرار ضد الانحدار عبر مصفوفة RID (win-x64 / linux-x64 / linux-arm64 / win-arm64 / osx-x64 / osx-arm64 / musl، إضافةً إلى اختبار دخان محاكى بـQEMU لـLoongArch linux-la64)، وعبر أوضاع التشذيب (`TrimMode=partial` و`full`؛ والمجموعتان الأخيرتان في فترة الرصد):

```xml
<PropertyGroup>
  <PublishAot>true</PublishAot>
</PropertyGroup>
```

```powershell
dotnet publish -c Release -r linux-x64
```

| البند | المحتوى |
|------|------|
| النطاق | `net8.0+`؛ ويتطلب `net6.0` مفتاحًا تجريبيًا، ولا تُدعم الأطر الأقدم |
| القدرات المتحقَّقة | الاتصال/المصادقة (بما فيها سمات اتصال المصافحة)، والاستعلامات المتزامنة وغير المتزامنة، والتحضير من جانب الخادم، والدفعات (قاموس/مصفوفة/مصفوفة قيم/مُتدفّق)، والمعاملات، والإجراءات المخزّنة، وبيانات المخطط، وDbDataSource، وDataAdapter، وMySqlBulkCopy، وبروتوكول الضغط، والاشتراك في binlog، والتتبّع |
| ملاحظات | تحمل عائلة `MySqlDataAdapter` الخاصة بـFill/FillSchema/Update سمات `RequiresUnreferencedCode` (بما يطابق `DbDataAdapter`)؛ وتعلن التطبيقات المُشذّبة مسؤولية الحفظ في موقع الاستدعاء وفق دلالات System.Data. تعيين الكيانات (`ReadModelsAsync<T>`) يتفرّع وقت التشغيل: `Expression.Compile` على JIT، والانعكاس في بناءات NativeAOT/المشذّبة — ولا يحتاج أي مسار إلى المفسّر |
| أوضاع التشذيب | إلى جانب NativeAOT بالتشذيب الكامل، تم التحقق من `PublishTrimmed=true` مع `TrimMode=partial` الافتراضي في .NET 8 (دون تحذيرات IL، والاختبار يُنجح)؛ راجع مهمة `native-smoke-trim` في CI |
| الأجهزة المحمولة | يفرض iOS وضع AOT، ويشذّب نشر متجر Android افتراضيًا؛ ويمكن تشغيل نموذج `MobileSmoke` مع `-p:MobileSmokeLinkMode=SdkOnly` لاختبار تشذيب الرابط الفعلي |
| التقييم التفصيلي | [تقييم توافق AOT](Doc/AOT兼容性评估.md) |

---

## ملاحظات

1. **إصدار MySQL**: الإصدار 5.x وما فوق مدعوم، ويُفضّل 8.0+
2. **ترميز الأحرف**: UTF-8 افتراضيًا
3. **ChangeDatabase**: يُنفّذ عبر Close/Reopen؛ والتبديل في منتصف معاملة غير مدعوم، لذا استخدم اتصالًا مستقلًا
4. **التنفيذ المُتدفّق**: لعمليات DML الدفعية فقط، وليس لاستعلامات SELECT

---

## وثائق ذات صلة

| المستند | الوصف |
|------|------|
| [المتطلبات](Doc/需求文档.md) | الرؤية والأهداف الأساسية واتجاهات الميزات |
| [قائمة الميزات](Doc/功能清单.md) | تتبّع ثلاثي الأبعاد للتنفيذ/الاختبار/التعليقات |
| [البنية](Doc/架构设计.md) | نظرة عامة على البنية، وتنفيذ البروتوكول، والخيارات التقنية، وقرارات التصميم، ومقارنة برامج التشغيل |
| [تقرير اختبار الأداء](Doc/性能测试报告.md) | بيانات قياس تفصيلية للكتابة الدفعية ومسارات القراءة |
| [تحليل المنافسين](Doc/竞品分析报告.md) | مقارنة القدرات والتموضع ونقاط القوة والفجوات |
| [سجل التغييرات (صيني)](Doc/ChangeLog.md) | سجل إصدارات صيني |
| [سجل التغييرات (إنجليزي)](Doc/ChangeLog.en.md) | سجل إصدارات إنجليزي |
| [README بالصينية المبسطة](README.zh-CN.md) | التوثيق الصيني، ويُصان في نفس الدفعة مع هذه النسخة الإنجليزية |
| [دليل الترحيل: MySql.Data → NL](Doc/迁移指南_MySqlData.md) | خطوات وملاحظات الترحيل من برنامج التشغيل الرسمي لـOracle |
| [دليل الترحيل: MySqlConnector → NL](Doc/迁移指南_MySqlConnector.md) | خطوات وملاحظات الترحيل من برنامج التشغيل المجتمعي الشائع |

## خريطة المنظومة

تُنظَّم منظومة NewLife في طبقات حسب التبعيات، ولكل مشروع إصداره المستقل ونشره المستقل. الخريطة أدناه متطابقة حرفيًا في جميع مستودعات NewLife؛ ويرتبط كل مشروع بمستودع الشيفرة وبحزمة NuGet المقابلة له.

| المشروع | الوظيفة | التنزيلات |
| --- | --- | --- |
| **الأساس** | | |
| [NewLife.Core](https://github.com/NewLifeX/X) | المكتبة الأساسية الجوهرية لمنظومة NewLife: توفّر بشكل موحّد التسجيل والتهيئة والتخزين المؤقت والشبكات والتسلسل والجدولة الزمنية وتتبّع APM، مع الجمع بين الأداء العالي وانخفاض تخصيص الذاكرة. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Core?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Core) |
| [NewLife.XCode](https://github.com/NewLifeX/NewLife.XCode) | وسيط بيانات .NET عالي الأداء: يوفّر التخزين المؤقت متعدد المستويات والتقسيم التلقائي للجداول وقواعد البيانات والاستعلامات قوية الأنواع، فيدعم جداول مفردة بمستوى عشرات المليارات من الصفوف ويتوافق مع عشرات قواعد البيانات. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCode?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCode) |
| [NewLife.Net](https://github.com/NewLifeX/NewLife.Net) | مكتبة اتصالات شبكية .NET عالية الأداء: تدعم TCP/UDP وبروتوكول SRMP، وسجّلت على جهاز واحد 1.77 مليون pps و4 ملايين اتصال طويل الأمد. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Net?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Net) |
| [NewLife.Remoting](https://github.com/NewLifeX/NewLife.Remoting) | إطار اتصال عن بُعد موحّد لـ .NET: يحمل RPC والدفع المتدفّق وإرسال أوامر الأجهزة والتحديث التلقائي عبر SRMP وHTTP وWebSocket. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Remoting?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Remoting) |
| [NewLife.Agent](https://github.com/NewLifeX/NewLife.Agent) | إطار خدمات متعدّد المنصات لتطبيقات .NET طويلة التشغيل: يثبّت البرنامج خدمة نظام، ويوفّر بشكل موحّد التشغيل والإيقاف والمراقبة وإعادة التشغيل والتعافي الذاتي. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Agent?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Agent) |
| [NewLife.Templates](https://github.com/NewLifeX/NewLife.Zero) | مجموعة قوالب dotnet new لمشاريع NewLife: تغطي لوحة الإدارة وWebApi وطبقة البيانات والمهام الخلفية وحراسة النظام وخدمات الشبكة. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Templates?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Templates) |
| **تخزين البيانات والرسائل** | | |
| [NewLife.Redis](https://github.com/NewLifeX/NewLife.Redis) | عميل Redis عالي الأداء لـ .NET: زمن استجابة بمستوى الميكروثانية، مع تجمّع اتصالات وقوائم رسائل مدمجين، ومتوافق مع Redis في Alibaba Cloud وTencent Cloud وHuawei Cloud. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Redis?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Redis) |
| [NewLife.RocketMQ](https://github.com/NewLifeX/NewLife.RocketMQ) | عميل RocketMQ مُدار بالكامل لـ .NET: يدعم الاتصال عبر Remoting وgRPC معًا، بلا اعتماديات خارجية، ومتوافق مع Apache RocketMQ وخدمات رسائل سحابية من مزوّدين متعددين. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.RocketMQ?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.RocketMQ) |
| [NewLife.MQTT](https://github.com/NewLifeX/NewLife.MQTT) | تنفيذ بروتوكول MQTT بلا اعتماديات خارجية: توفّر الحزمة نفسها العميل والوسيط Broker، وتغطي الإصدارات من 3.1 إلى 5.0، مع دعم العناقيد والتجسير ومحرّك قواعد مدمج. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MQTT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MQTT) |
| [NewLife.NovaDb](https://github.com/NewLifeX/NewLife.NovaDb) | قاعدة بيانات هجينة بلغة C# خالصة: تعمل بوضعين مدمج وشبكي، ويدمج محرّك واحد العلائقية والسلاسل الزمنية وقوائم الرسائل ومخازن المفتاح-القيمة، ويكفي نسخ المجلد للنسخ الاحتياطي والترحيل. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.NovaDb?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.NovaDb) |
| [NewLife.MySql](https://github.com/NewLifeX/NewLife.MySql) | برنامج تشغيل MySQL ADO.NET بلغة C# خالصة وبلا اعتماديات خارجية: يرفع الإنتاجية عبر الكتابة الدفعية بأسلوب خط الأنابيب والتنفيذ غير المتزامن الشامل، ويدعم XCode وEF. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MySql?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MySql) |
| [NewLife.TDengine](https://github.com/NewLifeX/NewLife.TDengine) | برنامج تشغيل TDengine ADO.NET بلغة C# خالصة: يختار تلقائيًا وفق العنوان بين REST وWebSocket وRPC الأصلي، ولا يحتاج الأولان إلى مكتبات ديناميكية محلية. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.TDengine?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.TDengine) |
| [NewLife.Presto](https://github.com/NewLifeX/NewLife.Presto) | برنامج تشغيل ADO.NET بلغة C# خالصة وبلا اعتماديات خارجية: حزمة واحدة تتوافق مع PrestoDB وTrino، مع أولوية لدعم XCode ودعم EF Core/EF6 للقراءة فقط. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Presto?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Presto) |
| **Web والأنظمة الموزّعة** | | |
| [NewLife.Cube](https://github.com/NewLifeX/NewLife.Cube) | بنية تحتية سريعة لتطوير لوحات الإدارة على .NET: يكفي تعريف الكيانات لتحصل على لوحة إدارة بصلاحيات المستخدمين وواجهات API قياسية، مع دعم مدمج لـ SSO وخادم OAuth وتعدّد المستأجرين. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube) |
| [NewLife.Cube.Vue](https://github.com/NewLifeX/NewLife.Cube/tree/master/NewLife.Cube.Vue) | سمة واجهة أمامية لـ Cube مبنية على Vue 3 + Element Plus: يكفي تعريف المتحكّمات وبيانات الحقول الوصفية في الخلفية للحصول على صفحات CRUD جاهزة، مع دعم التجاوز الجزئي والتجميع بالواجهات المصغّرة. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.Vue?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.Vue) |
| [NewLife.Cube.React](https://github.com/NewLifeX/NewLife.Cube.React) | سمة واجهة أمامية لـ Cube مبنية على React 19 + Ant Design 6: تولّد القوائم والنماذج وفق بيانات الحقول الوصفية من الخلفية، ومع NewLife.Cube يكفي إضافة الحزمة للحصول على لوحة إدارة متكاملة. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.React?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.React) |
| [Stardust](https://github.com/NewLifeX/Stardust) | تجمع منصة واحدة تسجيل التطبيقات الموزّعة واكتشافها والتهيئة والمراقبة والنشر والبوابة؛ ويكفي التطبيق سطران من الشيفرة وتثبيت وكيل واحد على العقدة للانضمام. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Stardust?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Stardust) |
| [AntJob](https://github.com/NewLifeX/AntJob) | منصة توزيع المهام والحوسبة الفورية للبيانات بلغة .NET خالصة: تقسّم المهام الكبيرة إلى أجزاء متوازية وتعيد المحاولة تلقائيًا عند الفشل، ويكفي العمل كتابة Handler واحد. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AntJob?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AntJob) |
| **الذكاء الاصطناعي والواجهات والرؤية** | | |
| [NewLife.AI](https://github.com/NewLifeX/NewLife.AI) | مكتبة ذكاء اصطناعي مفتوحة المصدر لـ .NET: تربط 47 مزوّد خدمة نماذج عبر واجهة IChatClient الموحّدة، وتوفّر استدعاء الدوال وMCP والقدرات متعدّدة الوسائط والمتعدّدة الوكلاء. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AI) |
| [ChatAI](https://github.com/NewLifeX/NewLife.AI/tree/master/NewLife.ChatAI) | نظام محادثة ويب قياسي مفتوح المصدر وبوابة AI مبنيان على NewLife.AI: يوفّران المحادثة متعدّدة النماذج وإدارة المهارات والاستخدام، ويمكن نشرهما مستقلين أو تضمينهما في ASP.NET Core. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ChatAI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ChatAI) |
| [NewLife.Imaging](https://github.com/NewLifeX/NewLife.Imaging) | مكتبة صور .NET مُدارة بالكامل: تنجز الترميز وفك الترميز للصيغ المتعددة ومعالجة البكسلات والرسم ثنائي الأبعاد دون الحاجة إلى مكوّنات رسوميات النظام، وتدعم NativeAOT. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Imaging?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Imaging) |
| [NewLife.UI](https://github.com/NewLifeX/NewLife.UI) | إطار واجهات متعدّد المنصات للواجهات البشرية-الآلية HMI في التحكّم الصناعي ولوحات المراقبة ومكاتب الابتكار التقني المحلي: يوفّر بأسلوب مُدار بالكامل شجرة الواجهة والتخطيط والأنماط وتوجيه الإدخال، مع أولوية للجسر الأصلي والرسم الذاتي كبديل احتياطي. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UI) |
| [NewLife.Vision](https://github.com/NewLifeX/NewLife.Vision) | مكتبة فهم بصري لـ .NET: تحوّل البكسلات إلى نصوص وباركود وأجسام ووجوه قابلة للبحث واتخاذ القرار، مع محرّك تعرّف قابل للاستبدال. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Vision?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Vision) |
| [NewLife.ML](https://github.com/NewLifeX/NewLife.ML) | مكتبة تعلّم آلي لبيانات الجداول والبيانات المتدفّقة لـ .NET: تحوّل جداول العمل إلى نماذج قابلة للنشر عبر أربع خطوات هي جلب البيانات والتدريب والحفظ والتنبؤ، وتعيد استخدام نتائج التدريب الخارجية عبر ONNX. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ML?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ML) |
| **الصناعة وإنترنت الأشياء** | | |
| [NewLife.IoT](https://github.com/NewLifeX/NewLife.IoT) | مكتبة معايير لإنترنت الأشياء: تعرّف واجهة موحّدة لبرامج التشغيل ونموذج الأجهزة وعقود النقل، وتفصل منصات IoT عن برامج تشغيل العتاد، وتوفّر برامج تشغيل عامة للمنفذ التسلسلي وTCP وHTTP. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IoT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IoT) |
| [NewLife.Modbus](https://github.com/NewLifeX/NewLife.Modbus) | مكتبة بروتوكول Modbus للمواقع الصناعية: تجمع طرفي الرئيس والتابع، وتغطي 19 رمز وظيفة والنقل عبر TCP/UDP/RTU/ASCII، وتدعم الجمع الدفعي بدمج العناوين المتتالية. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Modbus?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Modbus) |
| [NewLife.Siemens](https://github.com/NewLifeX/NewLife.Siemens) | مكتبة بروتوكول Siemens S7: تصل بأسلوب مُدار بالكامل إلى سلاسل S7-200 حتى S7-1500 وغيرها، وتدعم قراءة نطاقات DB ومناطق الإدخال/الإخراج وكتابتها، وتضمّ محاكي PLC مدمجًا ويمكن استخدامها برنامج تشغيل قياسيًا لـ IoT. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Siemens?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Siemens) |
| [NewLife.Omron](https://github.com/NewLifeX/NewLife.Omron) | مكتبة بروتوكول PLC من Omron: تغطي طرازات الشبكة والمنفذ التسلسلي عبر FINS/TCP وFINS/UDP وHostLink، وتنجز قراءة مناطق التخزين وكتابتها ومراقبة الأجهزة بلا اعتماديات خارجية. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Omron?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Omron) |
| [NewLife.Melsec](https://github.com/NewLifeX/NewLife.Melsec) | مكتبة اتصال PLC من Mitsubishi: تغطي سلاسل FX وQ وiQ-R وغيرها عبر FxLinks التسلسلي وإطارات MC وSLMP الإيثرنت، وهي مُدارة بالكامل ولا تعتمد على مكتبات ترخيص تجارية. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Melsec?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Melsec) |
| [NewLife.Schneider](https://github.com/NewLifeX/NewLife.Schneider) | برنامج تشغيل اتصال PLC من Schneider: يحلّل العناوين الأصلية مثل %MW و%M و%I و%QW عبر Modbus TCP، ويخفي تفاصيل البروتوكول بالقراءة والكتابة على شكل وسوم والتحويل التلقائي للأنواع. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Schneider?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Schneider) |
| [NewLife.OPC](https://github.com/NewLifeX/NewLife.OPC) | برنامج تشغيل بروتوكولي OPC UA وOPC DA: يوحّد نوعَي خادم OPC في واجهة قراءة وكتابة لنقاط IoT، ويعيد نتائج مع رمز الجودة والطابع الزمني، موجّهًا للتحكّم في العمليات والجمع في التصنيع. | [![OPC UA](https://img.shields.io/nuget/dt/NewLife.OpcUa?style=flat-square&logo=nuget&label=OPC%20UA)](https://www.nuget.org/packages/NewLife.OpcUa) [![OPC DA](https://img.shields.io/nuget/dt/NewLife.OpcDa?style=flat-square&logo=nuget&label=OPC%20DA)](https://www.nuget.org/packages/NewLife.OpcDa) |
| [NewLife.BACnet](https://github.com/NewLifeX/NewLife.BACnet) | مكدّس بروتوكول BACnet/IP لأتمتة المباني: ينفّذ بأسلوب مُدار بالكامل اكتشاف الأجهزة وقراءة الخصائص وكتابتها والاشتراك في تغييرات COV ومعالجة الإنذارات، ويجمع العميل والخادم، ويمكن استخدامه برنامج تشغيل لمنصات IoT. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.BACnet?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.BACnet) |
| [NewLife.LoRa](https://github.com/NewLifeX/NewLife.LoRa) | مكدّس كامل لخادمَي شبكة LoRaWAN وتطبيقاتها: منفّذ بلغة C# خالصة، يتصل ببوابات Semtech وينجز انضمام OTAA/ABP وجدولة الإرسال الهابط لفئتي Class A/C وحفظ البيانات. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.LoRa?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.LoRa) |
| [ZeroIoT](https://github.com/NewLifeX/ZeroIoT) | منصة إنترنت أشياء خفيفة وبوابة طرفية: تتصل بالأجهزة في الاتجاه الجنوبي عبر برامج تشغيل NewLife.IoT، وترفع البيانات وتنزّل التحكّم في الاتجاه الشمالي عبر HTTP/MQTT، ويمكن استخدامها هيكلًا لمنصة مخصّصة. | — |
| **تليماتيكا المركبات** | | |
| [NewLife.JT808](https://github.com/NewLifeX/NewLife.JT808) | سلسلة كاملة لتحديد مواقع المركبات ومراقبتها وفق JT/T 808: تغطي إصدارات البروتوكول 2011/2013/2019 وأكثر من 70 جسم رسالة، مع بوابة TCP ولوحة إدارة ويب وخدمات استهلاك البيانات. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT808?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT808) |
| [NewLife.JT809](https://github.com/NewLifeX/NewLife.JT809) | بروتوكول JT/T 809 لربط المنصّات وفق المعيار الوزاري: يوفّر العميل والخادم لمنصّات الإشراف على النقل بين المستويات الأعلى والأدنى، ويدعم تشفير الوصلة، ويغطي رسائل الأعمال في الإصدارات 2011/2013/2019. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT809?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT809) |
| [NewLife.JT1078](https://github.com/NewLifeX/NewLife.JT1078) | بروتوكول JT/T 1078 لفيديو المركبات: يحلّل RTP ويعيد تغليفه بصيغتي FLV/fMP4، ويوفّر الوصول عبر TCP/UDP والبث المباشر عبر HTTP/WebSocket وإعادة تشغيل التسجيلات. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT1078?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT1078) |
| **مكوّنات المجال** | | |
| [NewLife.Office](https://github.com/NewLifeX/NewLife.Office) | مكتبة مستندات مكتبية مفتوحة المصدر لـ .NET: تقرأ وتكتب Excel وWord وPPT وPDF وغيرها بشكل موحّد بلا اعتماديات خارجية، وتوفّر للتحرير بالذكاء الاصطناعي لقطات للبنية ورقعًا مرتبطة بنقاط إرساء. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Office?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Office) |
| [NewLife.Audio](https://github.com/NewLifeX/NewLife.Audio) | مكتبة معالجة صوتية متعدّدة المنصات لـ .NET: تنفّذ الترميز وفك الترميز وDSP والمعالجة المسبقة للكلام وقراءة الحاويات وكتابتها بأسلوب مُدار أولًا، مع إمكانية تركيب سلسلة الإشارات بحرية. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Audio?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Audio) |
| [NewLife.Video](https://github.com/NewLifeX/NewLife.Video) | مكتبة فيديو لـ .NET موجّهة لمراقبة إنترنت الأشياء والبث المباشر: تنظّم الترميز وفك الترميز والحاويات ودفع البث عبر API على مستوى الإطار، وتغطي ONVIF وGB/T 28181 وغيرها من سيناريوهات الفيديو. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Video?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Video) |
| [NewLife.Map](https://github.com/NewLifeX/NewLife.Map) | توحّد واجهة IMap واحدة خدمات الخرائط مثل Baidu وAMap وTencent وTianditu، مع تحويل الإحداثيات وقاطع الدائرة متعدّد المفاتيح مدمجين، بحيث ينتقل التطبيق بين المزوّدين دون تعديل الشيفرة. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Map?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Map) |
| [NewLife.IP](https://github.com/NewLifeX/NewLife.IP) | مكتبة تحديد موقع عناوين IPv4 موجّهة للخوادم: تعتمد دون اتصال بحثًا ثنائيًا بالتعيين في الذاكرة لتجنّب تحميل الجدول كاملًا، وتوفّر في الوضع المتصل استعلامًا اختياريًا مع تخزين مؤقت، وملف البيانات يُحدَّث تلقائيًا. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IP?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IP) |
| [NewLife.Holiday](https://github.com/NewLifeX/NewLife.Holiday) | مكتبة عطل صينية تعمل دون اتصال للحضور والجداول والفوترة: تضمّ ترتيبات العطل وأيام العمل المعدّلة للسنوات السابقة، ويمكنها استنتاج السنوات المستقبلية، مع التقويم القمري والفصول الشمسية الأربعة والعشرين. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Holiday?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Holiday) |
| **الأدوات والمنتجات** | | |
| [CrazyCoder](https://github.com/NewLifeX/XCoder) | صندوق أدوات متعدّد المنصات ويعمل دون اتصال للمطوّرين وفِرق التشغيل: يدمج توليد الشيفرة وتصحيح الشبكات والأجهزة الصناعية والتشفير وفك التشفير والتعبيرات النمطية ومعالجة النصوص وغيرها. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCoder?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCoder) |
| [NewLife.UnitTest](https://github.com/NewLifeX/NewLife.UnitTest) | مكتبة للتحكّم في ترتيب تنفيذ اختبارات xUnit: تدعم التنفيذ بترتيب الشيفرة المصدرية، ويمكنها تحديد الأولوية بسمة TestOrder، لتعمل الحالات المعتمدة على تسلسل معيّن كما هو متوقّع. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UnitTest?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UnitTest) |
| [XProxy](https://github.com/NewLifeX/XProxy) | مضيف خادم وكيل: تستضيف العملية الواحدة إعادة توجيه منافذ NAT والوكيل الأمامي والعكسي لـ HTTP، ويمكن تثبيتها خدمة نظام، وتدعم التحديث الفوري للتهيئة وNativeAOT. | — |
| [GitCandy](https://github.com/NewLifeX/GitCandy) | منصة Git للاستضافة الذاتية جاهزة للاستخدام: تدعم المستودعات العامة والخاصة والصلاحيات على مستويي الفِرق والأفراد، وتضمّ تصفّح الشيفرة ومراجعة Blame وتدقيق العمليات. | — |
| [LuckyClover](https://github.com/NewLifeX/LuckyClover) | مثبّت بيئة تشغيل .NET يمكن تشغيله من مضيف أقدم: يختار تلقائيًا إصدار LTS/STS وفق النظام ويثبّته بصمت، ويغطي إصدارات Windows القديمة وLinux. | — |

> تعرض الشارات الحزمة الرئيسية لكل مشروع؛ ويعرض OPC حزمتي UA وDA جنبًا إلى جنب، أما بقية حزم السمات وحزم الإضافات والحزم التابعة فمذكورة في صفحاتها على NuGet. للمكوّنات الأخرى غير المدرجة في الجدول (إضافات Office وبرامج تشغيل البروتوكولات والسمات وغيرها) انظر [منظمة NewLifeX](https://github.com/NewLifeX) و[newlifex.com](https://newlifex.com).

## الفريق

<img src="https://newlifex.com/logo.png" width="48" align="right" alt="NewLife" />

تأسّس فريق NewLife في عام 2002، وكرّس أكثر من عشرين عامًا لمنظومة تقنيات .NET وإنترنت الأشياء والذكاء الاصطناعي، ويقود ما يقارب 100 مشروع مفتوح المصدر (تضمّ خريطة المنظومة 48 مشروعًا رئيسيًا)، ومبدؤه "لا أسبقية في التعلّم — الإتقان يكسب الاحترام".

تغطي المشاريع مفتوحة المصدر قطاعات الطاقة والخدمات اللوجستية والشحن السريع والرعاية الصحية وإلكترونيات السيارات والتحكّم الصناعي والتعليم والتجارة الإلكترونية العابرة للحدود وإدارة المؤسسات والإنترنت والبيانات الضخمة والابتكار التقني المحلي، وتقدّم لهذه القطاعات حلولًا متكاملة تجمع البرمجيات والعتاد.

نُزّلت المكوّنات مفتوحة المصدر <!--nuget-total:start-->6.97M<!--nuget-total:end--> مرة من NuGet (على مستوى المنظومة بأكملها، حتى 2026-12).

الموقع: https://newlifex.com · المنظمة مفتوحة المصدر: https://github.com/NewLifeX · NuGet: https://www.nuget.org/profiles/newlife

<details>
<summary>حساب WeChat الرسمي: 智能大石头 (امسح للاشتراك)</summary>

![智能大石头](https://newlifex.com/stone.jpg)

</details>

## الترخيص

هذا المشروع مرخّص بموجب رخصة [MIT](LICENSE).
