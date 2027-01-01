# NewLife.MySql — 순수 C# 고성능 MySQL 드라이버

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
🌐 [English](README.md) | [简体中文](README.zh-CN.md) | [繁體中文](README.zh-TW.md) | [Español](README.es.md) | [Deutsch](README.de.md) | [日本語](README.ja.md) | [Français](README.fr.md) | [Português](README.pt.md) | [Русский](README.ru.md) | [العربية](README.ar.md)
<!-- lang:end -->

**NewLife.MySql**은 NewLife 팀이 만든 순수 C# MySQL 클라이언트 드라이버입니다. 표준 ADO.NET 인터페이스를 기반으로 MySQL 프로토콜 계층(Protocol Version 10)을 TCP 위에 직접 구현했습니다. 의존성은 `NewLife.Core` 하나뿐이며, **서드파티 의존성 제로**, **전 구간 진정한 비동기**, **MIT 라이선스**로 상업적 사용도 부담이 없습니다.

독자적인 **파이프라인 배치 실행**(Pipeline)은 로컬 실측에서 1,000행 배치 쓰기를 2,473ms에서 70ms로 단축합니다(행 단위 자동 커밋 기준 35×). 배치가 크고 네트워크 지연이 높을수록 효과가 커져 빅데이터 배치 작업과 信创(중국 자체 기술) 대체 시나리오에 적합합니다.

---

## 설계 목표

| 목표 | 설명 |
|------|------|
| **가볍고 최소한의 기능** | 표준 ADO.NET의 CRUD, 트랜잭션, 매개변수화 쿼리, 저장 프로시저, 배치 작업만 제공 |
| **고성능** | 추가 메모리 할당 제로(`ArrayPool` / `OwnerPacket`), 진정한 비동기 I/O, 파이프라인 배치 실행 |
| **순수 국산(중국) 스택** | 핵심 코드를 완전히 자체 통제하여 MIT 라이선스로 copyleft 의무가 없고 信创 환경에 적합 |
| **빅데이터 친화** | 딕셔너리 매개변수 집합 / 배열 바인딩 / 파이프라인 / 다중 행 VALUES / DbBatch로 수만 행부터 수백만 행까지 대응 |
| **폭넓은 호환성** | 모든 버전의 `net45` ~ `net11`, MySQL 5.x ~ 9.0+, OceanBase / TiDB / Doris / Aurora / CloudSQL 호환, `net8.0+`에서 NativeAOT 지원 |

## 핵심 기능

| 기능 | 설명 |
|------|------|
| 연결 관리 | MySQL 5.x / 8.0 / 9.0+, 다양한 인증 방식: `mysql_native_password` + `caching_sha2_password` + `authentication_webauthn` |
| Unix Socket | TCP 오버헤드 없이 Unix Domain Socket 로컬 연결 지원 |
| 압축 프로토콜 | zlib 압축 전송(`UseCompression`)을 지원하며, 선택적 `NewLife.MySql.Zstd` 패키지로 zstd를 사용할 수 있습니다 |
| 쿼리 실행 | `ExecuteReader` / `ExecuteScalar` / `ExecuteNonQuery`, 완전한 ADO.NET 인터페이스 |
| 매개변수화 쿼리 | `@parameter-name` 구문으로 클라이언트 측에서 매개변수를 치환하고 자동 이스케이프로 인젝션 방지 |
| 준비된 문 | `Prepare()`는 `COM_STMT_PREPARE` 바이너리 프로토콜을 사용하며, 전역 `UseServerPrepare` 스위치를 선택적으로 사용 |
| 배치 작업 | `ExecuteBatch` / `ExecuteArrayBatch` / 파이프라인 / 다중 행 VALUES / DbBatch / `MySqlBulkCopy` |
| 파이프라인 실행 | `Pipeline=true`는 배치로 보내고 배치로 받아 네트워크 왕복이 한 번뿐; 로컬 실측 1,000행 배치에서 35배, 배치가 크고 지연이 높을수록 효과가 커짐 |
| 트랜잭션 | `BeginTransaction` / `Commit` / `Rollback`, 네 가지 격리 수준, 자동 롤백 |
| 저장 프로시저 | `CommandType.StoredProcedure`, IN/OUT 매개변수 지원 |
| SSL/TLS | `SslMode=Preferred/Required`, TLS 1.2/1.3 지원 |
| 연결 풀 | 기본 활성화, 연결 문자열 단위로 풀링, 수명과 유휴 검증 설정 가능, 자동 상태 확인과 재활용 |
| 비동기 메서드 | 전 구간 `async/await`: `OpenAsync` / `ExecuteReaderAsync` / `ReadAsync` 등 |
| 스키마 조회 | Tables / Columns / Indexes / Databases 등의 메타데이터와 확장 인덱스/외래 키 조회 |
| DbDataSource | .NET 7+ 스타일 `MySqlDataSource`, 의존성 주입 지원 |
| 추적 | 내장 `ActivitySource` 계측(소스 이름 `NewLife.MySql`)으로 Open / Execute / Commit / Rollback 스팬을 생성하며, OpenTelemetry 안정 시맨틱 규약을 따르고 구독자가 없을 때는 오버헤드가 없음 |
| DbBatch | .NET 6+ 표준 ADO.NET 배치 API |
| 공간 데이터 | MySQL Geometry 타입, `MySqlGeometry` WKB 래퍼 |
| EF Core | 별도의 `NewLife.MySql.EntityFrameworkCore` 패키지로 지원 |
| XCode 통합 | `MySqlClientFactory`를 통해 자동 등록되어 XCode ORM과 매끄럽게 연동 |

---

## 주요 특징

### 🚀 파이프라인 배치 실행(Pipeline)

`COM_STMT_PREPARE + COM_STMT_EXECUTE` 바이너리 프로토콜을 기반으로 한 독자적인 파이프라인 모드입니다:

- **1단계**: 모든 EXECUTE 패킷을 한 번에 만들어 보내고 마지막 패킷에서만 플러시
- **2단계**: OK/Error 응답을 순서대로 한 번에 읽어 영향받은 행 수를 누적
- TCP 스택이 작은 패킷을 병합(Nagle 알고리즘)하므로 네트워크 왕복은 한 번뿐

**실측 데이터**(.NET 10 + MySQL 8.0.26 localhost, 파이프라인 + 트랜잭션 대 행 단위 자동 커밋 기준):

| 시나리오 | 행 단위 기준 | Pipeline(tx) | 배속 |
|------|------:|------:|------:|
| 100행 INSERT | 244ms | 20ms | 12.2배 |
| 1,000행 INSERT | 2,473ms | 70ms | **35.3배** |

**세 드라이버 성능 데이터**(10,000행 배치 작업):

| 작업 | NewLife 파이프라인 + 배열 바인딩(tx) | MySql.Data 준비된 루프(tx) | MySqlConnector 준비된 루프(tx) |
|------|------:|------:|------:|
| INSERT | 814ms | 1,089ms | 1,135ms |
| UPDATE | 856ms | 1,151ms | 1,196ms |
| DELETE | 816ms | 1,091ms | 1,126ms |

> 로컬 LAN에서도 수천 행에서 **35×** 속도 향상을 달성하며, 배치 크기와 지연이 클수록 효과가 커집니다. MySql.Data와 MySqlConnector에는 동등한 배열 바인딩/파이프라인 API가 없어, 표의 경쟁사 수치는 트랜잭션 내 준비된 명령문 루프로 측정했습니다. `MySqlBatch`/`AllowBatch` 다중 문장 경로는 이 테스트에 포함되지 않았습니다. 자세한 데이터와 방법은 [성능 테스트 보고서](Doc/性能测试报告.md)를 참고하세요.

### 📊 읽기 경로와 선택 기준

**읽기 성능**(10,000행, ms, 낮을수록 좋음; NewLife는 드라이버 내장 `ReadTableAsync`/`ReadModelsAsync`를 사용하고, 나머지 두 드라이버는 동일한 NewLife `DbTable` 도우미를 ADO.NET 리더 위에서 사용):

| 시나리오 | NewLife | MySql.Data | MySqlConnector | 비고 |
|------|------:|------:|------:|------|
| 대량 읽기(BulkRead) | **6.61** | 9.11 | 6.98 | MySqlConnector보다 5% 낮음, MySql.Data보다 27% 낮음 |
| DbTable 채우기 | **6.67** | 22.34 | 6.95 | MySqlConnector보다 4% 낮음, MySql.Data보다 70% 낮음 |
| 엔터티 매핑(ReadModels) | **6.72** | 24.38 | 10.01 | MySqlConnector보다 33% 낮음, MySql.Data보다 72% 낮음 |
| 행 단위 포인트 조회 | 1,181 | 1,374 | **1,141** | MySqlConnector보다 3.5% 높음, MySql.Data보다 14% 낮음 |

> MySqlConnector는 성숙한 고성능 드라이버이며 범용으로 우수한 선택입니다. 위 수치는 단일 로컬 환경에서 측정한 것이므로 자신의 스키마와 네트워크에서 검증하세요. 전체 방법론: [성능 테스트 보고서](Doc/性能测试报告.md).

**드라이버 선택**

| 우선순위가 ...라면 | 권장 드라이버 |
|------|------|
| 대용량 배치 DML, 내장 엔터티 매핑, net45 대상 또는 국산 데이터베이스 적응 | NewLife.MySql |
| 최대 규모의 커뮤니티와 ORM/도구 생태계, 우수한 전반적 성능 | MySqlConnector |
| Oracle 상용 지원과 공식 인증 | MySql.Data |

세 드라이버 모두 프로덕션에 적합합니다. 벤치마크 차이는 하드웨어, 네트워크, 스키마, 워크로드에 따라 달라집니다.

### 🔧 여섯 가지 배치 작업 방식

| 방식 | API | 사용 사례 |
|------|-----|---------|
| 딕셔너리 매개변수 집합 | `ExecuteBatch` | 컬렉션으로 동적 매개변수를 공급 |
| 값 배열 바인딩 | `ExecuteBatchValues` | 대량 가져오기(`MySqlBulkCopy` 내부), 딕셔너리/매개변수 객체 할당 제로 |
| 배열 바인딩 | `ExecuteArrayBatch` | 대용량 DML, Oracle 스타일 |
| 파이프라인 | `Pipeline=true` | 수만 / 수십만 행, 데이터 센터 간 |
| 다중 행 VALUES | SQL 연결 | 순수 INSERT 배치 |
| DbBatch(.NET 6+) | `CreateBatch` | 서로 다른 SQL 문의 혼합 배치 |

### 🛡️ 서드파티 의존성 제로

(역시 NewLife 팀이 만든) `NewLife.Core`에만 의존하므로 MIT 라이선스로 copyleft 의무가 없고, 상업적 사용이 자유로우며, 信创 환경과 보안 감사가 엄격한 시나리오에 적합합니다.

### ⚡ 극한의 성능 최적화

- `ArrayPool<T>` + `OwnerPacket`으로 추가 할당 제로
- 완전히 풀링된 `Pool.StringBuilder` / `Pool.MemoryStream`
- 전 구간 `async/await`, `sync-over-async` 안티패턴 없음
- 필요한 필드만 읽는 간결한 프로토콜 파싱

### 🌐 폭넓은 호환성

- **프레임워크**: `net45` / `net461` / `netstandard2.0` / `netstandard2.1` / `net6.0` / `net8.0` / `net10.0` / `net11.0`
- **NativeAOT**: `net8.0+`는 트리밍과 NativeAOT를 지원합니다(`IsAotCompatible`, `AotSmoke` 스모크 테스트와 회귀 방지를 위한 CI RID + 트림 모드 매트릭스 포함; 필수는 win-x64 / linux-x64 / linux-arm64, partial/full 트림과 LoongArch linux-la64는 관찰 기간), [AOT 호환성 평가](Doc/AOT兼容性评估.md) 참고
- **MySQL**: 5.5 ~ 9.0+, `mysql_native_password` + `caching_sha2_password`
- **호환 데이터베이스**: OceanBase, TiDB, Doris(자동 감지), Aurora / CloudSQL(클라우드 데이터베이스), MariaDB(기본 지원)
- **조건부 컴파일**: 프레임워크별 최적 구현을 자동 선택

---

## 기능 비교

세 드라이버 모두 활발히 유지관리되며 프로덕션에 적합합니다. “—”는 내장된 동등 기능이 없다는 뜻이며 구현이 불가능하다는 의미는 아닙니다. 기능은 각 프로젝트의 소스 코드와 문서로 확인했습니다(2026-11).

| 기능 | NewLife.MySql | MySqlConnector | MySql.Data (Oracle) |
|------|:---:|:---:|:---:|
| **유지관리 / 커뮤니티** | NewLife 팀, NewLife 생태계 중심 | 오픈소스 커뮤니티, 폭넓은 채택 | Oracle, 상용 지원 |
| **라이선스** | **MIT** | MIT | GPLv2 + FOSS 예외 또는 상용 라이선스 |
| **패키지 의존성** | **1**(NewLife.Core) | 1~4(대상 프레임워크에 따라) | 5~6 |
| **대상 프레임워크** | net45~net11 | net462~net11 | net462~net11 |
| **진정한 비동기 I/O** | ✅ | ✅ | ✅(8.0.33+) |
| **파이프라인 준비된 배치** | ✅ `Pipeline` + 배열 바인딩 | —(`MySqlBatch`가 명령을 연결) | —(`AllowBatch` 다중 문장) |
| **딕셔너리 매개변수 집합 배치** | ✅ | — | — |
| **배열 바인딩 배치** | ✅ | — | — |
| **DbBatch(.NET 6+)** | ✅ | ✅ | — |
| **DbDataSource(.NET 7+)** | ✅ | ✅ | — |
| **DataAdapter** | ✅ | ✅(동기 전용) | ✅ |
| **대량 가져오기** | ✅ MySqlBulkCopy | ✅ MySqlBulkCopy | ✅ MySqlBulkLoader |
| **WebAuthn 인증** | ✅ | — | ✅ |
| **Unix Socket** | ✅ | ✅ | ✅ |
| **압축** | ✅ zlib + 선택적 zstd | ✅ zlib; zstd(.NET 11) | ✅ zlib |
| **OpenTelemetry 추적** | ✅ 내장 | ✅ 내장 | ✅ 별도 패키지(8.1+) |
| **EF Core / EF6** | ✅ 둘 다 자체 개발 | ✅ EF Core(Pomelo) | ✅ 공식 |
| **NativeAOT(net8.0+)** | ✅ | ✅ | — |
| **XCode ORM 통합** | ✅ | — | — |
| **국산 DB 자동 감지(OceanBase/TiDB/Doris)** | ✅ | —(MySQL 호환으로 사용 가능) | —(MySQL 호환으로 사용 가능) |

> 의존성 수는 NuGet 메타데이터(2026-11) 기준입니다. 의존성이 적을수록 보안 감사가 쉬워지고, 많을수록 추가 기능을 제공할 수 있습니다. 전체 기능과 아키텍처 분석은 [아키텍처](Doc/架构设计.md)와 [경쟁 분석](Doc/竞品分析报告.md)을 참고하세요.

---

## 설치

```shell
dotnet add package NewLife.MySql
```

```xml
<PackageReference Include="NewLife.MySql" Version="1.0.*" />
```

zstd 압축을 사용하려면 선택적 패키지를 추가로 설치하고 알고리즘을 선택하세요:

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

## 빠른 시작

### 연결 문자열

```
Server=localhost;Port=3306;Database=mydb;User Id=root;******;
```

| 매개변수 | 별칭 | 기본값 | 설명 |
|------|------|--------|------|
| Server | DataSource, Data Source | - | 서버 주소 |
| Port | - | 3306 | 포트 번호 |
| Database | - | - | 데이터베이스 이름 |
| UserID | Uid, User Id, User | - | 사용자 이름 |
| Password | Pass, Pwd | - | 비밀번호 |
| ConnectionTimeout | Connection Timeout | 15 | 연결 제한 시간(초) |
| CommandTimeout | Default Command Timeout | 30 | 명령 제한 시간(초) |
| SslMode | Ssl Mode | Preferred | SSL 모드(None/Preferred/Required/VerifyCA/VerifyFull/VerifyIdentity) |
| UseServerPrepare | Use Server Prepare | false | 전역 서버 측 준비 스위치 |
| Pipeline | Pipelining | false | 파이프라인 실행 스위치 |

### 연결 열기

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=mydb;User Id=root;******;");
conn.Open();
// The connection is closed automatically and returned to the pool when the using scope ends
```

### 결과 집합 조회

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

### 스칼라 조회

```csharp
using var cmd = new MySqlCommand(conn, "SELECT COUNT(*) FROM users");
var count = cmd.ExecuteScalar();
```

### DML 실행

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES('Tom', 25)");
var affectedRows = cmd.ExecuteNonQuery();

// Shortcut
var rows = conn.ExecuteNonQuery("DELETE FROM logs WHERE created < '2024-01-01'");
```

---

## 매개변수화 쿼리

`@parameter-name` 구문으로 매개변수를 바인딩하며, 값은 자동으로 이스케이프되어 인젝션을 방지합니다:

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

**지원하는 매개변수 타입**:

| .NET 타입 | SQL 리터럴 예 |
|-----------|---------------|
| `String` | `'hello'`(특수 문자는 자동 이스케이프) |
| `Int32` / `Int64` 및 기타 숫자 타입 | `42` |
| `Boolean` | `1` 또는 `0` |
| `DateTime` | `'2025-07-01 12:30:00'` |
| `Byte[]` | `X'CAFE'` |
| `MySqlGeometry` | WKB 형식의 기하 데이터 |
| `Guid` | `'01234567-89ab-cdef-...'` |
| `Enum` | 숫자로 변환 |
| `null` / `DBNull.Value` | `NULL` |

---

## 트랜잭션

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

네 가지 격리 수준을 지원합니다: `ReadUncommitted` / `ReadCommitted` / `RepeatableRead`(기본값) / `Serializable`

```csharp
using var tr = conn.BeginTransaction(IsolationLevel.ReadCommitted);
```

트랜잭션이 커밋이나 롤백 없이 Dispose되면 자동으로 롤백됩니다.

---

## 저장 프로시저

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

## 준비된 문

`Prepare()`로 SQL을 서버에서 컴파일하며, 이후 실행은 바이너리 프로토콜을 사용합니다:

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

연결 문자열로 전역 활성화하여 모든 매개변수화 쿼리가 자동으로 바이너리 프로토콜을 사용하도록 할 수도 있습니다:

```
UseServerPrepare=true;
```

---

## 배치 작업

### 방식 A: 딕셔너리 매개변수 집합

동일한 SQL에 여러 매개변수 집합을 바인딩하여 실행하며, 내부에서 자동으로 준비합니다:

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

### 방식 B: 배열 바인딩(Oracle 스타일)

매개변수 값에 배열을 지정하고 실행 횟수를 명시합니다:

```csharp
using var cmd = new MySqlCommand(conn, "INSERT INTO users(name, age) VALUES(@name, @age)");
cmd.Parameters.AddWithValue("name", new[] { "Alice", "Bob", "Charlie" });
cmd.Parameters.AddWithValue("age", new[] { 25, 30, 22 });

var totalAffected = cmd.ExecuteArrayBatch(3);
// or await cmd.ExecuteArrayBatchAsync(3);
```

### 방식 C: 파이프라인 실행

연결 문자열에서 `Pipeline=true`를 활성화하면 네트워크 왕복 한 번으로 배치 전송과 배치 수신을 수행합니다:

```csharp
var connStr = "Server=localhost;Database=mydb;User Id=root;******;Pipeline=true;";
using var conn = new MySqlConnection(connStr);
conn.Open();

using var cmd = new MySqlCommand(conn, "UPDATE users SET age=@age WHERE name=@name");
cmd.Parameters.AddWithValue("age", agesArray);    // Int32[10000]
cmd.Parameters.AddWithValue("name", namesArray);   // String[10000]
var totalAffected = cmd.ExecuteArrayBatch(10000);
```

파이프라인은 INSERT / UPDATE / DELETE에 모두 적용되며, 딕셔너리 매개변수 집합이나 배열 바인딩과 조합할 수 있습니다. 네트워크 지연이 클수록(예: 데이터 센터 간) 이점이 커집니다.

### 방식 D: 다중 행 VALUES

```csharp
var sql = "INSERT INTO users(name, age) VALUES('Alice', 25), ('Bob', 30), ('Charlie', 22)";
conn.ExecuteNonQuery(sql);
```

### 방식 E: DbBatch API(.NET 6+)

```csharp
var batch = conn.CreateBatch();
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X1', 10)"));
batch.BatchCommands.Add(new MySqlBatchCommand("INSERT INTO users(name, age) VALUES('X2', 20)"));
batch.BatchCommands.Add(new MySqlBatchCommand("UPDATE users SET age = age + 1 WHERE name = 'X1'"));

using var reader = batch.ExecuteReader();
```

---

## EF Core 지원

`NewLife.MySql.EntityFrameworkCore` 패키지는 .NET 6 / .NET 8 / .NET 10 / .NET 11을 지원하는 EF Core 데이터베이스 공급자를 제공합니다.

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

**지원 기능**:

| 기능 | 설명 |
|------|------|
| 타입 매핑 | Int / Long / String / DateTime / Decimal / Guid / Boolean / Byte[] |
| 쿼리 변환 | LINQ → MySQL 구문(백틱, LIMIT/OFFSET) |
| 메서드 변환 | Contains / StartsWith / EndsWith / ToUpper / ToLower / Trim / Replace / Substring / Length |
| 멤버 변환 | DateTime.Year / Month / Day / Hour / Minute / Second |
| 마이그레이션 지원 | CreateTable / AlterColumn / AddColumn / DropColumn / RenameTable / CreateIndex / DropIndex |
| 값 생성 전략 | AUTO_INCREMENT 자동 증가 기본 키 |

---

## SSL/TLS 암호화 연결

```csharp
// Encrypt if the server supports it, otherwise use plaintext
var connStr = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Preferred;";

// Require encryption; throw if the server does not support it
var connStr2 = "Server=localhost;Database=mydb;User Id=root;******;SslMode=Required;";
```

| SslMode | 동작 |
|---------|------|
| `None` / `Disabled` | SSL을 사용하지 않음 |
| `Preferred` | 암호화를 우선하고, 지원하지 않으면 평문으로 폴백(기본값) |
| `Required` | 암호화를 강제 |
| `VerifyCA` / `VerifyFull` / `VerifyIdentity` | 인증서 체인과 호스트 이름을 검증하고 불일치 시 예외를 발생시킵니다 |

---

## 스키마 정보 조회

```csharp
var databases = conn.GetSchema("Databases");  // Database list
var tables = conn.GetSchema("Tables");         // Table list
var columns = conn.GetSchema("Columns");       // Column information
var indexes = conn.GetSchema("Indexes");       // Index information
```

---

## 비동기 메서드

모든 핵심 작업은 비동기 버전을 지원합니다:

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

## 추적(OpenTelemetry)

드라이버에는 `ActivitySource` 계측이 내장되어 있으며(소스 이름 `NewLife.MySql`), `Open`(연결), `Execute`(명령, 리더 수명 포함), `Commit` / `Rollback`(트랜잭션) 네 종류의 스팬을 생성합니다. 속성은 OpenTelemetry 안정 데이터베이스 시맨틱 규약(`db.system.name` / `db.query.text` / `server.address` / `error.type` 등)을 따릅니다. OpenTelemetry SDK는 사용하는 쪽에서 제공하며, 드라이버는 어떤 의존성도 추가하지 않습니다:

```csharp
using var tracerProvider = Sdk.CreateTracerProviderBuilder()
    .AddSource("NewLife.MySql")
    .AddOtlpExporter()
    .Build();
```

- **적용 범위**: `net6.0` 이상, 하위 버전이나 구독자가 없을 때는 오버헤드 없는 no-op
- **개인정보 참고**: `db.query.text`는 명령 텍스트를 기록하므로, 리터럴이 텔레메트리에 남지 않도록 매개변수화 쿼리를 사용하는 것이 좋습니다

---

## 연결 풀

연결 풀은 기본으로 활성화되어 있으며 별도 설정이 필요 없습니다. 서로 다른 연결 문자열마다 독립적인 풀이 만들어집니다.

- 연결을 열면 풀에서 자동으로 가져옴
- 연결을 닫으면 자동으로 반환(TCP 연결은 끊지 않음)
- 유효하지 않은 연결은 자동으로 제거
- 필요할 때 새 연결 생성
- **네트워크 단절 후 자동 재연결**: 끊긴 연결을 감지하면 자동으로 재시도하여 장시간 실행 시나리오의 안정성을 높임

### 연결 풀 매개변수

| 매개변수 | 기본값 | 설명 |
|------|--------|------|
| MinPoolSize | 0 | 최소 연결 수 |
| MaxPoolSize | 100 | 최대 연결 수 |
| ConnectionLifeTime | 0 | 연결 수명(초), 0은 만료 없음 |
| ConnectionIdleTime | 300 | 유휴 제한 시간(초), 경과하면 연결 회수 |
| ValidationInterval | 30 | 유휴 검증 주기(초) |
| PoolExpireTime | 600 | 전체 연결 풀의 유휴 만료 시간(초), `0`은 정리 비활성화 |

```csharp
var connStr = "Server=localhost;Database=mydb;...;MinPoolSize=5;MaxPoolSize=50;ConnectionLifeTime=3600;";
```

---

## XCode ORM 통합

`MySqlClientFactory`를 통해 XCode의 MySQL 드라이버로 자동 등록됩니다:

```csharp
using XCode.DataAccessLayer;

DAL.AddConnStr("mysql", "Server=localhost;Database=mydb;User Id=root;******;", null, "MySql");

var dal = DAL.Create("mysql");
var tables = dal.Tables;
```

---

## 데이터베이스 전환

### ChangeDatabase(권장)

```csharp
using var conn = new MySqlConnection("Server=localhost;Database=db1;...");
conn.Open();
conn.ChangeDatabase("db2"); // Internally Close + Reopen
```

> ⚠️ 트랜잭션 도중 전환은 지원하지 않습니다(트랜잭션이 유실됩니다). 데이터베이스마다 독립적인 연결을 만드세요.

### SqlClient.SetDatabaseAsync(저수준 API)

```csharp
await conn.Client.SetDatabaseAsync("information_schema"); // COM_INIT_DB
```

연결을 닫지 않고 서버 측의 현재 데이터베이스만 전환하므로, 임시 조회 시나리오에 적합합니다.

---

## OceanBase / TiDB 지원

드라이버는 핸드셰이크 패킷의 버전 문자열에서 데이터베이스 유형을 자동으로 감지하며, 연결 방법은 MySQL과 완전히 동일합니다:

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

기본 SQL, 트랜잭션, 매개변수화 쿼리, 배치 작업 모두 호환됩니다.

---

## 대상 프레임워크

| 프레임워크 | 설명 |
|------|------|
| `net45` / `net461` | .NET Framework, 레거시 프로젝트와 호환 |
| `netstandard2.0` / `netstandard2.1` | 크로스 플랫폼 호환, 비동기 Dispose 지원 |
| `net6.0` | DbBatch API 추가 지원 |
| `net10.0` / `net11.0` | 최신 .NET, 최적의 성능 |

---

## NativeAOT 배포

`net8.0+` 대상 프레임워크에서 드라이버는 실제 NativeAOT 게시 검증을 통과했습니다(로컬 측정과 win-x64, linux-x64 CI, 27개 스모크 시나리오 전부 통과, ILC 경고 0건, 엔티티 매핑 경로는 `IsDynamicCodeSupported=False`에서 실행). 네이티브 바이너리를 게시할 때 **호출 측 수정이 필요 없으며**, CI는 RID 매트릭스(win-x64 / linux-x64 / linux-arm64 / win-arm64 / osx-x64 / osx-arm64 / musl, 그리고 LoongArch linux-la64 QEMU 에뮬레이션 스모크 테스트)와 트림 모드(`TrimMode=partial` 및 `full`; 뒤의 두 그룹은 관찰 기간)로 회귀를 지속적으로 감시합니다:

```xml
<PropertyGroup>
  <PublishAot>true</PublishAot>
</PropertyGroup>
```

```powershell
dotnet publish -c Release -r linux-x64
```

| 항목 | 내용 |
|------|------|
| 범위 | `net8.0+`; `net6.0`은 실험적 스위치가 필요하며 그 이전 프레임워크는 지원하지 않음 |
| 검증된 기능 | 연결/인증(핸드셰이크 연결 속성 포함), 동기 및 비동기 쿼리, 서버 측 준비, 배치(딕셔너리/배열/값 배열/파이프라인), 트랜잭션, 저장 프로시저, Schema 메타데이터, DbDataSource, DataAdapter, MySqlBulkCopy, 압축 프로토콜, binlog 구독, 추적 |
| 참고 | `MySqlDataAdapter`의 Fill/FillSchema/Update 계열에는 `RequiresUnreferencedCode` 주석이 있으며(`DbDataAdapter`와 동일), 트리밍된 애플리케이션은 System.Data 의미론에 따라 호출 지점에서 보존 책임을 선언해야 함. 엔티티 매핑(`ReadModelsAsync<T>`)은 런타임에 분기하며, JIT에서는 `Expression.Compile`, NativeAOT/트리밍 빌드에서는 리플렉션을 사용하고 두 경로 모두 인터프리터가 필요 없음 |
| 트림 모드 | full 트림 NativeAOT 외에도 .NET 8 기본 `TrimMode=partial`과 `PublishTrimmed=true` 조합이 검증됨(IL 경고 없음, 스모크 통과); CI의 `native-smoke-trim` 작업 참고 |
| 모바일 | iOS는 AOT를 강제하고 Android 스토어 게시는 기본적으로 트리밍함; `MobileSmoke` 샘플에 `-p:MobileSmokeLinkMode=SdkOnly`를 붙이면 실제 링커 트리밍을 검증할 수 있음 |
| 상세 평가 | [AOT 호환성 평가](Doc/AOT兼容性评估.md) |

---

## 참고 사항

1. **MySQL 버전**: 5.x 이상 지원, 8.0+ 권장
2. **문자 인코딩**: 기본 UTF-8
3. **ChangeDatabase**: Close/Reopen으로 구현되며 트랜잭션 도중 전환은 지원하지 않으므로 독립적인 연결을 사용하세요
4. **파이프라인 실행**: 배치 DML 작업에만 사용하며 SELECT 쿼리에는 사용하지 않습니다

---

## 관련 문서

| 문서 | 설명 |
|------|------|
| [요구사항](Doc/需求文档.md) | 비전, 핵심 목표, 기능 방향 |
| [기능 목록](Doc/功能清单.md) | 구현/테스트/주석의 3차원 상태 추적 |
| [아키텍처](Doc/架构设计.md) | 아키텍처 개요, 프로토콜 구현, 기술 선택, 설계 결정, 드라이버 비교 |
| [성능 테스트 보고서](Doc/性能测试报告.md) | 배치 쓰기와 읽기 경로의 상세 벤치마크 데이터 |
| [경쟁 분석](Doc/竞品分析报告.md) | 기능, 포지셔닝, 강점과 격차 비교 |
| [변경 로그(중국어)](Doc/ChangeLog.md) | 중국어 릴리스 변경 로그 |
| [변경 로그(영어)](Doc/ChangeLog.en.md) | 영어 릴리스 변경 로그 |
| [简体中文 README](README.zh-CN.md) | 이 영어판과 같은 배치로 유지되는 중국어 문서 |
| [마이그레이션 가이드: MySql.Data → NL](Doc/迁移指南_MySqlData.md) | Oracle 공식 드라이버에서 마이그레이션하는 절차와 유의 사항 |
| [마이그레이션 가이드: MySqlConnector → NL](Doc/迁移指南_MySqlConnector.md) | 주류 커뮤니티 드라이버에서 마이그레이션하는 절차와 유의 사항 |

## 생태계 지도

NewLife 생태계는 의존 관계에 따라 계층이 나뉘며, 각 프로젝트는 버전과 릴리스를 독립적으로 관리합니다. 아래 지도는 모든 NewLife 저장소에서 글자까지 동일하게 유지되며, 각 프로젝트는 코드 저장소와 해당 NuGet 패키지로 연결됩니다.

| 프로젝트 | 한 줄 소개 | 다운로드 |
| --- | --- | --- |
| **기반 계층** | | |
| [NewLife.Core](https://github.com/NewLifeX/X) | NewLife 생태계의 기반 핵심 라이브러리: 로깅, 구성, 캐시, 네트워크, 직렬화, 예약 스케줄링과 APM 추적을 한데 모아 제공하며, 높은 성능과 적은 메모리 할당을 함께 지향합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Core?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Core) |
| [NewLife.XCode](https://github.com/NewLifeX/NewLife.XCode) | 고성능 .NET 데이터 미들웨어: 다단계 캐시, 자동 테이블·데이터베이스 분할과 강력한 형식의 쿼리로 수백억 건 규모의 단일 테이블을 뒷받침하며 수십 종의 데이터베이스와 호환됩니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCode?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCode) |
| [NewLife.Net](https://github.com/NewLifeX/NewLife.Net) | 고성능 .NET 네트워크 통신 라이브러리로 TCP/UDP와 SRMP 프로토콜을 지원하며, 단일 장비에서 177만 pps와 400만 개의 장기 연결을 실측했습니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Net?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Net) |
| [NewLife.Remoting](https://github.com/NewLifeX/NewLife.Remoting) | 통합 .NET 원격 통신 프레임워크: SRMP, HTTP와 WebSocket을 기반으로 RPC, 스트리밍 푸시, 장치 명령 전달과 자동 업데이트를 제공합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Remoting?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Remoting) |
| [NewLife.Agent](https://github.com/NewLifeX/NewLife.Agent) | 장시간 실행되는 .NET 애플리케이션을 위한 크로스 플랫폼 서비스 프레임워크: 프로그램을 시스템 서비스로 설치하고 시작·중지, 모니터링, 재시작과 자가 복구를 통합적으로 제공합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Agent?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Agent) |
| [NewLife.Templates](https://github.com/NewLifeX/NewLife.Zero) | NewLife 프로젝트용 dotnet new 템플릿 모음: 관리 백오피스, WebApi, 데이터 계층, 백그라운드 작업, 시스템 데몬과 네트워크 서비스를 아우릅니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Templates?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Templates) |
| **데이터 저장 및 메시징** | | |
| [NewLife.Redis](https://github.com/NewLifeX/NewLife.Redis) | 고성능 .NET Redis 클라이언트: 마이크로초 수준의 지연 시간이 특징이며, 연결 풀과 메시지 큐를 내장하고 알리바바 클라우드, 텐센트 클라우드와 화웨이 클라우드 Redis에 맞춰 동작합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Redis?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Redis) |
| [NewLife.RocketMQ](https://github.com/NewLifeX/NewLife.RocketMQ) | 순수 관리형 .NET RocketMQ 클라이언트: Remoting과 gRPC 두 프로토콜을 모두 지원하며 서드파티 의존성이 없고, Apache RocketMQ와 여러 클라우드 메시지 큐에 맞춰 동작합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.RocketMQ?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.RocketMQ) |
| [NewLife.MQTT](https://github.com/NewLifeX/NewLife.MQTT) | 서드파티 의존성이 없는 MQTT 프로토콜 구현: 하나의 패키지에서 클라이언트와 브로커를 모두 제공하고 3.1부터 5.0까지 지원하며, 클러스터링, 브리징과 규칙 엔진을 내장했습니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MQTT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MQTT) |
| [NewLife.NovaDb](https://github.com/NewLifeX/NewLife.NovaDb) | 순수 C# 하이브리드 데이터베이스: 임베디드와 네트워크 두 모드로 실행되며, 하나의 엔진이 관계형, 시계열, 메시지 큐와 키-값 저장소를 아우릅니다. 폴더만 복사하면 백업과 마이그레이션이 끝납니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.NovaDb?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.NovaDb) |
| [NewLife.MySql](https://github.com/NewLifeX/NewLife.MySql) | 순수 C#으로 구현한 서드파티 의존성 없는 MySQL ADO.NET 드라이버: 파이프라인 방식의 일괄 쓰기와 전 구간 비동기 처리로 처리량을 높이며 XCode와 EF를 지원합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.MySql?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.MySql) |
| [NewLife.TDengine](https://github.com/NewLifeX/NewLife.TDengine) | 순수 C# TDengine ADO.NET 드라이버: 주소에 따라 REST, WebSocket 또는 네이티브 RPC를 자동으로 선택하며, 앞의 두 방식은 로컬 동적 라이브러리가 필요 없습니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.TDengine?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.TDengine) |
| [NewLife.Presto](https://github.com/NewLifeX/NewLife.Presto) | 순수 C#으로 구현한 서드파티 의존성 없는 ADO.NET 드라이버: 하나의 패키지로 PrestoDB와 Trino를 모두 지원하고 XCode 호환을 우선하며, 읽기 전용 EF Core/EF6도 지원합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Presto?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Presto) |
| **Web 및 분산** | | |
| [NewLife.Cube](https://github.com/NewLifeX/NewLife.Cube) | .NET 백오피스를 빠르게 구축하기 위한 인프라: 엔터티를 정의하면 사용자 권한과 표준 API를 갖춘 관리 백오피스가 완성되며, SSO, OAuth 서버와 멀티테넌트 기능을 내장했습니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube) |
| [NewLife.Cube.Vue](https://github.com/NewLifeX/NewLife.Cube/tree/master/NewLife.Cube.Vue) | Cube용 Vue 3 + Element Plus 프런트엔드 스킨: 백엔드에서 컨트롤러와 필드 메타데이터를 정의하면 바로 사용할 수 있는 CRUD 페이지가 완성되며, 부분 재정의와 마이크로 프런트엔드 조립을 지원합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.Vue?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.Vue) |
| [NewLife.Cube.React](https://github.com/NewLifeX/NewLife.Cube.React) | Cube용 React 19 + Ant Design 6 프런트엔드 스킨: 백엔드 필드 메타데이터에 따라 목록과 폼을 생성하며, NewLife.Cube와 함께 패키지를 추가하기만 하면 완전한 관리 백오피스를 사용할 수 있습니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Cube.React?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Cube.React) |
| [Stardust](https://github.com/NewLifeX/Stardust) | 분산 애플리케이션의 서비스 등록·검색, 구성, 모니터링, 배포와 게이트웨이를 하나의 플랫폼에 모았습니다. 애플리케이션에는 코드 두 줄만 추가하고 노드에는 에이전트 하나만 설치하면 바로 연동됩니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Stardust?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Stardust) |
| [AntJob](https://github.com/NewLifeX/AntJob) | 순수 .NET 기반 분산 작업 스케줄링 및 실시간 데이터 컴퓨팅 플랫폼: 큰 작업을 병렬 샤드로 나누고 실패 시 자동으로 재시도하며, 비즈니스 로직은 핸들러 하나만 작성하면 됩니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AntJob?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AntJob) |
| **AI, UI 및 비전** | | |
| [NewLife.AI](https://github.com/NewLifeX/NewLife.AI) | .NET용 오픈소스 AI 기반 라이브러리: 통합 IChatClient 인터페이스로 47개 모델 서비스 제공업체에 연결하며, 함수 호출, MCP, 멀티모달과 멀티 에이전트 기능을 제공합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.AI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.AI) |
| [ChatAI](https://github.com/NewLifeX/NewLife.AI/tree/master/NewLife.ChatAI) | NewLife.AI 기반의 오픈소스 표준 웹 대화 시스템과 AI 게이트웨이: 멀티모델 대화, 스킬과 사용량 관리를 제공하며, 독립적으로 배포하거나 ASP.NET Core에 포함할 수 있습니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ChatAI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ChatAI) |
| [NewLife.Imaging](https://github.com/NewLifeX/NewLife.Imaging) | 순수 관리형 .NET 이미징 기반 라이브러리: 시스템 그래픽 구성 요소 없이도 여러 형식의 인코딩·디코딩, 픽셀 처리와 2D 렌더링을 수행하며 NativeAOT를 지원합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Imaging?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Imaging) |
| [NewLife.UI](https://github.com/NewLifeX/NewLife.UI) | 산업 제어 HMI, 모니터링 대시보드와 중국 정보기술 자립화 사무 환경을 위한 크로스 플랫폼 UI 프레임워크: 순수 관리형으로 UI 트리, 레이아웃, 스타일과 입력 라우팅을 제공하며, 네이티브 브리지를 우선하고 자체 렌더링을 대안으로 사용합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UI?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UI) |
| [NewLife.Vision](https://github.com/NewLifeX/NewLife.Vision) | .NET용 시각 이해 라이브러리: 픽셀을 검색과 의사 결정에 활용할 수 있는 텍스트, 바코드, 객체와 얼굴 결과로 변환하며, 인식 엔진을 교체할 수 있습니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Vision?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Vision) |
| [NewLife.ML](https://github.com/NewLifeX/NewLife.ML) | 테이블과 스트리밍 데이터를 위한 .NET 머신러닝 라이브러리: 데이터 가져오기, 학습, 저장, 예측의 네 단계로 업무 테이블을 배포 가능한 모델로 바꾸며, ONNX를 통해 외부에서 학습한 결과를 재사용할 수 있습니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.ML?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.ML) |
| **산업 및 IoT** | | |
| [NewLife.IoT](https://github.com/NewLifeX/NewLife.IoT) | 사물인터넷 표준 라이브러리: 통합 드라이버 인터페이스, 사물 모델과 전송 계약을 정의하여 IoT 플랫폼과 하드웨어 드라이버를 분리하고, 시리얼 포트, TCP, HTTP 등 범용 드라이버를 제공합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IoT?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IoT) |
| [NewLife.Modbus](https://github.com/NewLifeX/NewLife.Modbus) | 산업 현장용 Modbus 프로토콜 라이브러리: 마스터와 슬레이브를 모두 지원하고 19개 기능 코드와 TCP/UDP/RTU/ASCII 전송을 아우르며, 연속 주소를 묶어 일괄 수집할 수 있습니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Modbus?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Modbus) |
| [NewLife.Siemens](https://github.com/NewLifeX/NewLife.Siemens) | 지멘스 S7 프로토콜 라이브러리: 순수 관리형으로 S7-200부터 S7-1500까지의 시리즈에 접속하고 DB와 입출력 영역 읽기·쓰기를 지원하며, PLC 시뮬레이터를 내장하고 IoT 표준 드라이버로도 사용할 수 있습니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Siemens?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Siemens) |
| [NewLife.Omron](https://github.com/NewLifeX/NewLife.Omron) | 오므론 PLC 프로토콜 라이브러리: FINS/TCP, FINS/UDP와 HostLink로 이더넷 및 시리얼 포트 모델을 지원하며, 서드파티 의존성 없이 메모리 영역 읽기·쓰기와 장치 모니터링을 구현합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Omron?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Omron) |
| [NewLife.Melsec](https://github.com/NewLifeX/NewLife.Melsec) | 미쓰비시 PLC 통신 라이브러리: 시리얼 FxLinks와 MC, SLMP 이더넷 프레임으로 FX, Q, iQ-R 등 시리즈를 지원하며, 순수 관리형으로 상용 라이선스 라이브러리 없이 동작합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Melsec?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Melsec) |
| [NewLife.Schneider](https://github.com/NewLifeX/NewLife.Schneider) | 슈나이더 PLC 통신 드라이버: Modbus TCP를 기반으로 %MW, %M, %I, %QW 같은 네이티브 주소를 해석하며, 태그 기반 읽기·쓰기와 자동 형 변환으로 프로토콜 세부 사항을 숨깁니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Schneider?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Schneider) |
| [NewLife.OPC](https://github.com/NewLifeX/NewLife.OPC) | OPC UA와 OPC DA 프로토콜 드라이버: 두 종류의 OPC 서버를 IoT 포인트 읽기·쓰기 인터페이스로 통일하고 품질 코드와 타임스탬프가 담긴 결과를 반환하여, 공정 제어와 제조업 데이터 수집에 활용됩니다. | [![OPC UA](https://img.shields.io/nuget/dt/NewLife.OpcUa?style=flat-square&logo=nuget&label=OPC%20UA)](https://www.nuget.org/packages/NewLife.OpcUa) [![OPC DA](https://img.shields.io/nuget/dt/NewLife.OpcDa?style=flat-square&logo=nuget&label=OPC%20DA)](https://www.nuget.org/packages/NewLife.OpcDa) |
| [NewLife.BACnet](https://github.com/NewLifeX/NewLife.BACnet) | BACnet/IP 빌딩 자동화 프로토콜 스택: 순수 관리형으로 장치 검색, 속성 읽기·쓰기, COV 변경 구독과 알람 처리를 구현하며, 클라이언트와 서버를 모두 갖추고 IoT 플랫폼 드라이버로 사용할 수 있습니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.BACnet?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.BACnet) |
| [NewLife.LoRa](https://github.com/NewLifeX/NewLife.LoRa) | LoRaWAN 네트워크 및 애플리케이션 서버 풀스택: 순수 C#으로 구현하여 Semtech 게이트웨이에 연결하고 OTAA/ABP 네트워크 가입, Class A/C 다운링크 스케줄링과 데이터 영속화를 처리합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.LoRa?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.LoRa) |
| [ZeroIoT](https://github.com/NewLifeX/ZeroIoT) | 경량 IoT 플랫폼과 에지 게이트웨이: 사우스바운드는 NewLife.IoT 드라이버로 장치 데이터를 수집하고, 노스바운드는 HTTP/MQTT로 데이터를 보고하고 제어 명령을 내려보냅니다. 사용자 지정 플랫폼의 스캐폴드로 활용할 수 있습니다. | — |
| **차량 텔레매틱스** | | |
| [NewLife.JT808](https://github.com/NewLifeX/NewLife.JT808) | JT/T 808 차량 위치 추적과 모니터링 전 과정: 2011/2013/2019 세 버전 프로토콜과 70개 이상의 메시지 본문을 지원하며, TCP 게이트웨이, 웹 관리와 데이터 소비 서비스를 함께 제공합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT808?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT808) |
| [NewLife.JT809](https://github.com/NewLifeX/NewLife.JT809) | JT/T 809 교통부 표준 플랫폼 간 연동 프로토콜: 상위·하위 운송 감독 플랫폼을 위한 클라이언트와 서버를 제공하고 링크 암호화를 지원하며, 2011/2013/2019 세 버전의 업무 메시지를 모두 지원합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT809?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT809) |
| [NewLife.JT1078](https://github.com/NewLifeX/NewLife.JT1078) | JT/T 1078 차량용 비디오 프로토콜: RTP를 파싱해 FLV/fMP4로 리먹싱하며, TCP/UDP 접속, HTTP/WebSocket 라이브 스트리밍과 녹화 영상 재생을 제공합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.JT1078?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.JT1078) |
| **도메인 컴포넌트** | | |
| [NewLife.Office](https://github.com/NewLifeX/NewLife.Office) | .NET용 오픈소스 오피스 문서 라이브러리: 외부 의존성 없이 Excel, Word, PPT, PDF 등 여러 형식을 통합적으로 읽고 쓰며, AI 편집을 위한 구조 스냅샷과 앵커 패치를 제공합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Office?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Office) |
| [NewLife.Audio](https://github.com/NewLifeX/NewLife.Audio) | .NET용 크로스 플랫폼 오디오 처리 라이브러리: 순수 관리형 구현을 우선해 인코딩·디코딩, DSP, 음성 전처리와 컨테이너 읽기·쓰기를 제공하며, 신호 체인을 자유롭게 조합할 수 있습니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Audio?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Audio) |
| [NewLife.Video](https://github.com/NewLifeX/NewLife.Video) | IoT 모니터링과 실시간 스트리밍을 위한 .NET 비디오 라이브러리: 프레임 단위 API로 인코딩·디코딩, 컨테이너와 스트림 송출을 구성하며 ONVIF, GB/T 28181 등의 영상 환경을 지원합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Video?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Video) |
| [NewLife.Map](https://github.com/NewLifeX/NewLife.Map) | 하나의 IMap 인터페이스로 바이두, 고덕, 텐센트, 톈디투 등 지도 서비스를 통합하며, 좌표 상호 변환과 다중 키 서킷 브레이커를 내장해 서비스 공급자를 바꿔도 업무 코드를 수정할 필요가 없습니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Map?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Map) |
| [NewLife.IP](https://github.com/NewLifeX/NewLife.IP) | 서버용 IPv4 위치 정보 라이브러리: 오프라인에서는 메모리 매핑과 이진 검색으로 전체 테이블을 메모리에 올리지 않으며, 온라인 조회는 선택적으로 사용할 수 있고 캐시를 제공합니다. 데이터 파일은 자동으로 업데이트됩니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.IP?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.IP) |
| [NewLife.Holiday](https://github.com/NewLifeX/NewLife.Holiday) | 근태, 근무 편성과 요금 계산을 위한 오프라인 중국 공휴일 라이브러리: 과거 연도의 공휴일과 대체 근무일을 내장하고 미래 연도도 계산할 수 있으며, 음력과 24절기도 제공합니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.Holiday?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.Holiday) |
| **도구 및 제품** | | |
| [CrazyCoder](https://github.com/NewLifeX/XCoder) | 개발자와 운영 담당자를 위한 크로스 플랫폼 오프라인 툴박스: 코드 생성, 네트워크 및 산업 장치 디버깅, 암호화·복호화, 정규식과 텍스트 처리 등 자주 쓰는 기능을 통합했습니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.XCoder?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.XCoder) |
| [NewLife.UnitTest](https://github.com/NewLifeX/NewLife.UnitTest) | xUnit 테스트 실행 순서 제어 라이브러리: 소스 코드 순서대로 실행할 수 있고 TestOrder 특성으로 우선순위를 지정할 수도 있어, 순서 의존성이 있는 테스트 케이스가 예상대로 실행됩니다. | [![NuGet](https://img.shields.io/nuget/dt/NewLife.UnitTest?style=flat-square&logo=nuget&label=downloads)](https://www.nuget.org/packages/NewLife.UnitTest) |
| [XProxy](https://github.com/NewLifeX/XProxy) | 프록시 서버 호스트: 하나의 프로세스에서 NAT 포트 포워딩, HTTP 정방향·역방향 프록시를 함께 호스팅하며, 시스템 서비스로 설치할 수 있고 구성 핫 리로드와 NativeAOT를 지원합니다. | — |
| [GitCandy](https://github.com/NewLifeX/GitCandy) | 바로 사용할 수 있는 자체 호스팅 Git 플랫폼: 공개·비공개 저장소와 팀·개인 두 수준의 권한을 지원하며, 코드 탐색, Blame 검토와 작업 감사를 내장했습니다. | — |
| [LuckyClover](https://github.com/NewLifeX/LuckyClover) | 구버전 호스트에서 실행할 수 있는 .NET 런타임 설치 프로그램: 운영체제에 맞는 LTS/STS 버전을 자동으로 선택해 사용자 개입 없이 설치하며, 오래된 Windows와 Linux 환경을 지원합니다. | — |

> 배지는 각 프로젝트의 주요 NuGet 패키지를 기준으로 합니다. OPC는 UA와 DA 두 패키지를 나란히 표시하며, 그 밖의 테마 패키지, 확장 패키지와 위성 패키지는 해당 NuGet 페이지에서 확인하세요. 표에 나열되지 않은 다른 구성 요소(Office 확장, 각종 프로토콜 드라이버와 스킨 등)는 [NewLifeX 조직](https://github.com/NewLifeX)과 [newlifex.com](https://newlifex.com)에서 확인하세요.

## 뉴라이프 개발팀

<img src="https://newlifex.com/logo.png" width="48" align="right" alt="NewLife" />

뉴라이프 팀(NewLife)은 2002년에 설립되어 20여 년간 .NET, IoT, AI 기술 생태계에 집중하며 100개에 가까운 오픈소스 프로젝트를 주도해 왔습니다(생태계 지도에는 48개 핵심 프로젝트가 수록). "학문에는 선후가 없으며, 이룬 사람이 스승이다"라는 신조를 따릅니다.

오픈소스 프로젝트는 전력, 물류·택배, 의료·건강, 자동차 전자, 산업 제어, 교육, 크로스보더 전자상거래, 기업 관리, 인터넷, 빅데이터와 중국 정보기술 자립화 등 산업 분야에 활용되며, 이들 산업에 소프트웨어와 하드웨어가 결합된 통합 솔루션을 제공합니다.

오픈소스 컴포넌트는 NuGet에서 누적 <!--nuget-total:start-->6.97M<!--nuget-total:end-->회 다운로드되었습니다(생태계 전체 기준, 2026년 12월).

웹사이트: https://newlifex.com · 오픈소스 조직: https://github.com/NewLifeX · NuGet: https://www.nuget.org/profiles/newlife

<details>
<summary>위챗 공식 계정: 智能大石头(스캔하여 팔로우)</summary>

![智能大石头](https://newlifex.com/stone.jpg)

</details>

## 라이선스

이 프로젝트는 [MIT](LICENSE) 라이선스에 따라 제공됩니다.
