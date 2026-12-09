# NewLife.MySql AOT 兼容性评估

> 评估日期：2026-10-09｜基线：驱动 1.4.2026.1009 + NewLife.Core 12.0.2026.1009-beta0916｜评估方式：**真实 NativeAOT 编译 + 运行实测**（win-x64，.NET 10）+ 编译期分析器取证
> 复验：2026-10-15（驱动 1.4.2026.1015 + NewLife.Core 12.0.2026.1013-beta0732）场景扩展至 26 项（新增 S20 TLS 加密连接、S21 Unix Socket），win-x64 与 linux-x64 原生发布件均 **26/26 场景全通**、ILC 0 条告警（linux 侧为 WSL Ubuntu 24.04 + 用户态 MySQL 8.0.46），结论不变。
> 复验：2026-10-16 CI 扩展至主流 RID 矩阵（对照 NewLife.Core 做法）：`aot.yml` 覆盖 win-x64 / linux-x64 / win-arm64 / linux-arm64 / osx-x64 / osx-arm64 / linux-musl-x64 / linux-musl-arm64 / **linux-la64（龙芯，QEMU 仿真）**；`test.yml` 单元测试覆盖 win-x64 / linux-x64 / linux-arm64 / linux-la64。必选平台（阻断）：win-x64 / linux-x64 / linux-arm64；win-arm64 / osx-x64 / osx-arm64 / musl / linux-la64 先观察期（continue-on-error）。
> 复验：2026-11-09（驱动 1.5.2026.1109 + NewLife.Core 12.0.2026.1109-beta0553 + NewLife.XCode 12.3.2026.1108-beta1704）win-x64 原生发布件 **27/27 场景全通**（含 P5 本地化）、ILC 0 条告警，分析器 net8.0/net10.0 0 条 IL 告警；连接属性改为进程级静态拼接，去掉逐连接反射。
> 复验：2026-11-16（第五轮复审后）win-x64 NativeAOT 发布件 **27/27 全通**、ILC 0 条告警；S18 改为 TLS 连接（RegisterSlave 非 TLS 带口令已被拒绝），`--no-db` 纯内存场景全通。
> 复验：2026-12-09（第六轮，去除解释器依赖）：`ReadModelsAsync<T>` 的实体 setter 改为**运行时分流**——JIT 下用 `Expression.Compile` 保速度，NativeAOT/裁剪下（`RuntimeFeature.IsDynamicCodeSupported=false`）改走 `PropertyInfo.SetValue + Convert.ChangeType`；win-x64 NativeAOT 发布件 **27/27 全通**（`IsDynamicCodeSupported=False` 下 S6 通过）、ILC 0 告警、分析器 0 告警；新增 partial trim 冒烟（实测 0 告警）与 zstd 可选包的 `IsAotCompatible` 门禁。

---

## 1. 结论摘要

- **主链路在 NativeAOT 下实测可用**：12 个冒烟场景中 11 个在未做任何改造的情况下直接通过（连接、认证、查询、类型化读取、服务器预编译、字典参数集批量、值数组批量 + 管道化、事务、压缩协议、DataAdapter.Fill、MySqlBulkCopy、异步读取）。
- **唯一功能性缺口是"元数据保留"而非"动态能力"**：`ReadModelsAsync<T>` 依赖运行时反射枚举实体属性与无参构造，AOT 裁剪后失败；补一处泛型入口注解（`DynamicallyAccessedMembers`）后 12/12 全通。驱动不使用 Reflection.Emit / DLR / 脚本等设计性不支持的动态能力。**2026-12-09 起实体 setter 按运行时能力分流**：JIT 用 `Expression.Compile`（接近直写代码），NativeAOT/裁剪用 `PropertyInfo.SetValue + Convert.ChangeType`，两种环境都不再依赖解释器兜底，`IsDynamicCodeSupported=False` 实测可用。
- **静默降级已修复**：AOT 下 `ConnectAttributes` 私有属性被裁剪，握手连接属性块变为空（服务端 `session_connect_attrs` 实测 0 条），无异常、无日志；先改为 `typeof` 静态字面量取属性（P0-3），2026-11-09 进一步改为进程级静态拼接，AOT 复测 7 类属性完整下发（§2.2）。
- **工作项已完成并实测**：P0（功能性三项）与 P1（告警收敛五项）已于 2026-10-09 实施完成——库自身 `IsAotCompatible` 常驻后 net8.0/net10.0 分析器 **0 条告警**、AOT 发布期驱动侧 **0 条**（§2.3），NativeAOT 复测 **24/24 场景全通**（S0~S19 + P1~P4，含连接属性、反射/表达式探针、链路追踪、Schema/DataSource/存储过程/Binlog/DataAdapter）。P2 验证闭环（冒烟工程入库与 CI 防回归）同日落地，见 §3。
- **EF Core 提供程序已对齐**（2026-10-10）：`NewLife.MySql.EntityFrameworkCore` 打开 `IsAotCompatible` 后修复 `AddMySql<TContext>` 泛型注解（IL2091），net8.0/net10.0 分析器 **0 条告警**（§2.3）；运行时 AOT 能力取决于 EF Core 本体与编译模型，见 §4 边界。
- **已正式标注 AOT 兼容**：主链路 0 告警 + 真实 AOT 实测全通 + 防回归 CI（分析器守卫与 NativeAOT 冒烟）已建立（§3 P2），README、竞品分析与 NuGet 包描述/标签均已同步。

---

## 2. 实测数据

### 2.1 冒烟场景（27 项：23 数据库场景 + 4 纯内存场景，.NET 10）

| # | 场景 | JIT 基线 | NativeAOT（原始） | NativeAOT（修复后） |
|---|------|---------|------------------|------------------------------|
| S0 | 建库（DDL） | ✅ | ✅ | ✅ |
| S1 | 连接 + ExecuteScalar | ✅ | ✅ | ✅ |
| S2 | 建表 + 参数化插入 + 类型化读取 + GetSchemaTable | ✅ | ✅ | ✅ |
| S3 | 服务器预编译 + 参数 | ✅ | ✅ | ✅ |
| S4 | ExecuteBatch 字典参数集（50 行） | ✅ | ✅ | ✅ |
| S5 | ExecuteBatchValues 值数组 + Pipeline（50 行） | ✅ | ✅ | ✅ |
| S6 | `ReadModelsAsync<T>` 实体映射 | ✅ | ❌ 实体构造被裁剪 | ✅ |
| S7 | MySqlDataAdapter.Fill | ✅ | ✅ | ✅ |
| S8 | MySqlBulkCopy（500 行） | ✅ | ✅ | ✅ |
| S9 | 事务提交与回滚 | ✅ | ✅ | ✅ |
| S10 | 压缩协议（zlib） | ✅ | ✅ | ✅ |
| S10b | 可选包 zstd | — | — | 未纳入 AOT 冒烟；使用前需自行验证 ZstdSharp.Port 在目标 RID 的裁剪/AOT 行为 |
| S11 | 异步读取（ReadAsync） | ✅ | ✅ | ✅ |
| S12 | 握手连接属性下发 | ✅ 7 类属性 | ❌ 静默丢失（0 条） | ✅ 7 类属性（P0-3 修复后） |
| S13 | 反射/表达式探针（构造、属性、`Expression.Compile`） | ✅ | ❌ 构造与属性被裁剪 | ✅（P0 注解保留后；`Expression.Compile` 仅作环境探测，驱动不再依赖） |
| S14 | 链路追踪（`ActivitySource` 埋点） | ✅ | — | ✅（SYS-11 新增） |
| S15 | Schema 元数据（`GetSchema` TABLES/COLUMNS） | ✅ | — | ✅ |
| S16 | `MySqlDataSource`（DbDataSource） | ✅ | — | ✅ |
| S17 | 存储过程 IN/OUT 参数 | ✅ | — | ✅ |
| S18 | Binlog 订阅（`SubscribeAsync` + WRITE_ROWS 事件，TLS 连接） | ✅ | — | ✅ |
| S19 | DataAdapter Fill / FillSchema / Update | ✅ | — | ✅（调用方声明保留责任） |
| S20 | TLS 加密连接（`SslMode=Required` + `Ssl_cipher` 断言） | ✅ | — | ✅ |
| S21 | Unix Socket 连接（Linux 真实套接字路径） | — | — | ✅（linux-x64；Windows 按平台跳过） |
| P1 | 工厂创建（Connection/Command/Parameter/DataAdapter） | ✅ | — | ✅ |
| P2 | 参数替换与转义（注入防护路径，真实执行参数往返） | ✅ | — | ✅（需数据库） |
| P3 | `MySqlGeometry` WKB 封装 | ✅ | — | ✅ |
| P4 | DbDataSource 创建（不连接） | ✅ | — | ✅ |
| P5 | 本地化词表与程序集标题翻译（11 种语言） | ✅ | — | ✅（裁剪后语言表可用） |

> 复测（2026-10-10）：NativeAOT 真实发布件 **24/24 场景全部 PASS**（S0~S19 + P1~P4，含连接属性、反射/表达式探针、链路追踪、Schema/DataSource/存储过程/Binlog/DataAdapter），且 **无任何调用方补丁**——实体元数据保留完全由库侧泛型入口注解传导。P1/P3/P4 为纯内存场景，可用 `--no-db` 在无 MySQL 环境运行；P2 需真实数据库执行单引号参数往返。

> 复测（2026-10-15）：场景扩展至 26 项。win-x64 与 linux-x64 原生发布件均 **26/26 全通**（Windows 上 S21 按平台内部跳过）——S20 断言 `Ssl_cipher` 非空，验证 `SslStream`/X509 在裁剪后可用；S21 在 WSL 用户态 MySQL 上经 Unix 域套接字真实连接成功。

> 复测（2026-11-09）：场景扩展至 27 项（新增 P5 本地化）；win-x64 原生发布件 27/27 全通、JIT `--no-db` 纯内存场景全通、ILC 0 条告警。S12 连接属性改由进程级静态拼接生成（`Lazy<Byte[]>` 一次性构造，长度按 UTF-8 字节数编码），不再反射 `ConnectAttributes`，裁剪后无元数据依赖。

- AOT 判真：原生发布件 `Assembly.Location` 为空、JIT 为磁盘路径（另：冒烟工程固定"严格 AOT 姿态"，两种运行的 `IsDynamicCodeSupported` 均为 False，该值不作判别依据）。
- S6 原始失败：`Fail to create object type=AotSmoke.Row parameters= No parameterless constructor defined for type 'AotSmoke.Row'`——实体无参构造未被反射元数据保留。
- S6 修复验证：调用方以 `DynamicallyAccessedMembers(PublicParameterlessConstructor | PublicProperties)` 保留后，`ctor=True props=4`、`Activator.CreateInstance` OK、`Reflect.CreateInstance` OK、`Expression.Compile` OK、S6 通过。

### 2.2 连接属性静默降级（A/B 证据）

| 运行形态 | 服务端 `performance_schema.session_connect_attrs` |
|---------|--------------------------------------------------|
| JIT | 7 类属性（`_client_name=NewLife.MySql`、`_client_version`、`_os`、`_platform`、`_pid`、`_framework`、`_client_licence`） |
| NativeAOT | **0 条** |
| NativeAOT（P0-3 修复后） | ✅ 7 类属性完整下发（35 行 = 连接池 5 连接 × 7 属性） |

原因：`Authentication.GetConnectAttrs()` 经 `att.GetType().GetProperties()` 反射枚举 `ConnectAttributes` 私有属性；AOT 裁剪后属性消失，属性块长度为 0，握手仍成功。已修复：改用 `typeof(ConnectAttributes)` 静态字面量，裁剪分析器据此保留属性元数据。

### 2.3 编译期告警（库自身 `IsAotCompatible=true`）

| TFM | 原始告警（唯一位置） | 分布 |
|-----|---------------------|------|
| net10.0 | 19 | IL2026×13、IL2046、IL2070、IL2072、IL2075、IL2093、IL2111 |
| net8.0 | 18 | IL2026×13、IL2046、IL2070、IL2072、IL2093、IL2111 |

AOT 发布期 ILC 对驱动报告 5 条唯一：`IL2075`（Authentication）、`IL2070`（MySqlDataReader）、`IL2111`（MySqlDataReader.GetSchemaTable）、`IL2046`（MySqlDataAdapter.Update）、`IL2093`（MySqlDataReader.GetFieldType）。ILC 仅对保留代码报告，分析器清单为完整口径。

> 修复后复测（2026-10-09，P0+P1 实施完成）：net8.0/net10.0 分析器 **0 条**；AOT 发布期驱动侧 **0 条**（仅剩冒烟工程自身诊断代码的 4 条，与本库无关）。`IsAotCompatible` 已在 csproj 对 net8.0+ 常驻启用，防止回归。

> EF Core 提供程序（2026-10-10）：`NewLife.MySql.EntityFrameworkCore` 启用 `IsAotCompatible` 后暴露 IL2091×2（`AddMySql<TContext>` 未向 `AddDbContext<TContext>` 传导构造/属性保留要求），已按基类同款 `DynamicallyAccessedMembers(PublicConstructors | NonPublicConstructors | PublicProperties)` 注解泛型参数修复，net8.0/net10.0 分析器 **0 条**（net6.0 亦为 0）。

> 提示：ILC 只认 `UnconditionalSuppressMessage`，不认 `#pragma warning disable`；库内声明一律用特性（沿用 Core 的结论）。

> 发布期上游告警（2026-10-24）：Linux 目标 AOT 发布时，ILC 对 `NewLife.Core` 的 `MachineInfo.ReadDeviceInfo` 报 3 条 `IL2035`——该方法带 Android 专用的 `[DynamicDependency(..., "Mono.Android")]`，非 Android 目标下 `Mono.Android` 程序集不存在，因而无法解析。告警来自上游 Core 的 Android 保留声明，与本库代码无关，且 Windows / macOS 目标的发布路径不触发（实测 win-x64 为 0 条）；`.github/workflows/aot.yml` 的两处 ILC 守卫只白名单这一条来源（方法名 + 程序集名精确匹配），其它 IL2035 与全部其它 IL 告警仍阻断。

### 2.4 验证矩阵（RID 与执行环境）

| RID / 环境 | 执行方式 | 状态 |
|-----------|---------|------|
| win-x64 / .NET 10 | 本地 `dotnet publish -r win-x64` 原生运行 | ✅ 27/27 PASS（2026-12-09，`IsDynamicCodeSupported=False`），ILC 0 告警 |
| win-x64 / .NET 10（partial trim） | 本地 `dotnet publish -p:AotSmokeTrimMode=partial`（`PublishTrimmed=true; TrimMode=partial`）运行 | ✅ `--no-db` 全通，ILLink 0 告警（2026-12-09）；CI `aot.yml` → native-smoke-trim（观察期） |
| linux-x64 / .NET 10 | 本地 WSL（Ubuntu 24.04）发布 + 用户态 MySQL 8.0.46 原生运行（含 S21 Unix Socket）；CI `aot.yml` → native-smoke（运行器 MySQL 8，全量 27 场景） | ✅ 本地 26/26 PASS（2026-10-15，ILC 0 告警）；CI 作业待首次运行 |
| win-x64 / .NET 10 | CI `aot.yml` → native-smoke（Windows 运行器仅有 MySQL 客户端，固定 `--no-db` 纯内存场景） | 作业已配置，待首次运行 |
| linux-arm64 / .NET 10 | CI `aot.yml` → native-smoke（ubuntu-24.04-arm + 运行器 MySQL 8，全量 27 场景） | 作业已配置（必选平台），待首次运行 |
| win-arm64 / osx-x64 / osx-arm64 | CI `aot.yml` → native-smoke（原生 runner，`--no-db` 纯内存场景） | 作业已配置（观察期），待首次运行 |
| linux-musl-x64 / linux-musl-arm64 | CI `aot.yml` → native-smoke-musl（alpine 容器内原生发布运行，`--no-db`） | 作业已配置（观察期），待首次运行 |
| linux-la64（龙芯） | CI `aot.yml` → native-smoke-loongarch64：QEMU 仿真 + 龙芯官方 .NET 10（JIT 冒烟、自包含原生可执行文件运行；ReadyToRun 为附加验证） | 作业已配置（观察期：可运行、失败不阻断）。2026-10-16 定位：QEMU 按主线内核 64 信号/8 字节 sigset 建模，龙芯用户态按 16 字节 sigset → 信号系统调用 EINVAL，官方 .NET CLI 启动即 SIGABRT（rc=134）；LD_PRELOAD 信号 ABI 兼容层可修复 CLI 启动，build/test 链路仍挂起待闭环；NativeAOT 工具链暂缺（见 §4） |

---

### 2.5 AOT 现状与剩余差距（2026-12-09 梳理）

主链路 NativeAOT 已具备"可承诺"条件：`IsAotCompatible` 常驻 net8.0+、27 场景冒烟全通、ILC 与分析器 0 告警、CI 矩阵防回归。剩余差距集中在**裁剪契约声明**与**验证覆盖面**，没有新的阻断级缺陷。

| # | 项 | 级别 | 现状 | 处置 |
|---|---|------|------|------|
| A1 | `ReadModelsAsync<T>` 的实体 setter 依赖 `Expression.Compile` | 高 | ✅ 已消除解释器依赖：JIT 走 `Expression.Compile`，AOT/裁剪走 `PropertyInfo.SetValue + Convert.ChangeType`（`RuntimeFeature.IsDynamicCodeSupported` 运行时分流） | 已完成；`IsDynamicCodeSupported=False` 下 S6 实测通过 |
| A2 | `MySqlDataAdapter` 需要补 `RequiresDynamicCode` | — | ❌ 不成立：`DbDataAdapter` 基类只声明 `RequiresUnreferencedCode`，补 RDC 会触发 IL3051（重写签名不一致） | 已核实，保持原 RUC 标注；裁剪语义与基类一致 |
| A3 | Schema 列类型流转的裁剪约束未声明 | 中高 | `QueryCollection` 用 `GetFieldType` 把类型送进 `DataTable.Columns`，此前无显式声明；`QueryCollection` 只消费驱动内置 BCL 类型 | 已加 `UnconditionalSuppressMessage(IL2072)` + 理由；S15 增加列类型/取值断言 |
| A4 | 只验证 full trim，未覆盖 partial trim | 中 | `IsAotCompatible` 只开分析器；`PublishTrimmed; TrimMode=partial` 是 .NET 8 默认姿势 | 已新增 `aot.yml` → `native-smoke-trim`（partial + full，观察期）；本地实测 0 告警 |
| A5 | 可选包 `NewLife.MySql.Zstd` 无 AOT 门禁 | 中 | 主包已过、可选包未知，构成盲区 | 已加 `IsAotCompatible`（net8+）并纳入 `analyzer` 作业；含上游 ZstdSharp.Port 在内 0 告警 |
| A6 | 移动端 AOT/裁剪被冒烟绕过 | 中低 | `AndroidLinkMode=None`、`MtouchLink=None`，而 iOS AOT 强制、Android 商店默认裁剪 | 已加 `MobileSmokeLinkMode` 开关（`SdkOnly` 可跑真实裁剪）；边界写入 §4 |
| B1 | `ConnectAttributes` 用 `GetCustomAttribute<TargetFrameworkAttribute>` | 低 | 静态拼接后仅进程初始化一次；S12 已断言 `_framework` 存在 | 不改 |
| B2 | `Assembly.GetExecutingAssembly().GetName()`（SchemaProvider / ActivitySource） | 低 | `AssemblyName` 在裁剪下始终可用 | 不改 |
| B3 | `GetManifestResourceStream("NewLife.MySql.ReservedWords.txt")` | 低 | EmbeddedResource 默认不裁剪 | 不改 |

> 裁剪矩阵的工程约束（实测）：`PublishTrimmed`/`PublishAot` 若用命令行全局属性，会波及被引用多目标项目（`NewLife.MySql` 含 net45）并报 `NETSDK1124`。因此统一在 `AotSmoke.csproj` 内以 `AotSmokeTrimMode` 属性声明。

---

## 3. 工作项清单（改造路线）

> **状态（2026-12-09）**：A1/A3/A4/A5/A6 已实施（见 §2.5）；A2 经核实不成立（基类契约不允许）。win-x64 NativeAOT 27/27 全通、ILC 0 告警、partial trim 0 告警。

> **状态（2026-10-09）**：P0-1 ~ P0-3、P1-1 ~ P1-5 与 P2-1/P2-2 **已全部实施并通过验证**（详见 §1/§2 复测数据）。
> **状态（2026-10-10）**：场景扩展至 24 项（新增 Schema/DataSource/存储过程/Binlog/DataAdapter 与 4 项纯内存）；CI 新增 Windows NativeAOT 作业并扩大分析器守卫范围（含 EF Core 提供程序）；EF Core 提供程序注解对齐后 0 告警。
> **状态（2026-10-15）**：场景扩展至 26 项（新增 S20 TLS 加密连接与 S21 Unix Socket）；win-x64 与 linux-x64 原生发布件均 26/26 全通、ILC 0 告警。
> **状态（2026-10-16）**：CI 扩展至主流 RID 矩阵（对照 NewLife.Core 做法）：AOT 冒烟新增 linux-arm64 / win-arm64 / osx-x64 / osx-arm64 / linux-musl×2 / linux-la64（QEMU）；单元测试新增 win-x64 / linux-arm64 / linux-la64。必选平台（阻断）：win-x64 / linux-x64 / linux-arm64；win-arm64 / osx-x64 / osx-arm64 / musl / linux-la64 先观察期（continue-on-error）。

### P0 功能性（不修则 AOT 下行为缺失/失败）

| # | 项 | 位置 | 处置方向 |
|---|---|------|---------|
| P0-1 | `ReadModelsAsync<T>` 实体元数据保留 | `MySqlDataReader.ReadModelsAsync<T>` | 泛型参数加 `[DynamicallyAccessedMembers(PublicProperties \| PublicParameterlessConstructor)]`，经泛型入口向调用方传导保留要求 |
| P0-2 | 属性映射装饰注解 | `MySqlDataReader.GetModelProperties` | `Type` 形参加 `[DynamicallyAccessedMembers(PublicProperties)]`，与 P0-1 同切片 |
| P0-3 | 握手连接属性保留 | `Authentication.GetConnectAttrs` | 先改为 `typeof(ConnectAttributes).GetProperties()` 静态类型化消除 IL2075；2026-11-09 改为 `Lazy<String>` 进程级静态拼接，逐连接反射与裁剪元数据依赖一并消除 |

### P1 告警收敛（对齐 0 告警目标，可与 P0 分批）

| # | 项 | 位置 | 处置方向 |
|---|---|------|---------|
| P1-1 | `GetFieldType` 返回注解与基类对齐 | `MySqlDataReader.GetFieldType` | 按 `DbDataReader` 基类同款 `[return: DynamicallyAccessedMembers(...)]` 声明（IL2093） |
| P1-2 | `FillSchema` / `Update` 系列裁剪语义声明 | `MySqlDataAdapter`（14 处） | 覆写与基类一致地标注 `RequiresUnreferencedCode`（IL2046），BCL RUC 调用按语义声明/抑制（IL2026） |
| P1-3 | Schema 数据类型流转 | `SchemaProvider`（IL2072） | `DataColumnCollection.Add` 入参保留要求显式化或定点抑制 |
| P1-4 | `GetSchemaTable` 的 `typeof(Type)` | `MySqlDataReader.GetSchemaTable`（IL2111） | `UnconditionalSuppressMessage` + 理由注释 |
| P1-5 | `IsAotCompatible` 常驻 | `NewLife.MySql.csproj` net8.0+ | 对齐 Core：对 net8.0+（含未来 `-windows` 形态）启用，保护后续回归 |

### P2 验证闭环

| # | 项 | 说明 |
|---|---|------|
| P2-1 | 冒烟工程 `AotSmoke` 入库 | ✅ 已入库 `AotSmoke/`（net10.0 + PublishAot），27 场景（22 数据库场景 S0~S21 + 5 纯内存场景 P1~P5，含 TLS、Unix Socket、连接属性、反射/表达式探针、链路追踪、Schema/DataSource/存储过程/Binlog/DataAdapter、本地化）；连接串支持参数/环境变量 `MYSQL_CONN`，支持 `--drop` 清理与 `--no-db` 无数据库运行；已加入解决方案 |
| P2-2 | CI 防回归 | ✅ 已建立 `.github/workflows/aot.yml`（RID 矩阵，对照 NewLife.Core）：① 分析器守卫（驱动与 EF Core 提供程序 net8.0/net10.0 构建，`warning IL####` 命中即失败）；② `native-smoke` 矩阵——win-x64（`--no-db`）、linux-x64 / linux-arm64（运行器 MySQL 8，全量 27 场景）、win-arm64 / osx-x64 / osx-arm64（`--no-db`），每行 JIT 基线 + 原生发布 + ILC 告警硬约束；③ `native-smoke-musl`（alpine 容器，linux-musl-x64/arm64）；④ `native-smoke-loongarch64`（QEMU 仿真 + 龙芯 .NET 10，观察期：可运行、失败不阻断）。单元测试侧 `.github/workflows/test.yml` 同步扩展 win-x64 / linux-x64 / linux-arm64 / linux-la64 矩阵 |

### 依赖与参考

- 驱动所用 Core 能力已经是 AOT 友好的：包数据（`IPacket`）、`SpanReader`、日志、定时器均为 Core 声明的"核心链路已支持"范围。
- Core 12 新增 `Reflect.CreateInstance<T>` / `GetPropertyEx<T>` 等泛型入口可作为 P0-1 的实现备选（把保留要求放到泛型参数上）。
- 若后续 Core 收紧 `Expression.Compile`（当前 .NET 10 NativeAOT 经解释器可用），实体 setter 可切换到 Core 的 `MemberAccessorTable`（源生成器生成，AOT 友好）。
  - **已处理（2026-12-09）**：实体 setter 已按运行时能力分流（JIT → `Expression.Compile`，AOT → 反射），不再依赖解释器；后续若要进一步降低 AOT 下的逐行反射开销，可切换到 Core 的 `MemberAccessorTable`，属性能优化项而非 AOT 兼容项。

---

## 4. 已知边界（不在本次评估范围）

| 项 | 说明 |
|---|------|
| EF Core Provider 包 | `NewLife.MySql.EntityFrameworkCore`（net6/8/10）已启用 `IsAotCompatible` 并通过分析器（0 告警），注解完整；**运行时** AOT 能力取决于 EF Core 本体（EF Core 10 起支持编译模型 + NativeAOT 的受限场景），提供程序侧不做额外承诺，端到端 EF AOT 实测不在本次范围 |
| EF6 Provider 包 | `NewLife.MySql.EntityFramework` 目标 net472，与 NativeAOT 无关 |
| 低版本目标 | net45/net461/netstandard2.0/2.1/net6.0 不在 AOT 支持范围（AOT 自 net8.0 起；net6.0 需实验开关） |
| 移动端（iOS / Android） | iOS 的 AOT 是平台强制特性，Android 发布到商店默认 `PublishTrimmed=true`。`Samples/MobileSmoke` 默认 `AndroidLinkMode=None`/`MtouchLink=None`（关闭程序集裁剪）以保证反射与 `GetExportedTypes` 可用；需要验证真实链路裁剪时用 `-p:MobileSmokeLinkMode=SdkOnly` 跑冒烟。库侧 AOT 正确性由本文件的 NativeAOT 与 trim 矩阵保证，移动端端到端验证仍以该冒烟为准（观察期） |
| 裁剪模式 | `IsAotCompatible` 只开分析器，不证明 ILC 行为；`aot.yml` 的 `native-smoke-trim` 作业覆盖 `TrimMode=partial`（.NET 8 默认）与 `full` 两种裁剪策略（观察期：稳定后转阻断） |
| 动态能力 | 驱动不使用脚本/插件/DLR 等设计性不支持的动态能力，无需守卫降级 |
| linux-loongarch64（龙芯） | .NET 官方将 linux-loongarch64 列为 community-supported（不发布 runtime/targeting/ILCompiler 包）；龙芯官方 .NET 10 SDK 提供 la64 运行时与 Crossgen2（ReadyToRun），尚未提供 NativeAOT 目标。CI 以 QEMU 仿真覆盖 JIT 冒烟、自包含原生可执行文件运行与单元测试（观察期：可运行、失败不阻断——QEMU 内核与龙芯用户态 glibc 的信号 ABI 不兼容（16 字节 sigset 对 8 字节），官方 .NET CLI 启动即 SIGABRT）；待上游或龙芯工具链提供 ILC 后启用真实 NativeAOT 发布 |

## 5. 复现方法

```powershell
# 1) 编译期分析器（IsAotCompatible 已对 net8.0+ 常驻，期望 0 条；CI 由 aot.yml 守卫）
dotnet build NewLife.MySql\NewLife.MySql.csproj -f net10.0 -c Release
dotnet build NewLife.MySql.EntityFrameworkCore\NewLife.MySql.EntityFrameworkCore.csproj -f net10.0 -c Release

# 2) JIT 基线冒烟（需本地 MySQL，连接串可用参数或 MYSQL_CONN 环境变量，默认本机 root/root）
dotnet run -c Release --project AotSmoke\AotSmoke.csproj
dotnet run -c Release --project AotSmoke\AotSmoke.csproj -- --no-db   # 无 MySQL：仅跑纯内存场景

# 3) 真实 NativeAOT 冒烟（PublishAot 写在工程文件内）
dotnet publish AotSmoke\AotSmoke.csproj -c Release -r win-x64 -o out
.\out\AotSmoke.exe                                           # 逐场景 PASS/FAIL，非 0 退出码即失败
.\out\AotSmoke.exe "..\Bin\UnitTest\Config\mysql.config"     # 也可传连接串或配置文件路径
.\out\AotSmoke.exe --no-db                                   # 跳过依赖数据库的场景
.\out\AotSmoke.exe --drop                                    # 清理冒烟库
```

**linux-x64 本地等价复现（2026-10-15 实测，免 sudo）**：

```powershell
# partial trim（.NET 8 默认 TrimMode）：PublishTrimmed 只在应用工程内声明，避免波及依赖项目的多目标构建
dotnet publish AotSmoke\AotSmoke.csproj -c Release -r win-x64 -p:AotSmokeTrimMode=partial -o out-trim
.\out-trim\AotSmoke.exe --no-db
```

```bash
# WSL Ubuntu 24.04：同步源码到 Linux 侧后本地发布（增量构建约 1 分钟）
rsync -a --exclude .git --exclude Bin --exclude .vs --exclude bin --exclude obj /mnt/c/X/NewLife.MySql/ ~/nlmsql-build/
cd ~/nlmsql-build && ~/.dotnet/dotnet publish AotSmoke/AotSmoke.csproj -c Release -r linux-x64 -o /tmp/aotsmoke-linux

# MySQL：apt-get download mysql-server-core-8.0 解包为用户态实例（另需 libevent-pthreads-2.1-7t64 与 libprotobuf-lite32t64 解包并设置 LD_LIBRARY_PATH）
#   --initialize-insecure 初始化后启动（端口 3306、--socket 供 S21、--server-id + --log-bin 以覆盖 S18），root 密码置为 root
MYSQL_SOCKET=/tmp/mysqldata/mysql.sock /tmp/aotsmoke-linux/AotSmoke "Server=127.0.0.1;Port=3306;User Id=root;Password=root;Database=mysql"
```

冒烟自建 `aotsmoke` 库，运行后可 `--drop` 清理。CI（[`.github/workflows/aot.yml`](../.github/workflows/aot.yml)）：RID 矩阵（win-x64 / linux-x64 / win-arm64 / linux-arm64 / osx-x64 / osx-arm64，每 RID 用原生 runner 真实发布与运行；linux 双平台连运行器 MySQL 8 执行全量 27 场景，其余 `--no-db`）、musl 容器（linux-musl-x64 / arm64）、龙芯 QEMU 作业（linux-la64）与裁剪模式作业（`native-smoke-trim`：linux-x64 的 `TrimMode=partial` 与 `full`）分别执行冒烟；对分析器与 ILC 的 `warning IL####` 实施硬约束（命中即失败）。观察期作业（musl / 龙芯 / trim）失败不阻断。`analyzer` 作业覆盖主驱动、zstd 可选包与 EF Core 提供程序的 net8.0/net10.0/net11.0。单元测试（[`.github/workflows/test.yml`](../.github/workflows/test.yml)）同样按 win-x64 / linux-x64 / linux-arm64 / linux-la64 矩阵执行。

---

（完）
