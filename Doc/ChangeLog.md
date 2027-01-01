# NewLife.MySql 更新日志

纯国产高性能 MySQL 驱动，零第三方依赖，支持管道化批量与真异步。

---

## v1.7.2027.0101（2027-01-01）

### 重构与 AOT 兼容
- **实体映射去除动态代码依赖**：`ReadModelsAsync<T>` 的属性赋值在 NativeAOT/裁剪环境改用反射与类型转换，JIT 环境保留表达式编译加速；`IsDynamicCodeSupported=False` 下实测通过
- **Schema 裁剪声明**：列类型流转补充 IL2072 定点抑制与理由，AOT 冒烟新增列类型与取值断言

### Bug 修复
- **旧目标框架词表注册**：适配 NewLife.Core 12.2 源生成器的静态构造路径，主驱动与 EF6 在 .NET Framework / netstandard 下模块加载时自动注册词表；移除 EF6 工程内重复的 ModuleInitializerAttribute 垫片

### CI 与工具
- 补齐 zstd 分析器门禁、partial trim 冒烟与移动端裁剪开关
- 修复 README 完整度门禁因不区分大小写而把西班牙语、葡萄牙语普通词 `todo` 误判为未完成标记的问题

### 文档与协作
- README AOT 章节同步至 11 个语种；重整生态版图，同步多语言 README 与 NuGet 包说明

### 依赖更新
- NewLife.Core 升级到 12.2.2027.101
- Microsoft.SourceLink.GitHub 升级到 11.0.101
- Microsoft.EntityFrameworkCore.Relational 升级到 10.0.16（net10.0）与 11.0.1（net11.0）；net6.0 6.0.36、net8.0 8.0.34 已核对为最新正式版
- ZstdSharp.Port 升级到 0.9.1
- 测试与示例工程：NewLife.XCode 升级到 12.4.2026.1201、NewLife.UnitTest 升级到 1.2.2026.1201、Microsoft.NET.Test.Sdk 升级到 18.13.0、xunit.runner.visualstudio 升级到 4.0.2；Benchmark 的 MySqlConnector 升级到 3.1.1
- BenchmarkDotNet 0.15.8、MySql.Data 26.10.0、EntityFramework 6.5.2、coverlet.collector 10.1.1、xunit 2.9.3 已核对为最新正式版

---

## v1.7.2026.1201（2026-12-01）

> 取代 v1.6.2026.1201：该版本的 NewLife.Core 依赖落后于生态当前版本。功能与包内容与 v1.6 一致，仅修正依赖。

### 依赖更新
- NewLife.Core 升级到 12.1.2026.1201
- 测试与示例工程改用 NewLife.XCode 12.3.2026.1129-beta0910：正式版 12.3.2026.1024 尚未实现 NewLife.Core 12.1 为 `IManageUser` 新增的 `Id` 成员，同时使用会在加载 `XCode.Membership.User` 时抛 `TypeLoadException`；该依赖不进发布包

---

## v1.6.2026.1201（2026-12-01）

### 新功能
- **net11.0 目标框架**：新增 `net11.0` 目标，`net45` ~ `net11` 共 8 个 TFM 全量保留，并补齐 CI 的 SDK 与 AOT/冒烟工具链
- **zstd 压缩可选包**：新增 `NewLife.MySql.Zstd` 包（基于 ZstdSharp.Port，MIT），调用 `ZstdCompression.Use()` 注册后连接串 `CompressionAlgorithm=zstd` 生效；主驱动继续保持零第三方依赖
- **多语句默认开启**：`AllowMultiStatements` 默认 `true`，`MySqlBatch`、存储过程 OUT/INOUT 与 `INSERT;SELECT LAST_INSERT_ID()` 开箱可用；连接显式关闭时用 `COM_SET_OPTION` 临时开启并在读取器关闭后恢复，同时补齐自增 ID 回填
- **空闲池自动回收**：连接池管理按最后使用时间淘汰长时间空闲的池（`PoolExpireTime`，默认 600 秒），长期运行的服务不再累积闲置池
- **超 16MB 报文**：普通报文支持跨 16MB 边界的分帧收发，压缩模式读取支持续帧
- **微秒精度**：二进制协议 `DATETIME`/`TIME` 保留微秒，小数秒不再被截断
- **证书校验**：`SslMode=VerifyCA/VerifyFull/VerifyIdentity` 真正校验服务器证书链与主机名

### 行为变更（升级注意）
- `AllowMultiStatements` 默认改为 `true`。对安全敏感的场景请显式设置 `AllowMultiStatements=false`，服务端会拒绝堆叠语句
- `SslMode` 的 Verify 系列开始真正校验证书，证书配置不正确的连接将失败，不再静默降级
- 读取器未关闭时不再把连接归还连接池，此前依赖该行为掩盖连接泄漏的代码会暴露出来
- 压缩模式下发送超过 16MB 的报文会抛出明确异常，需关闭压缩发送或拆分语句

### 安全加固
- **消除 SQL 字面量拼接注入面**：`String` 参数统一走转义处理；无参数命令不再把用户变量改写为占位符
- **参数词法与重试**：占位符替换与断线重试均识别 `ANSI_QUOTES` 与可执行注释，注释内的伪占位符不再被替换
- **日志脱敏**：命令异常与协议日志去除敏感内容，超长 SQL 截断到 4096 字符并保留头尾
- **协议与认证**：认证响应增加长度校验，TLS 握手、字符集处理与数据包大小上限一并加固

### Bug 修复
- **[fix] 连接与事务**：修复 `ChangeDatabase` 后的连接池会话污染、慢网络下池槽位泄漏、批处理命令未继承批量的事务与超时、事务失败后仍保持待提交态；连接池标识改用口令摘要避免池键碰撞
- **[fix] Binlog 订阅**：启动增加互斥闸门与失败清理，旧会话不再覆盖新会话续传位点，重连不再空转与泄漏连接，重启竞态与事件循环清理加固
- **[fix] 结果集与命令**：修正 `HasRows` 契约与压缩状态复用、批量读取行为与元数据查询；预编译语句响应 `CommandText` 变更，大参数按需扩容，修正 MariaDB 会话复位判定
- **[fix] 压缩协议**：空载荷不再租用零长缓冲，压缩长度边界收紧，读取支持续帧
- **[fix] 认证**：修复空口令无法登录与 `caching_sha2` 快速认证失败
- **[fix] 超时**：命令发送阶段与数据包发送同样受 `Timeout` 约束，长阻塞发送可被中断
- **[fix] EF Core**：修正类型映射与库名、表名转义，`MySqlDatabaseCreator` 的 `Create`/`Delete`/`Exists` 保持可用
- **[fix] 其它**：`TimeSpan` 超出 MySQL `TIME` 范围给出明确异常，未打开/已关闭连接与读取器无当前行给出明确异常，适配器事件参数修正

### 性能优化
- **逐行点查追平 MySqlConnector**：同步 I/O 快速路径 + 列元数据缓存，单行点查与主流驱动持平
- **压缩发送池化**：压缩发送路径改用池化输出流与分段压缩，无法压缩时回退直写
- **减少重复开销**：连接属性改为进程级静态构造；读取器直接复用数据包，消除每响应切片
- **内存平稳**：`BuildExecutePacket` 原句柄、读取器数据包与批处理缓冲及时归还，长时间批量运行不再累积

### 测试与质量
- 新增 100 余个回归用例，覆盖协议解析、TLS、压缩、Binlog、连接池、批量、EF Core 与多语句
- 多轮全量复审（第四至第六轮）逐项修复并补用例，审计记录见《代码审计》
- AOT、指令集与移动端冒烟矩阵修复运行环境问题后稳定通过

### 文档与协作
- README 重做性能与选型对比，刷新与 MySqlConnector / MySql.Data 的实测数据
- 竞品分析、性能测试报告精简为结论导向；生态版图同步至 8 层 44 项
- README 补充 `SslMode` 证书校验说明，迁移指南修正过期结论，代码审计记录 `ANSI_QUOTES` 参数词法行为变更

### CI 与工具
- NuGet 发布改用 Trusted Publishing（OIDC），保留 `nugetKey` 兜底
- 新增包切片检查脚本，配置元数据校验修正跨平台路径分隔符；CI 固定 `max_allowed_packet`
- 关闭夜间定时测试，AOT / 架构 / 移动端作业触发方式对齐，避免无效运行

### 依赖更新
- NewLife.Core 升级到正式版 12.0.2026.1109
- 测试与示例工程的 NewLife.XCode 升级到 12.3.2026.1024、NewLife.UnitTest 升级到 1.1.2026.102 正式版
- 移除 `Doc/依赖版本.md`，依赖版本统一以 csproj 与 NuGet 为准

---

## v1.5.2026.1024（2026-10-24）

### 新功能
- **OpenTelemetry 链路追踪**：内置 `ActivitySource`（源名 `NewLife.MySql`），发射 Open / Execute / Commit / Rollback 跨度，遵循 OpenTelemetry 稳定语义约定，无订阅者时零开销
- **NativeAOT 兼容**：`net8.0+` 完成裁剪/AOT 改造，元数据保留注解齐全，构建 0 条 IL 告警；新增 `AotSmoke` 冒烟工程（26 场景）并接入 win-x64 / linux-x64 / linux-arm64 / linux-musl / 龙芯 LoongArch64 发布运行矩阵
- **运行时多语言**：接入 NewLife.Core 12 编译期词表，主库 49 键、EF6 6 键、EF Core 4 键，覆盖简繁中文、英西德日法葡俄韩阿 11 种语言，缺失译文自动回退英文；NativeAOT 下同样可用
- **移动端冒烟**：新增 Android/iOS 冒烟工程与移动端 CI，验证主库在移动平台可加载并执行核心 API
- **指令集矩阵**：CI 增加 riscv64 / s390x 冒烟与龙芯 LoongArch64 观察期作业，覆盖非 x64 架构的发布运行链路
- **MySqlDataSource 数据源**：补齐公共构造与依赖注入风格用法，`CreateCommand` 不再抛 `InvalidCastException`

### Bug 修复
- **[fix] 安全传输下 caching_sha2 完整认证失败**：修复 TLS / Unix Socket 加密通道中 `caching_sha2_password` 完整认证流程，补齐对应单元测试
- **[fix] 连接池槽位泄漏**：失败路径与连接关闭路径归还池槽位，修复 `ChangeDatabase` 后数据库一致性误判导致的错误复用
- **[fix] SchemaOnly / SingleRow**：恢复 `SQL_SELECT_LIMIT` 会话变量语义，行为不再随执行次数漂移
- **[fix] 运行时消息本地化补全**：修正消息参数顺序与遗漏键，优化阿拉伯语与繁体中文译文
- **[fix] 类型化读取与随机包**：修复随机包偶发失败，补充类型化读取、`DataAdapter`、CBOR 测试覆盖
- **[fix] EF Core 提供程序**：随裁剪/AOT 改造补齐注解，`MySqlDatabaseCreator` 的 `Create`/`Delete`/`Exists` 保持可用

### 性能优化
- 单元测试整体提速约 10 倍，并消除并行冲突导致的偶发失败
- 移动端与 AOT 冒烟测试场景化复用连接，减少集成测试的建连开销与超时风险

### 测试与质量
- 单元测试用例数 905 → 929（含 AOT、移动端、本地化），EF6 137、EF Core 双目标各 82
- 新增数据源、异步释放、断线重连、数组绑定批量与存储过程跨度断言
- 移除测试对私有成员的反射调用，测试只依赖公共 API

### 文档与协作
- README 升级为 11 种语言全量翻译，新增平台/指令集/移动端徽章与生态版图、团队介绍
- 新增《AOT 兼容性评估》《多语言本地化》《测试优化说明》，功能清单与竞品分析同步更新
- 迁移指南补充 NativeAOT 能力对比，zstd 压缩明确为暂缓项

### CI 与工具
- 发布流程对齐 NewLife.Core：NuGet.org + GitHub Packages 双通道发包，并自动创建 GitHub Release（发布说明取自本 ChangeLog 对应版本段落）
- 本地化脚本收敛到 `tools/` 并加固校验（词表键集合、README 全量覆盖、NuGet README 同步）
- test / aot 工作流收敛为主干分支 + 相关路径触发，新增多平台矩阵与本地化门禁

---

## v1.4.2026.0802（2026-08-02）

### 新功能
- **Apache Doris 兼容**：自动检测 Apache Doris 分析型数据库，`DatabaseType` 新增 `Doris` 枚举
- **EF Core 数据库创建**：`MySqlDatabaseCreator` 实现 `Create/Delete`，`EnsureCreated` 可用；`Exists` 改查 `information_schema.SCHEMATA` 避免连接池复用旧连接导致误判
- **值数组批量绑定**：`MySqlCommand` 新增 `ExecuteBatchValues`/`ExecuteBatchValuesAsync`，为批量导入提供零字典/参数对象分配的绑定方式

### 安全增强
- **数据包大小上限检测**：增强协议数据包大小上限检测，防止恶意超大包导致内存耗尽（OOM）

### Bug 修复
- **[fix] 压缩协议全面修复**：`UseCompression=true` 此前从未真正工作，本次修复 5 个叠加缺陷：
  - 压缩包 payload 补充 4 字节普通帧头（此前缺失导致服务器无法解析）
  - 压缩格式由 DeflateStream（DEFLATE）改为 zlib（net6+ 用 ZLibStream，旧框架手动构造），与 MySQL 压缩协议匹配
  - 行读取路径 `ReadRowPacketAsync` 在压缩模式下走统一压缩读取（此前直接读流导致协议错位）
  - 支持普通包跨压缩包分片：解压缓存 + 不完整包保留拼接
  - 发送链式包合并整链后压缩（此前 `GetSpan()` 遗漏 Next 链数据）
  - 新增 `CompressionTests`（真实 MySQL）+ `ZlibCodecTests` 测试覆盖
- **[fix] 连接池配置污染**：`CreatePool` 克隆连接字符串快照，杜绝创建池的连接调用 `ChangeDatabase` 篡改共享池配置，导致后续新连接连到错误数据库
- **[fix] `MySqlDataSource` 提供公共构造**（此前 internal 无法使用），并修复 `CreateCommand` 强转 `DbCommandWrapper` 抛 InvalidCastException
- **[fix] 断线自动重连仅限读语句**（SELECT/SHOW/DESC/EXPLAIN），DML 不再重试，避免"服务端已执行、响应丢失"时重复写入
- **[fix] `SerializeValue` 日期时间格式化改用 InvariantCulture**，避免区域性分隔符差异生成非法 SQL 字面量
- **[fix] `MySqlCommand.Cancel()` 明确抛 NotSupportedException**，替代静默无操作
- **[fix] 发送路径 OwnerPacket 补充 Dispose**：`SendPacketAsync`/`ExecutePipelineCoreAsync`/`Authentication` 归还 ArrayPool 池化缓冲，避免批量场景缓冲泄漏

### 性能优化
- `ReadModelsAsync<T>` 属性 setter 编译委托缓存，消除逐行反射；万行 SELECT 实体映射 6.93ms→6.66ms
- 二进制行读取复用 null_bitmap 缓冲，消除每行分配
- `GetOrdinal` 列名→序号映射缓存，消除每次 O(n) 查找与委托分配
- 压缩协议发送路径池化复用（Pool.MemoryStream + GetBuffer），消除每包两次分配
- 预编译/压缩路径 `OwnerPacket` 补充 Dispose，归还 ArrayPool 池化内存
- **批量导入值数组化**：`SqlClient` 新增值数组批量核心（`ExecuteStatementValuesAsync`），`MySqlBulkCopy` 每行直接构建 `Object?[]`，消除批量导入每行 `Dictionary` 与 `MySqlParameterCollection`/`MySqlParameter` 分配（实测 10 万行分配降低约 74.8%）；修复无参数集合时 `@name` 未替换 `?` 导致服务器按用户变量 NULL 绑定

### 架构优化
- `MySqlCommand.DisposeAsync` 真正异步关闭预编译语句，避免 Dispose 同步阻塞网络 IO
- `MySqlPool` 同步借出对空闲超阈连接丢弃重建，与异步 PING 验活路径行为统一

### 代码卫生
- 清理 `GetColumnsAsync` 空 if、`MySqlFieldCodec` 死注释、`ExecuteBatch*Async` 缩进

---

## v1.3.2026.0702（2026-07-02）

### 新功能
- **Unix Socket 连接**：支持 Unix Domain Socket 本地连接，Linux 环境零 TCP 开销
- **压缩协议**：支持 zlib / zstd 协议层压缩传输，大幅减少网络带宽消耗
- **WebAuthn 认证**：支持 MySQL 8.4+ `authentication_webauthn`（FIDO2）免密认证
- **MySqlBulkCopy**：实现 `MySqlBulkCopy` 批量导入 API，支持 DataTable / IDataReader 数据源
- **DbDataSource**：新增 `MySqlDataSource`，支持 .NET 依赖注入风格的数据源管理
- **空间数据类型**：支持 MySQL Geometry 类型，提供 `MySqlGeometry` WKB 封装
- **Aurora / CloudSQL 兼容**：自动检测 AWS Aurora 和 GCP Cloud SQL，增强云数据库兼容性

### 连接池增强
- **存活期管理**：新增 `ConnectionLifeTime` 参数，支持连接定期回收
- **空闲验活**：新增 `ConnectionIdleTime` / `ValidationInterval` 参数，空闲连接自动验活剔除
- **可配置参数**：`MinPoolSize` / `MaxPoolSize` 等连接池参数全面支持连接字符串配置

### Schema 扩展
- **扩展元数据查询**：增强 `GetSchema` 支持索引、外键等扩展元数据查询

### 性能与测试
- **性能数据更新**：重跑全部性能测试并更新 Pipeline(tx) 批量 DML 基准数据
- **测试覆盖率提升**：新增大量单元测试，覆盖核心组件和边界场景

### Bug 修复
- **[fix]** 修复批量插入场景下读取包超时的问题
- **[fix]** 修复因连接池重构导致的两个已有测试失败

---

## v1.2.2026.0601（2026-06-01）

### 追踪与可观测性
- **ITracerFeature 支持**：MySqlClientFactory 实现 ITracerFeature 接口并默认启用 Tracer，增强与 NewLife 可观测性体系的集成
- **埋点参数安全**：MySqlPoolManager 埋点参数精简为 Server/Database，避免连接字符串中的敏感信息随追踪数据泄露
- **调试追踪增强**：SqlClient.PingAsync 在 DEBUG 模式下增加埋点并记录异常，便于连接问题诊断

---

## v1.1.2026.0501（2026-05-01）

### 连接稳定性增强
- **断线自动重连**：支持 MySQL 网络断线自动重连重试机制，大幅提升长连接场景下的稳定性
- **并发安全修复**：修复 MySqlConnection 并发安全问题及 3 字节整数读取顺序错误
- **空密码连接**：修复使用空密码连接时抛出 NullReferenceException 的问题

### 超时管理优化
- **命令超时继承**：MySqlCommand 超时自动从连接设置继承，DataReader 读取阶段超时更灵活可控
- **超时恢复机制**：MySqlDataReader 完成读取后自动恢复原始超时值，避免影响后续操作

### 连接与资源管理
- **包头缓冲区复用**：优化连接释放流程，复用协议包头缓冲区，减少内存分配
- **数据库选择逻辑**：优化连接打开时的数据库切换逻辑，增强关闭时的资源清理
- **服务器信息缓存**：重构 MySqlPool 服务器信息缓存管理，减少冗余查询
- **参数绑定重构**：重构 MySqlCommand 参数绑定逻辑，提升 SQL 解析兼容性
- **协议包日志**：新增协议包收发日志输出，便于连接问题诊断

---

## v1.0 正式版（2026-03-01）

### 新增功能

- 完整 ADO.NET 实现，支持 MySqlConnection/MySqlCommand/MySqlDataReader/MySqlParameter/MySqlTransaction 全套组件
- 支持 MySQL 客户端 SSL/TLS 安全连接
- 支持参数化查询，兼容命名参数与顺序映射，多种 SQL 写法
- 支持事务提交、回滚与自动回滚机制
- 支持多语句与多结果集解析
- 支持 GetSchema 元数据查询，完善 ADO.NET 兼容性
- 支持 MySqlDataAdapter，异步操作及事件
- 增强 MySqlCommand 对存储过程参数的支持
- 支持 .NET 6.0+ DbBatch 批量命令 API
- 支持 MySQL 服务端预编译语句（PrepareStatement）与二进制参数绑定
- 实现 MySQL 批量操作真管道化执行，大幅提升批量性能
- 完善 ChangeDatabase 机制，新增 SetDatabaseAsync API
- 增加客户端心跳机制，避免连接超时断开
- 为 MySql 客户端增加读取超时控制机制
- 支持异步获取连接并增加连接心跳检测
- 支持 MySQL Binlog 订阅与事件解析
- 全面异步化，所有核心操作支持异步方法与 CancellationToken
- 增强异步取消支持
- 新增 EF Core Provider，支持 MySQL 全功能集成
- 新增 EF6 适配层，支持类型映射、迁移等
- 兼容 OceanBase 和 TiDB 数据库自动识别
- 新增 SqlClient 多种 MySQL 协议命令
- 支持 .NET Framework 4.5 / 4.6.1、.NET Standard 2.0 / 2.1、.NET 6.0 / 8.0 / 10.0 全版本

### 优化

- 使用缓冲区优化响应包解析，减少 GC
- 引入 BufferedReader，支持大数据包流式读取，避免单包过大无法直接加载
- 创建 BufferedReader 时限制数据帧大小，避免从网络流读取过多数据
- 改用核心库 SpanReader，提升协议解析效率
- 优化连接管理与认证流程
- 优化 SqlClient 连接与内存管理
- 重构 WelcomeMessage 握手包解析
- 重构 MySqlColumn 字段解析逻辑，提升复用性
- MySQL 类型系统重构，支持 BLOB/TEXT 自动映射
- 重构 MySQL 字段编解码，统一协议解析与类型映射
- 重命名 Response 为 ServerPacket 并同步相关修改
- 优化 ServerPacket 资源释放，防止内存泄漏
- 优化 SqlClient 协议处理与错误解析逻辑
- 客户端打开关闭连接时增加埋点，记录异常信息
- 重置网络数据流，清理上次未处理完的数据；网络断开时自动从池里获取新连接
- 从连接池借出连接时清空网络流未接收数据
- 配置参数优先从连接池获取缓存的变量
- 修复 SpanReader 传递方式并简化参数包构造逻辑
- MySqlCommand 参数顺序映射与 SQL 解析兼容性增强
- 重构连接字符串断言为属性级别校验
- 优化各项目 csproj 描述与标签，提升包可检索性

### 修复

- 修正 ReadZero 导致密码登录失败
- 精确读取长度，避免网络原因导致数据不完整
- 使用 Convert.To*() 替代直接类型转换，修复 MySqlDataReader.GetXxx 方法跨类型转换异常
- 修复 Bit 类型解析问题
- 启用 ReadExactly，确保数据读取完整性

### 测试

- 所有单元测试通过
- 测试用例改为动态临时表，提升隔离与健壮性
- 增强 Authentication 可测试性并补充单元测试
- 优化测试并发隔离，提升覆盖率
- 新增批量操作性能基准测试
- 新增三驱动对比与全操作批量基准测试
- 新增并完善 MySql 核心组件单元测试

### 文档

- 补充完善架构文档和使用手册
- 整理合并文档，介绍性功能放在 Readme.MD，设计性资料放在架构设计.md
- 优化性能测试文档与基准规模，突出管道化优势

### 兼容性

- 零第三方依赖，仅依赖 NewLife.Core
- 支持 .NET Framework 4.5 至 .NET 10 全版本跨平台
