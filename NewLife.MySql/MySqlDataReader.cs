using System.Collections;
using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
#if NET8_0_OR_GREATER
using System.Runtime.CompilerServices;
#endif
using System.Reflection;
using System.Text;
using NewLife.Data;
using NewLife.MySql.Common;
using NewLife.Reflection;
using NewLife.Serialization;

namespace NewLife.MySql;

/// <summary>数据读取器</summary>
public class MySqlDataReader : DbDataReader
{
    #region 属性
    /// <summary>命令</summary>
    public DbCommand Command { get; set; } = null!;

    /// <summary>根据索引读取</summary>
    /// <param name="ordinal"></param>
    /// <returns></returns>
    public override Object this[Int32 ordinal] => GetValue(ordinal);

    /// <summary>根据名称读取</summary>
    /// <param name="name"></param>
    /// <returns></returns>
    public override Object this[String name] => this[GetOrdinal(name)];

    /// <summary>深度</summary>
    public override Int32 Depth => 0;

    private Int32 _FieldCount;
    /// <summary>字段数</summary>
    public override Int32 FieldCount => _FieldCount;

    /// <summary>是否有行</summary>

    private Boolean _IsClosed;
    /// <summary>是否关闭</summary>
    public override Boolean IsClosed => _IsClosed;

    private Int32 _RecordsAffected;
    /// <summary>影响行数</summary>
    public override Int32 RecordsAffected => _RecordsAffected;

    private Boolean _hasMoreResults;
    /// <summary>是否有更多结果集</summary>
    public Boolean HasMoreResults => _hasMoreResults;

    private MySqlColumn[]? _Columns;
    /// <summary>列集合</summary>
    public MySqlColumn[]? Columns => _Columns;

    private Dictionary<String, Int32>? _ordinalCache;
    private MySqlColumn[]? _ordinalCacheSource;

    private Object[]? _Values;
    /// <summary>当前行数值集合</summary>
    public Object[]? Values => _Values;

    private Boolean _hasRows;
    private Boolean _hasAnyRow;
    private Boolean _hasRowsEvaluated;
    private Boolean _hasPrefetchedRow;

    /// <summary>是否有行。首次访问时预取第一行，保证空结果集返回 false、非空结果集在 Read 前返回 true</summary>
    public override Boolean HasRows
    {
        get
        {
            if (_hasRowsEvaluated) return _hasRows;

            // 已经通过 Read 读到当前行，或 DbTable 取走当前行但结果集已有数据
            if (_Values != null || _hasAnyRow)
            {
                _hasAnyRow = true;
                _hasRows = true;
                _hasRowsEvaluated = true;
                return true;
            }

            if (_FieldCount <= 0 || _IsClosed)
            {
                _hasRows = false;
                _hasRowsEvaluated = true;
                return false;
            }

            _hasPrefetchedRow = true;
            _hasRows = ReadCoreAsync(CancellationToken.None).ConfigureAwait(false).GetAwaiter().GetResult();
            _hasRowsEvaluated = true;
            return _hasRows;
        }
    }

    /// <summary>当前行数据。尚未 Read 或已读完时给出明确异常，而不是空引用</summary>
    private Object[] CurrentValues => _Values ?? throw new InvalidOperationException(L.T("No data exists for the row or column."));

    /// <summary>列集合。尚未进入任何结果集时给出明确异常</summary>
    private MySqlColumn[] CurrentColumns => _Columns ?? throw new InvalidOperationException(L.T("No data exists for the row or column."));

    /// <summary>底层客户端。连接已断开时给出明确异常，避免调用方拿空引用</summary>
    private SqlClient Client => Command.Connection is MySqlConnection conn && conn.Client != null
        ? conn.Client
        : throw new InvalidOperationException(L.T("The database connection has been closed."));

    /// <summary>设置当前行数值集合与字段数。供内部与单元测试构造读取器状态</summary>
    /// <param name="values">当前行数值数组</param>
    internal void SetValues(Object[]? values)
    {
        _Values = values;
        _FieldCount = values?.Length ?? 0;
        _hasAnyRow = values != null;
        _hasRows = values != null;
        _hasRowsEvaluated = true;
        _hasPrefetchedRow = false;
    }

    /// <summary>取走当前行值数组。调用后下次 Read 将分配新数组，避免逐列复制开销</summary>
    /// <remarks>供 DbTable 等上层组件直接持有行数据使用，无需额外分配和复制</remarks>
    /// <returns>当前行数组，调用方拥有所有权</returns>
    public Object[]? TakeValues()
    {
        // 如果调用方在 HasRows 预取后直接取走首行，后续 Read 必须从下一行开始；
        // 预取结果为空时保持预取标记，让后续 Read 直接返回 false，避免再次读网络
        if (_hasPrefetchedRow && _hasRows) _hasPrefetchedRow = false;
        var values = _Values;
        _Values = null;
        return values;
    }

    private Boolean _allRowsConsumed = true;

    private Boolean _hasReadResult;

    /// <summary>是否使用二进制协议读取行数据（COM_STMT_EXECUTE 预编译语句结果集）</summary>
    internal Boolean IsBinaryProtocol { get; set; }

    /// <summary>当前读取器持有的连接独占租约</summary>
    internal MySqlConnection.ConnectionOperationLease? OperationLease { get; set; }

    /// <summary>执行命令前底层客户端超时值</summary>
    internal Int32 OriginalTimeout { get; set; }

    /// <summary>关闭读取器时是否恢复底层客户端超时值</summary>
    internal Boolean RestoreTimeoutOnClose { get; set; }

    /// <summary>关闭时重新读取 sql_mode。SET sql_mode 会改变 NO_BACKSLASH_ESCAPES，缓存必须同步</summary>
    internal Boolean RefreshSqlModeOnClose { get; set; }

    /// <summary>关闭读取器时是否恢复会话变量 SQL_SELECT_LIMIT。SchemaOnly/SingleRow 会改写该变量，不恢复将污染连接池中的会话</summary>
    internal Boolean ResetSelectLimit { get; set; }

    /// <summary>关闭读取器时是否关闭临时开启的多语句能力。连接显式关闭多语句时，存储过程 OUT/INOUT 用 COM_SET_OPTION 临时开启</summary>
    internal Boolean RestoreMultiStatementsOnClose { get; set; }

    /// <summary>关闭读取器时是否同时关闭连接（CommandBehavior.CloseConnection）</summary>
    internal Boolean CloseConnectionOnClose { get; set; }

    /// <summary>关闭读取器时是否释放创建它的命令（MySqlBatch 组合执行时命令的生命周期跟随读取器）</summary>
    internal Boolean CloseCommandOnClose { get; set; }

    /// <summary>命令执行阶段超时。用于等待首包和结果集切换</summary>
    internal Int32 CommandPhaseTimeout { get; set; }

    /// <summary>结果读取阶段超时。用于逐行读取和跳过剩余行</summary>
    internal Int32 ReadPhaseTimeout { get; set; }

    /// <summary>命令执行跨度。关闭读取器时结束，覆盖命令发送到结果读取完毕的完整周期</summary>
    internal MySqlActivity Activity { get; set; }

    /// <summary>是否使用同步阻塞 I/O。同步 API 创建的读取器走无异步续体的阻塞路径</summary>
    internal Boolean SynchronousIo { get; set; }
    #endregion

    #region 核心方法
    /// <summary>下一结果集</summary>
    /// <returns></returns>
    public override Boolean NextResult() => NextResultAsync(CancellationToken.None).ConfigureAwait(false).GetAwaiter().GetResult();

    /// <summary>读取一行</summary>
    /// <returns></returns>
    public override Boolean Read() => ReadAsync(CancellationToken.None).ConfigureAwait(false).GetAwaiter().GetResult();

    /// <summary>关闭。无需消费剩余结果集，连接从池中取出时 SqlClient.Reset 会清理网络流残余数据</summary>
    public override void Close() => CloseAsync().ConfigureAwait(false).GetAwaiter().GetResult();
    #endregion

    #region 方法
    /// <summary>获取指定列的名称</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>指定列的名称</returns>
    public override String GetName(Int32 ordinal) => CurrentColumns[ordinal].Name;

    /// <summary>获取指定列名的序号。ADO.NET 约定：列不存在时抛出 IndexOutOfRangeException</summary>
    /// <param name="name">列名</param>
    /// <returns>从零开始的列序号</returns>
    /// <exception cref="IndexOutOfRangeException">列名不存在</exception>
    public override Int32 GetOrdinal(String name)
    {
        var columns = _Columns;
        if (columns == null) throw new InvalidOperationException(L.T("No data exists for the row or column."));

        var cache = _ordinalCache;
        if (cache == null || !ReferenceEquals(_ordinalCacheSource, columns))
        {
            // 列集合变化时重建缓存，避免每次查找 O(n) + 委托分配
            cache = new Dictionary<String, Int32>(columns.Length, StringComparer.OrdinalIgnoreCase);
            for (var i = 0; i < columns.Length; i++)
            {
                if (!cache.ContainsKey(columns[i].Name))
                    cache[columns[i].Name] = i;
            }
            _ordinalCache = cache;
            _ordinalCacheSource = columns;
        }

        if (cache.TryGetValue(name, out var idx)) return idx;

        throw new IndexOutOfRangeException(L.T("The column name '{0}' was not found.", name));
    }

    /// <summary>获取指定列的数据类型名称</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>数据类型名称</returns>
    public override String GetDataTypeName(Int32 ordinal) => CurrentColumns[ordinal].Type.ToString();

    /// <summary>获取指定列的数据类型</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>指定列的数据类型</returns>
    [return: DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicFields | DynamicallyAccessedMemberTypes.PublicProperties)]
    public override Type GetFieldType(Int32 ordinal)
    {
        var col = CurrentColumns[ordinal];

        return col.Type switch
        {
            // 有符号整数
            MySqlDbType.Byte => typeof(SByte),
            MySqlDbType.Int16 => typeof(Int16),
            MySqlDbType.Int24 or MySqlDbType.Int32 => typeof(Int32),
            MySqlDbType.Int64 => typeof(Int64),

            // 无符号整数
            MySqlDbType.UByte => typeof(Byte),
            MySqlDbType.UInt16 => typeof(UInt16),
            MySqlDbType.UInt24 or MySqlDbType.UInt32 => typeof(UInt32),
            MySqlDbType.UInt64 => typeof(UInt64),

            // 浮点数
            MySqlDbType.Float => typeof(Single),
            MySqlDbType.Double => typeof(Double),
            MySqlDbType.Decimal or MySqlDbType.NewDecimal => typeof(Decimal),

            // 日期时间
            MySqlDbType.DateTime or MySqlDbType.Timestamp or MySqlDbType.Date or MySqlDbType.Newdate => typeof(DateTime),
            MySqlDbType.Time => typeof(TimeSpan),
            MySqlDbType.Year => typeof(Int32),

            // 字符串
            MySqlDbType.VarString or MySqlDbType.String or MySqlDbType.VarChar => typeof(String),
            MySqlDbType.TinyText or MySqlDbType.MediumText or MySqlDbType.LongText or MySqlDbType.Text => typeof(String),
            MySqlDbType.Enum or MySqlDbType.Set or MySqlDbType.Json => typeof(String),

            // 二进制
            MySqlDbType.Blob or MySqlDbType.TinyBlob or MySqlDbType.MediumBlob or MySqlDbType.LongBlob => typeof(Byte[]),
            MySqlDbType.Binary or MySqlDbType.VarBinary => typeof(Byte[]),
            MySqlDbType.Geometry => typeof(MySqlGeometry),
            MySqlDbType.Vector => typeof(Byte[]),

            // 其他
            MySqlDbType.Bit => typeof(UInt64),
            MySqlDbType.Guid => typeof(Guid),
            _ => typeof(String),
        };
    }

    /// <summary>获取指定列的值</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>指定列的值</returns>
    public override Object GetValue(Int32 ordinal) => CurrentValues[ordinal];

    /// <summary>将当前行的值复制到指定数组</summary>
    /// <param name="values">目标数组</param>
    /// <returns>实际复制的对象个数</returns>
    public override Int32 GetValues(Object[] values)
    {
        var count = values.Length < _FieldCount ? values.Length : _FieldCount;
        for (var i = 0; i < count; i++)
        {
            values[i] = CurrentValues[i];
        }
        return count;
    }

    /// <summary>是否空</summary>
    /// <param name="ordinal">从零开始的列序号。</param>
    /// <returns>true 如果指定的列等效于 System.DBNull; 否则为 false。</returns>
    public override Boolean IsDBNull(Int32 ordinal) => GetValue(ordinal) == DBNull.Value;

    /// <summary>获取指定列的布尔值</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>指定列的值</returns>
    public override Boolean GetBoolean(Int32 ordinal) => Convert.ToBoolean(CurrentValues[ordinal]);

    /// <summary>获取指定列的字节值</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>指定列的值</returns>
    public override Byte GetByte(Int32 ordinal) => Convert.ToByte(CurrentValues[ordinal]);

    /// <summary>从指定列读取字节流到缓冲区</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <param name="dataOffset">数据读取起始偏移</param>
    /// <param name="buffer">目标缓冲区</param>
    /// <param name="bufferOffset">缓冲区写入起始位置</param>
    /// <param name="length">最大读取长度</param>
    /// <returns>实际读取的字节数</returns>
    public override Int64 GetBytes(Int32 ordinal, Int64 dataOffset, Byte[] buffer, Int32 bufferOffset, Int32 length)
    {
        var buf = CurrentValues[ordinal] as Byte[];
        if (buf == null || buf.Length == 0) return 0L;

        // ADO.NET 契约：从 dataOffset 起最多取 length 字节，length<=0 表示取到末尾
        if (dataOffset < 0) throw new ArgumentOutOfRangeException(nameof(dataOffset));
        var offset = (Int32)dataOffset;
        if (offset >= buf.Length) return 0L;

        var count = buf.Length - offset;
        if (length > 0 && length < count) count = length;
        if (count > buffer.Length - bufferOffset) count = buffer.Length - bufferOffset;
        if (count <= 0) return 0L;

        Buffer.BlockCopy(buf, offset, buffer, bufferOffset, count);
        return count;
    }

    /// <summary>获取指定列的字符值</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>指定列的值</returns>
    public override Char GetChar(Int32 ordinal) => Convert.ToChar(CurrentValues[ordinal]);

    /// <summary>从指定列读取字符流到缓冲区</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <param name="dataOffset">数据读取起始偏移</param>
    /// <param name="buffer">目标字符缓冲区</param>
    /// <param name="bufferOffset">缓冲区写入起始位置</param>
    /// <param name="length">最大读取长度</param>
    /// <returns>实际读取的字符数</returns>
    public override Int64 GetChars(Int32 ordinal, Int64 dataOffset, Char[] buffer, Int32 bufferOffset, Int32 length)
    {
        var str = GetString(ordinal);
        if (String.IsNullOrEmpty(str)) return 0L;

        //计算写入长度
        var maxReadCount = str.Length - dataOffset;               //最大能读
        var maxWriteCount = buffer.Length - bufferOffset;         //最大能写

        var count = maxReadCount < maxWriteCount ? maxReadCount : maxWriteCount;
        count = count < length ? count : length; //取3者最小值
        count = count < 0 ? 0 : count;  //不能小于0

        //写入
        if (count > 0)
            str.CopyTo((Int32)dataOffset, buffer, bufferOffset, (Int32)count);

        return count;
    }

    /// <summary>获取指定列的日期时间值</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>指定列的值</returns>
    public override DateTime GetDateTime(Int32 ordinal) => Convert.ToDateTime(CurrentValues[ordinal]);

    /// <summary>获取指定列的Decimal值</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>指定列的值</returns>
    public override Decimal GetDecimal(Int32 ordinal) => Convert.ToDecimal(CurrentValues[ordinal]);

    /// <summary>获取指定列的双精度浮点值</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>指定列的值</returns>
    public override Double GetDouble(Int32 ordinal) => Convert.ToDouble(CurrentValues[ordinal]);

    /// <summary>获取指定列的单精度浮点值</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>指定列的值</returns>
    public override Single GetFloat(Int32 ordinal) => Convert.ToSingle(CurrentValues[ordinal]);

    /// <summary>获取指定列的GUID值</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>指定列的值</returns>
    public override Guid GetGuid(Int32 ordinal)
    {
        var val = CurrentValues[ordinal];
        if (val is Guid g) return g;
        if (val is String s) return Guid.Parse(s);
        if (val is Byte[] buf) return new Guid(buf);
        return (Guid)val;
    }

    /// <summary>获取指定列的16位有符号整数值</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>指定列的值</returns>
    public override Int16 GetInt16(Int32 ordinal) => Convert.ToInt16(CurrentValues[ordinal]);

    /// <summary>获取指定列的32位有符号整数值</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>指定列的值</returns>
    public override Int32 GetInt32(Int32 ordinal) => Convert.ToInt32(CurrentValues[ordinal]);

    /// <summary>获取指定列的64位有符号整数值</summary>
    /// <param name="ordinal">从零开始的列序号</param>
    /// <returns>指定列的值</returns>
    public override Int64 GetInt64(Int32 ordinal) => Convert.ToInt64(CurrentValues[ordinal]);

    /// <summary>以 System.String 实例的形式获取指定列的值</summary>
    /// <param name="ordinal">从零开始的列序号。</param>
    /// <returns>指定列的值。</returns>
    public override String GetString(Int32 ordinal)
    {
        var val = CurrentValues[ordinal];
        if (val is String s) return s;
        if (val is Byte[] buf) return Encoding.UTF8.GetString(buf);
        return val?.ToString() ?? String.Empty;
    }
    #endregion

    #region 异步方法
    /// <summary>异步读取一行</summary>
    /// <param name="cancellationToken">取消令牌</param>
    /// <returns></returns>
    public override async Task<Boolean> ReadAsync(CancellationToken cancellationToken)
    {
        // HasRows 预取过第一行，首次 Read 直接返回该行，不能再次读取网络
        if (_hasPrefetchedRow)
        {
            _hasPrefetchedRow = false;
            return _hasRows;
        }

        return await ReadCoreAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task<Boolean> ReadCoreAsync(CancellationToken cancellationToken)
    {
        if (_FieldCount <= 0) return false;

        var client = Client;
        SetClientTimeout(client, ReadPhaseTimeout);

        // 复用上一行的数组，避免每行分配一个新 Object[]，减少 GC 压力
        var values = _Values;
        if (values == null || values.Length != _FieldCount)
            values = new Object[_FieldCount];

        var columns = CurrentColumns;
        var result = IsBinaryProtocol
            ? await client.NextBinaryRowAsync(values, columns, cancellationToken, SynchronousIo).ConfigureAwait(false)
            : await client.NextRowAsync(values, columns, cancellationToken, SynchronousIo).ConfigureAwait(false);

        if (!result.HasRow)
        {
            // EOF 到达，记录是否有更多结果集
            _hasMoreResults = result.HasMoreResults;
            _allRowsConsumed = true;
            _hasRowsEvaluated = true;
            _hasRows = _hasAnyRow;
            return false;
        }

        _Values = values;
        _allRowsConsumed = false;
        _hasAnyRow = true;
        _hasRows = true;
        _hasRowsEvaluated = true;
        return true;
    }

    /// <summary>异步下一结果集。支持服务端多语句返回的多结果集</summary>
    /// <param name="cancellationToken">取消令牌</param>
    /// <returns></returns>
    public override async Task<Boolean> NextResultAsync(CancellationToken cancellationToken)
    {
        var client = Client;

        // 如果当前结果集的行未消费完，先跳过剩余行（不解析内容）
        if (_FieldCount > 0 && !_allRowsConsumed)
        {
            SetClientTimeout(client, ReadPhaseTimeout);
            while (true)
            {
                var row = await client.SkipRowAsync(cancellationToken, SynchronousIo).ConfigureAwait(false);
                if (!row.HasRow)
                {
                    _hasMoreResults = row.HasMoreResults;
                    _allRowsConsumed = true;
                    break;
                }
            }
        }

        // 已经读过结果且没有更多结果集，直接返回 false。
        // 用 _hasReadResult 区分初始状态（从未读过）和已读过 OK 包（FieldCount=0）的状态
        if (_hasReadResult && !_hasMoreResults)
        {
            _FieldCount = 0;
            _Columns = null;
            _Values = null;
            _hasRows = false;
            _hasRowsEvaluated = true;
            _hasPrefetchedRow = false;
            return false;
        }

        // 读取下一个结果（第一次或后续）
        var previousTimeout = client.Timeout;
        SetClientTimeout(client, CommandPhaseTimeout);

        try
        {
            client.BeginScratch();
            using var response = await client.ReadPacketAsync(cancellationToken, SynchronousIo, true).ConfigureAwait(false);
            var qr = client.GetResult(response);

            _hasReadResult = true;
            _RecordsAffected += qr.AffectedRows;

            // OK 包自带自增列的最后插入ID，直接回填命令，上层可省去 SELECT LAST_INSERT_ID() 的额外往返
            if (qr.FieldCount <= 0 && Command is MySqlCommand cmd) cmd.LastInsertedId = qr.InsertedId;
            _hasMoreResults = qr.HasMoreResults;

            _FieldCount = qr.FieldCount;
            _Values = null;
            _allRowsConsumed = true;
            _hasAnyRow = false;
            _hasRows = false;
            _hasRowsEvaluated = false;
            _hasPrefetchedRow = false;

            if (qr.FieldCount <= 0)
            {
                // OK 包（INSERT/UPDATE/DELETE）
                _Columns = null;
                _hasRowsEvaluated = true;
                // 根据 ADO.NET 标准，NextResult 每次只移动一个结果。即使当前结果是 OK 包（FieldCount=0），
                // 也成功读取了一个结果，应返回 true；下次调用时通过 _hasMoreResults 判断是否继续。
                return true;
            }

            _Columns = await client.GetColumnsAsync(qr.FieldCount, cancellationToken, SynchronousIo, Command is MySqlCommand c ? c.CommandText : null).ConfigureAwait(false);
            _allRowsConsumed = false;

            return true;
        }
        finally
        {
            // 同步路径保持命令阶段超时直到读取器关闭；避免在 15/30 秒之间切换导致重复 setsockopt
            if (!SynchronousIo) SetClientTimeout(client, ReadPhaseTimeout > 0 ? ReadPhaseTimeout : previousTimeout);
        }
    }

    /// <summary>异步关闭。无需消费剩余结果集，连接从池中取出时 SqlClient.Reset 会清理网络流残余数据</summary>
    /// <returns></returns>
#if NETSTANDARD2_1_OR_GREATER || NETCOREAPP
    public override Task CloseAsync()
        => CloseCoreAsync();
#else
    private Task CloseAsync()
        => CloseCoreAsync();
#endif

    private async Task CloseCoreAsync()
    {
        if (_IsClosed) return;

        _IsClosed = true;

        try
        {
            while (await NextResultAsync(CancellationToken.None).ConfigureAwait(false)) { }

            // 响应已完整消费，标记连接洁净，下一次命令可跳过 socket 探活
            if (Command.Connection is MySqlConnection cleanConn && cleanConn.Client is { Active: true } cleanClient)
                cleanClient.MarkClean();
        }
        catch
        {
            // 关闭阶段尽力清理协议流，失败时仍需释放连接占用，避免后续请求永久阻塞。
        }
        finally
        {
            // 必须在本读取器仍持有连接租约时恢复会话变量，否则其它命令可能插入到恢复之前
            if (ResetSelectLimit)
                await ResetSelectLimitAsync().ConfigureAwait(false);

            // 临时开启的多语句能力必须关回去，连接归还池后不能带着该能力继续服务后续命令
            if (RestoreMultiStatementsOnClose)
            {
                RestoreMultiStatementsOnClose = false;
                await MySqlCommand.DisableMultiStatementsAsync(Command.Connection is MySqlConnection mc ? mc.Client : null).ConfigureAwait(false);
            }

            // SET sql_mode 后刷新缓存，避免后续文本参数按旧转义模式拼接
            if (RefreshSqlModeOnClose)
                await RefreshSqlModeAsync().ConfigureAwait(false);

            if (RestoreTimeoutOnClose && Command.Connection is MySqlConnection conn && conn.Client != null)
                conn.Client.Timeout = OriginalTimeout;

            RestoreTimeoutOnClose = false;
            Activity.Dispose();

            // 在释放连接租约前关闭命令：预编译语句的 COM_STMT_CLOSE 必须写在同一协议流上，
            // 提前释放租约会让其它命令插进来，导致响应错位
            if (CloseCommandOnClose)
            {
                CloseCommandOnClose = false;
                if (Command is MySqlCommand command)
                {
                    try
                    {
                        await command.UnprepareAsync(CancellationToken.None).ConfigureAwait(false);
                    }
                    catch { /* 关闭阶段尽力清理 */ }
                    command.Dispose();
                }
            }

            OperationLease?.Dispose();
            OperationLease = null;

            // ADO.NET 契约：CommandBehavior.CloseConnection 要求在读取器关闭时一并关闭连接
            if (CloseConnectionOnClose)
            {
                CloseConnectionOnClose = false;
                Command.Connection?.Close();
            }
        }
    }

    /// <summary>恢复会话变量 SQL_SELECT_LIMIT。SchemaOnly/SingleRow 借助该变量限制返回行数，不恢复会让会话后续查询持续返回空结果</summary>
    private async Task ResetSelectLimitAsync()
    {
        ResetSelectLimit = false;

        if (Command.Connection is not MySqlConnection conn || conn.Client is not { Active: true } client) return;

        try
        {
            // 复用同一客户端但不重入连接租约（当前读取器仍持有租约）
            var resetConn = new MySqlConnection(conn.ConnectionString) { Client = client };
            using var cmd = new MySqlCommand(resetConn, "SET SQL_SELECT_LIMIT=DEFAULT") { SuppressTracing = true };
            await cmd.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // 恢复失败时会话状态不可信，标记连接失效，避免带着行数限制归还连接池
            client.Active = false;
        }
    }

    /// <summary>重新读取 sql_mode，刷新 NO_BACKSLASH_ESCAPES 判断依据</summary>
    private async Task RefreshSqlModeAsync()
    {
        RefreshSqlModeOnClose = false;

        if (Command.Connection is not MySqlConnection conn || conn.Client is not { Active: true } client) return;

        try
        {
            // 复用同一客户端但不重入连接租约（当前读取器仍持有租约）
            var tempConn = new MySqlConnection(conn.ConnectionString) { Client = client };
            using var cmd = new MySqlCommand(tempConn, "SELECT @@SESSION.sql_mode") { SuppressTracing = true };
            var mode = await cmd.ExecuteScalarAsync(CancellationToken.None).ConfigureAwait(false) as String;
            if (mode == null) return;

            // 复制一份再更新，避免把会话级 sql_mode 写进池共享的 Variables 字典；
            // 归还池时 COM_RESET_CONNECTION 会恢复默认值，池缓存必须保持建连时的原始值
            var variables = client.Variables;
            var copy = variables != null
                ? new Dictionary<String, String>(variables, StringComparer.OrdinalIgnoreCase)
                : new Dictionary<String, String>(StringComparer.OrdinalIgnoreCase);
            copy["sql_mode"] = mode;
            client.Variables = copy;
        }
        catch
        {
            // 查不到最新 sql_mode 时不能继续用旧值拼接参数，标记连接失效
            client.Active = false;
        }
    }

    private static void SetClientTimeout(SqlClient client, Int32 timeout)
    {
        if (client.Timeout != timeout)
            client.Timeout = timeout;
    }

    /// <summary>异步读取当前结果集到 DbTable，跳过外部 DbTable.ReadData 的逐列复制开销</summary>
    /// <remarks>
    /// 直接在驱动层填充 DbTable，利用 TakeValues 实现行数组零拷贝转移，
    /// 避免外部 ReadData 每行通过 dr[i] 逐列读取并二次装箱。
    /// DBNull 值按列类型填充为对应的默认值（0/false/DateTime.MinValue/null）。
    /// </remarks>
    /// <param name="cancellationToken">取消令牌</param>
    /// <returns>填充完毕的 DbTable</returns>
    public async Task<DbTable> ReadTableAsync(CancellationToken cancellationToken = default)
    {
        var dt = new DbTable();
        var columns = _Columns;
        var count = _FieldCount;

        // 填充列名和类型
        var cs = new String[count];
        var ts = new Type[count];
        for (var i = 0; i < count; i++)
        {
            cs[i] = columns![i].Name;
            ts[i] = GetFieldType(i);
        }
        dt.Columns = cs;
        dt.Types = ts;

        // 构建默认值缓存，避免每行每列重复计算
        var defaults = new Object?[count];
        for (var i = 0; i < count; i++)
        {
            defaults[i] = GetDefaultValue(Type.GetTypeCode(ts[i]));
        }

        // 逐行读取，TakeValues 零拷贝转移行数组所有权
        var rows = new List<Object?[]>();
        while (await ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var values = TakeValues()!;
            // 将 DBNull 替换为类型默认值
            for (var i = 0; i < values.Length; i++)
            {
                if (values[i] == DBNull.Value)
                    values[i] = defaults[i];
            }
            rows.Add(values);
        }
        dt.Rows = rows;
        dt.Total = rows.Count;

        return dt;
    }

    /// <summary>异步读取当前结果集并直接映射为实体对象列表，跳过 DbTable 中间层</summary>
    /// <remarks>
    /// 在驱动层直接将每行数据映射到实体属性，避免先构建 DbTable 再 ReadModels 的二次遍历。
    /// 支持 IModel 索引器快速赋值，回退到反射 SetValue。属性名匹配不区分大小写。
    /// 实体类型 T 的属性与构造函数元数据经 DynamicallyAccessedMembers 注解向调用方传导保留要求，NativeAOT 与裁剪下可直接使用。
    /// </remarks>
    /// <typeparam name="T">实体类型，需有无参构造函数</typeparam>
    /// <param name="cancellationToken">取消令牌</param>
    /// <returns>实体对象列表</returns>
    public async Task<IList<T>> ReadModelsAsync<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties | DynamicallyAccessedMemberTypes.PublicParameterlessConstructor | DynamicallyAccessedMemberTypes.NonPublicConstructors)] T>(CancellationToken cancellationToken = default)
    {
        var columns = _Columns;
        var count = _FieldCount;

        // 按 T 缓存属性映射，避免每次反射获取属性与构建字典
        var dic = GetModelProperties(typeof(T));

        // 预计算列名到属性的映射数组，每行复用，消除逐行字典查找
        var colProps = new PropertyInfo?[count];
        for (var i = 0; i < count; i++)
        {
            if (dic.TryGetValue(columns![i].Name, out var pi) && pi.CanWrite) colProps[i] = pi;
        }

        var list = new List<T>();
        var isModel = typeof(IModel).IsAssignableFrom(typeof(T));
        while (await ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            var model = typeof(T).CreateInstance();
            if (model == null) continue;

            var values = CurrentValues;
            if (isModel)
            {
                // IModel 索引器快速赋值
                var ext = (IModel)model;
                for (var i = 0; i < values.Length; i++)
                {
                    var pi = colProps[i];
                    if (pi == null || values[i] == DBNull.Value) continue;
                    ext[pi.Name] = values[i];
                }
            }
            else
            {
                for (var i = 0; i < values.Length; i++)
                {
                    var pi = colProps[i];
                    if (pi == null || values[i] == DBNull.Value) continue;
                    var setter = GetModelSetter(pi);
                    setter(model, values[i]);
                }
            }

            list.Add((T)model);
        }

        return list;
    }

    private static readonly ConcurrentDictionary<Type, Dictionary<String, PropertyInfo>> _modelProperties = new();

    private static Dictionary<String, PropertyInfo> GetModelProperties(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties)] Type type)
    {
        // 不使用 GetOrAdd：值工厂委托的形参拿不到类型注解，裁剪分析器的保留要求无法向调用方传导（AOT 下属性会被裁掉）
        if (_modelProperties.TryGetValue(type, out var dic)) return dic;

        dic = type.GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .ToDictionary(e => SerialHelper.GetName(e), e => e, StringComparer.OrdinalIgnoreCase);
        _modelProperties.TryAdd(type, dic);

        return dic;
    }

    private static readonly ConcurrentDictionary<PropertyInfo, Action<Object, Object?>> _modelSetters = new();

    private static Action<Object, Object?> GetModelSetter(PropertyInfo pi)
        => _modelSetters.GetOrAdd(pi, BuildModelSetter);

    /// <summary>构造属性 setter 委托。含 ChangeType 类型转换</summary>
    /// <param name="pi">属性信息</param>
    /// <returns>setter 委托</returns>
    /// <remarks>
    /// JIT 下用 <c>Expression.Compile</c> 生成 IL 加速赋值；NativeAOT/裁剪下不允许运行时造码，
    /// 改用 <see cref="PropertyInfo.SetValue(Object, Object?)"/> + <see cref="Convert.ChangeType(Object, Type)"/>。
    /// 两者语义等价（null 跳过赋值，保持属性默认值），由 <see cref="RuntimeFeature.IsDynamicCodeSupported"/> 在运行时二选一。
    /// 属性元数据仍由 <see cref="ReadModelsAsync{T}"/> 的 <c>DynamicallyAccessedMembers</c> 注解保留。
    /// </remarks>
    private static Action<Object, Object?> BuildModelSetter(PropertyInfo pi)
    {
#if NET8_0_OR_GREATER
        // NativeAOT/裁剪环境不支持动态代码，Expression.Compile 会退化到解释器甚至直接失败，此时走反射
        if (!RuntimeFeature.IsDynamicCodeSupported) return BuildReflectionSetter(pi);
#endif

        return BuildExpressionSetter(pi);
    }

    /// <summary>用 Expression 编译属性 setter，JIT 下接近直写代码的速度</summary>
    /// <param name="pi">属性信息</param>
    /// <returns>编译后的 setter 委托</returns>
    [UnconditionalSuppressMessage("AOT", "IL3050", Justification = "仅 JIT 环境调用，NativeAOT/裁剪下由 RuntimeFeature.IsDynamicCodeSupported 分流到反射实现")]
    private static Action<Object, Object?> BuildExpressionSetter(PropertyInfo pi)
    {
        var instance = Expression.Parameter(typeof(Object), "instance");
        var value = Expression.Parameter(typeof(Object), "value");

        var changeType = typeof(Convert).GetMethod(nameof(Convert.ChangeType), [typeof(Object), typeof(Type)])!;
        var converted = Expression.Convert(
            Expression.Call(changeType, value, Expression.Constant(pi.PropertyType)),
            pi.PropertyType);

        // null 值（非 DBNull 的 null）跳过赋值，保持属性默认值，与 ChangeType(null) 返回默认值的语义等价
        var assign = Expression.Assign(
            Expression.Property(Expression.Convert(instance, pi.DeclaringType!), pi),
            converted);

        return Expression.Lambda<Action<Object, Object?>>(
            Expression.IfThen(Expression.NotEqual(value, Expression.Constant(null)), assign),
            instance, value).Compile();
    }

    /// <summary>用反射赋值，AOT/裁剪下不依赖动态代码生成</summary>
    /// <param name="pi">属性信息</param>
    /// <returns>反射 setter 委托</returns>
    private static Action<Object, Object?> BuildReflectionSetter(PropertyInfo pi)
    {
        var type = pi.PropertyType;
        return (instance, value) =>
        {
            // null 值（非 DBNull 的 null）跳过赋值，保持属性默认值，与 ChangeType(null) 返回默认值的语义等价
            if (value == null) return;

            var converted = type.IsInstanceOfType(value) ? value : Convert.ChangeType(value, type);
            pi.SetValue(instance, converted);
        };
    }
    #endregion

    #region 辅助
    /// <summary>枚举</summary>
    /// <returns></returns>
    public override IEnumerator GetEnumerator()
    {
        var count = FieldCount;
        for (var i = 0; i < count; i++)
        {
            yield return GetValue(i);
        }
    }

    /// <summary>获取架构表。返回列的元数据信息</summary>
    /// <returns></returns>
    [UnconditionalSuppressMessage("Trimming", "IL2111", Justification = "DataType 列存放 System.Type 引用，仅作数据容器，不反射该类型成员；System.Type 自身成员由运行时保证可用")]
    public override DataTable GetSchemaTable()
    {
        var columns = _Columns;
        if (columns == null || columns.Length == 0) return new DataTable("SchemaTable");

        var dt = new DataTable("SchemaTable");
        dt.Columns.Add("ColumnName", typeof(String));
        dt.Columns.Add("ColumnOrdinal", typeof(Int32));
        dt.Columns.Add("ColumnSize", typeof(Int32));
        dt.Columns.Add("NumericPrecision", typeof(Int32));
        dt.Columns.Add("NumericScale", typeof(Int32));
        dt.Columns.Add("DataType", typeof(Type));
        dt.Columns.Add("IsLong", typeof(Boolean));
        dt.Columns.Add("AllowDBNull", typeof(Boolean));
        dt.Columns.Add("IsReadOnly", typeof(Boolean));
        dt.Columns.Add("IsUnique", typeof(Boolean));
        dt.Columns.Add("IsKey", typeof(Boolean));
        dt.Columns.Add("BaseTableName", typeof(String));
        dt.Columns.Add("BaseColumnName", typeof(String));
        dt.Columns.Add("BaseCatalogName", typeof(String));

        for (var i = 0; i < columns.Length; i++)
        {
            var col = columns[i];
            var row = dt.NewRow();
            row["ColumnName"] = col.Name;
            row["ColumnOrdinal"] = i;
            row["ColumnSize"] = col.Length;
            row["NumericPrecision"] = col.Length;
            row["NumericScale"] = (Int32)col.Scale;
            row["DataType"] = GetFieldType(i);
            row["IsLong"] = col.Length > 255;
            row["AllowDBNull"] = true;
            row["IsReadOnly"] = false;
            row["IsUnique"] = false;
            row["IsKey"] = false;
            row["BaseTableName"] = col.RealTable;
            row["BaseColumnName"] = col.OriginalName;
            row["BaseCatalogName"] = col.Database;
            dt.Rows.Add(row);
        }

        return dt;
    }

    private static IDictionary<TypeCode, Object?>? _defaults;
    private static Object? GetDefaultValue(TypeCode tc)
    {
        if (_defaults == null)
        {
            var dic = new Dictionary<TypeCode, Object?>
            {
                [TypeCode.Boolean] = false,
                [TypeCode.Char] = (Char)0,
                [TypeCode.SByte] = (SByte)0,
                [TypeCode.Byte] = (Byte)0,
                [TypeCode.Int16] = (Int16)0,
                [TypeCode.UInt16] = (UInt16)0,
                [TypeCode.Int32] = 0,
                [TypeCode.UInt32] = (UInt32)0,
                [TypeCode.Int64] = (Int64)0,
                [TypeCode.UInt64] = (UInt64)0,
                [TypeCode.Single] = (Single)0,
                [TypeCode.Double] = (Double)0,
                [TypeCode.Decimal] = (Decimal)0,
                [TypeCode.DateTime] = DateTime.MinValue,
            };
            _defaults = dic;
        }

        return _defaults.TryGetValue(tc, out var obj) ? obj : null;
    }
    #endregion
}