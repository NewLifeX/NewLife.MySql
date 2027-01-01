#if !NET5_0_OR_GREATER
using System.Runtime.CompilerServices;

namespace NewLife.MySql.EntityFramework;

/// <summary>模块加载时触发源生成器词表注册</summary>
internal static class LocalizationModuleInitializer
{
    /// <summary>执行源生成器生成的 LocalizationTable 静态构造</summary>
    [ModuleInitializer]
    internal static void Register() => RuntimeHelpers.RunClassConstructor(typeof(global::NewLife.LocalizationTable).TypeHandle);
}
#endif
