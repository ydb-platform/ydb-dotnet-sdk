namespace Ydb.Sdk.Internal;

internal static class TimeSpanUtils
{
    internal const long TicksPerMicrosecond = TimeSpan.TicksPerMillisecond / 1000;

    internal static TimeSpan Seconds(this int seconds) =>
        seconds == 0 ? Timeout.InfiniteTimeSpan : TimeSpan.FromSeconds(seconds);
}
