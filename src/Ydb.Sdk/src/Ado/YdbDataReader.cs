using System.Collections.ObjectModel;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Text.Json;
using Google.Protobuf.Collections;
using Microsoft.Extensions.Logging;
using Ydb.Issue;
using Ydb.Query;
using Ydb.Sdk.Ado.Internal;
using Ydb.Sdk.Ado.Schema;
using Ydb.Sdk.Tracing;

namespace Ydb.Sdk.Ado;

/// <summary>
/// Provides a way of reading a forward-only stream of data rows from a YDB database. This class cannot be inherited.
/// </summary>
/// <remarks>
/// YdbDataReader provides a means of reading a forward-only stream of data rows from a YDB database.
/// It implements both synchronous and asynchronous data access methods, and supports streaming of large result sets.
/// The reader is optimized for YDB-specific data types and provides access to YDB-specific functionality.
/// </remarks>
// ReSharper disable once SwitchExpressionHandlesSomeKnownEnumValuesWithExceptionInDefault
public sealed class YdbDataReader : DbDataReader, IAsyncEnumerable<YdbDataRecord>, IDbColumnSchemaGenerator
{
    private const string OperationName = "ExecuteQuery";

    private readonly IServerStream<ExecuteQueryResponsePart> _stream;
    private readonly YdbConnection _connection;
    private readonly YdbMetricsReporter _metricsReporter;
    private readonly YdbTransaction? _ydbTransaction;
    private readonly RepeatedField<IssueMessage> _issueMessagesInStream = new();
    private readonly Activity? _dbActivity;
    private readonly long _startTimestamp;
    private readonly CommandBehavior _behavior;
    private readonly ILogger<YdbDataReader> _logger;
    private bool _connectionClosed;

    private int _currentRowIndex = -1;
    private long _resultSetIndex = -1;
    private ResultSet? _currentResultSet;

    /// <summary>
    /// Gets the query statistics received for this execution, or null when none have been received.
    /// </summary>
    public YdbQueryStats? QueryStats { get; private set; }

    /// <summary>
    /// Gets the query snapshot timestamp, if returned by the server.
    /// </summary>
    /// <remarks>
    /// This is database time, not wall-clock time. Values from different databases must not be compared.
    /// </remarks>
    public YdbVirtualTimestamp? SnapshotTimestamp { get; private set; }

    private interface IMetadata
    {
        IReadOnlyDictionary<string, int> ColumnNameToOrdinal { get; }

        int FieldCount { get; }

        int RowsCount { get; }

        Column GetColumn(int ordinal);
    }

    private IMetadata ReaderMetadata { get; set; } = null!;

    private ResultSet CurrentResultSet => this switch
    {
        { ReaderState: State.ReadResultSet, _currentRowIndex: >= 0 } => _currentResultSet!,
        { ReaderState: State.Close } => throw new InvalidOperationException("The reader is closed"),
        _ => throw new InvalidOperationException("No row is available")
    };

    private RepeatedField<Ydb.Value> CurrentRow => CurrentResultSet.Rows[_currentRowIndex].Items;
    private int RowsCount => ReaderMetadata.RowsCount;

    private enum State
    {
        NewResultSet,
        ReadResultSet,
        IsConsumed,
        Close
    }

    private State ReaderState { get; set; }

    internal bool IsOpen => ReaderState is State.NewResultSet or State.ReadResultSet;

    private YdbDataReader(
        IServerStream<ExecuteQueryResponsePart> resultSetStream,
        YdbConnection connection,
        Activity? dbActivity,
        long startTimestamp,
        CommandBehavior behavior)
    {
        _stream = resultSetStream;
        _connection = connection;
        _metricsReporter = connection.MetricsReporter;
        _ydbTransaction = connection.CurrentTransaction;
        _dbActivity = dbActivity;
        _startTimestamp = startTimestamp;
        _behavior = behavior;
        _logger = connection.LoggerFactory.CreateLogger<YdbDataReader>();
    }

    /// <summary>
    /// Creates a new instance of YdbDataReader from a result set stream.
    /// </summary>
    /// <param name="resultSetStream">The server stream containing query results.</param>
    /// <param name="connection">The YDB connection associated with this reader.</param>
    /// <param name="dbActivity">OTel span for the current operation.</param>
    /// <param name="startTimestamp">Timestamp when the command execution started.</param>
    /// <param name="cancellationToken">Cancellation token for the operation.</param>
    /// <param name="behavior">The command behavior; <see cref="CommandBehavior.CloseConnection"/> closes the connection
    /// when the reader is closed.</param>
    /// <returns>A task that represents the asynchronous operation. The task result contains the initialized YdbDataReader.</returns>
    internal static async Task<YdbDataReader> CreateYdbDataReader(
        IServerStream<ExecuteQueryResponsePart> resultSetStream,
        YdbConnection connection,
        Activity? dbActivity,
        long startTimestamp,
        CancellationToken cancellationToken = default,
        CommandBehavior behavior = CommandBehavior.Default
    )
    {
        var ydbDataReader = new YdbDataReader(resultSetStream, connection, dbActivity, startTimestamp, behavior);
        await ydbDataReader.Init(cancellationToken).ConfigureAwait(false);

        return ydbDataReader;
    }

    private async Task Init(CancellationToken cancellationToken)
    {
        if (State.IsConsumed == await NextExecPart(cancellationToken).ConfigureAwait(false))
        {
            throw new YdbException("YDB server closed the stream");
        }

        ReaderState = State.ReadResultSet;
    }

    /// <summary>
    /// Gets the value of the specified column as a Boolean.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    public override bool GetBoolean(int ordinal) =>
        GetPrimitiveValue(Type.Types.PrimitiveTypeId.Bool, ordinal).UnpackBool();

    /// <summary>
    /// Gets the value of the specified column as a byte.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    public override byte GetByte(int ordinal) =>
        GetPrimitiveValue(Type.Types.PrimitiveTypeId.Uint8, ordinal).UnpackUint8();

    /// <summary>
    /// Gets the value of the specified column as a signed byte.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column as a signed byte.</returns>
    public sbyte GetSByte(int ordinal) => GetPrimitiveValue(Type.Types.PrimitiveTypeId.Int8, ordinal).UnpackInt8();

    /// <summary>
    /// Gets the value of the specified column as a byte array.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column as a byte array.</returns>
    public byte[] GetBytes(int ordinal)
    {
        var type = UnwrapColumnType(ordinal);

        return type.TypeId is Type.Types.PrimitiveTypeId.String or Type.Types.PrimitiveTypeId.Yson
            ? CurrentRow[ordinal].UnpackBytes()
            : throw InvalidCastException<byte[]>(ordinal);
    }

    /// <summary>
    /// Reads a stream of bytes from the specified column offset into the buffer as an array.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <param name="dataOffset">The index within the field from which to start the read operation.</param>
    /// <param name="buffer">The buffer into which to read the stream of bytes.</param>
    /// <param name="bufferOffset">The index for buffer to start the read operation.</param>
    /// <param name="length">The maximum length to copy into the buffer.</param>
    /// <returns>The actual number of bytes read.</returns>
    /// <exception cref="IndexOutOfRangeException">Thrown when dataOffset, bufferOffset, or length are out of range.</exception>
    public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length)
    {
        var bytes = GetBytes(ordinal);

        CheckOffsets(dataOffset, buffer, bufferOffset, length);

        if (buffer == null)
        {
            return bytes.Length;
        }

        var copyCount = Math.Min(bytes.Length - dataOffset, length);

        if (copyCount < 0)
        {
            return 0;
        }

        Array.Copy(bytes, (int)dataOffset, buffer, bufferOffset, copyCount);

        return copyCount;
    }

    /// <summary>
    /// Gets the value of the specified column as a single character.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column as a character.</returns>
    /// <exception cref="System.InvalidCastException">
    /// Thrown when the string is empty or cannot be converted to a character.
    /// </exception>
    public override char GetChar(int ordinal)
    {
        var str = GetString(ordinal);

        return str.Length == 0 ? throw new InvalidCastException("Could not read char - string was empty") : str[0];
    }

    /// <summary>
    /// Reads a stream of characters from the specified column offset into the buffer as an array.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <param name="dataOffset">The index within the field from which to start the read operation.</param>
    /// <param name="buffer">The buffer into which to read the stream of characters.</param>
    /// <param name="bufferOffset">The index for buffer to start the read operation.</param>
    /// <param name="length">The maximum length to copy into the buffer.</param>
    /// <returns>The actual number of characters read.</returns>
    /// <exception cref="IndexOutOfRangeException">Thrown when dataOffset, bufferOffset, or length are out of range.</exception>
    public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length)
    {
        var chars = GetString(ordinal).ToCharArray();

        CheckOffsets(dataOffset, buffer, bufferOffset, length);

        if (buffer == null)
        {
            return chars.Length;
        }

        var copyCount = Math.Min(chars.Length - dataOffset, length);

        if (copyCount < 0)
        {
            return 0;
        }

        Array.Copy(chars, (int)dataOffset, buffer, bufferOffset, copyCount);

        return copyCount;
    }

    private static void CheckOffsets<T>(long dataOffset, T[]? buffer, int bufferOffset, int length)
    {
        if (dataOffset is < 0 or > int.MaxValue)
        {
            throw new IndexOutOfRangeException($"dataOffset must be between 0 and {int.MaxValue}");
        }

        if (buffer != null && (bufferOffset < 0 || bufferOffset > buffer.Length))
        {
            throw new IndexOutOfRangeException($"bufferOffset must be between 0 and {buffer.Length}");
        }

        if (buffer != null && length < 0)
        {
            throw new IndexOutOfRangeException($"length must be between 0 and {buffer.Length}");
        }

        if (buffer != null && length > buffer.Length - bufferOffset)
        {
            throw new IndexOutOfRangeException($"bufferOffset must be between 0 and {buffer.Length - length}");
        }
    }

    /// <summary>
    /// Gets the name of the data type of the specified column.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The string representing the data type of the specified column.</returns>
    public override string GetDataTypeName(int ordinal) => ReaderMetadata.GetColumn(ordinal).Type.YqlTableType();

    /// <summary>
    /// Gets the value of the specified column as a DateTime object.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    public override DateTime GetDateTime(int ordinal)
    {
        var type = UnwrapColumnType(ordinal);

        return type.TypeId switch
        {
            Type.Types.PrimitiveTypeId.Timestamp => CurrentRow[ordinal].UnpackTimestamp(),
            Type.Types.PrimitiveTypeId.Datetime => CurrentRow[ordinal].UnpackDatetime(),
            Type.Types.PrimitiveTypeId.Date => CurrentRow[ordinal].UnpackDate(),
            Type.Types.PrimitiveTypeId.Timestamp64 => CurrentRow[ordinal].UnpackTimestamp64(),
            Type.Types.PrimitiveTypeId.Datetime64 => CurrentRow[ordinal].UnpackDatetime64(),
            Type.Types.PrimitiveTypeId.Date32 => CurrentRow[ordinal].UnpackDate32(),
            _ => throw InvalidCastException<DateTime>(ordinal)
        };
    }

    /// <summary>
    /// Gets the value of the specified column as a TimeSpan object.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column as a TimeSpan.</returns>
    public TimeSpan GetInterval(int ordinal)
    {
        var type = UnwrapColumnType(ordinal);

        return type.TypeId switch
        {
            Type.Types.PrimitiveTypeId.Interval => CurrentRow[ordinal].UnpackInterval(),
            Type.Types.PrimitiveTypeId.Interval64 => CurrentRow[ordinal].UnpackInterval64(),
            _ => throw InvalidCastException<TimeSpan>(ordinal)
        };
    }

    /// <summary>
    /// Gets the value of the specified column as a Decimal object.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    public override decimal GetDecimal(int ordinal)
    {
        var type = UnwrapColumnType(ordinal);

        return type.TypeCase == Type.TypeOneofCase.DecimalType
            ? CurrentRow[ordinal].UnpackDecimal((byte)type.DecimalType.Scale)
            : throw InvalidCastException(Type.TypeOneofCase.DecimalType, ordinal);
    }

    /// <summary>
    /// Gets the value of the specified column as a double-precision floating point number.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    public override double GetDouble(int ordinal)
    {
        var type = UnwrapColumnType(ordinal);

        return type.TypeId switch
        {
            Type.Types.PrimitiveTypeId.Double => CurrentRow[ordinal].UnpackDouble(),
            Type.Types.PrimitiveTypeId.Float => CurrentRow[ordinal].UnpackFloat(),
            _ => throw InvalidCastException<double>(ordinal)
        };
    }

    /// <summary>
    /// Gets the value of the specified column as the requested type.
    /// </summary>
    /// <typeparam name="T">The type of the value to return.</typeparam>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    public override T GetFieldValue<T>(int ordinal)
    {
        if (typeof(T) == typeof(TextReader))
        {
            return (T)(object)GetTextReader(ordinal);
        }

        if (typeof(T) == typeof(Stream))
        {
            return (T)(object)GetStream(ordinal);
        }

        if (typeof(T) == typeof(char))
        {
            return (T)(object)GetChar(ordinal);
        }

        if (typeof(T) == typeof(DateOnly))
        {
            var dateTime = GetDateTime(ordinal);

            return (T)(object)DateOnly.FromDateTime(dateTime);
        }

        if (typeof(T) == typeof(JsonDocument))
        {
            return (T)(object)JsonDocument.Parse(GetString(ordinal));
        }

        if (typeof(T) == typeof(JsonElement))
        {
            return (T)(object)JsonDocument.Parse(GetString(ordinal)).RootElement;
        }

        return base.GetFieldValue<T>(ordinal);
    }

    /// <summary>
    /// Gets the Type that is the data type of the object.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The Type that is the data type of the object.</returns>
    public override System.Type GetFieldType(int ordinal)
    {
        var type = ReaderMetadata.GetColumn(ordinal).Type;

        if (type.TypeCase == Type.TypeOneofCase.OptionalType)
        {
            type = type.OptionalType.Item;
        }

        if (type.TypeCase == Type.TypeOneofCase.DecimalType)
        {
            return typeof(decimal);
        }

        return type.TypeId switch
        {
            Type.Types.PrimitiveTypeId.Date
                or Type.Types.PrimitiveTypeId.Date32
                or Type.Types.PrimitiveTypeId.Datetime
                or Type.Types.PrimitiveTypeId.Datetime64
                or Type.Types.PrimitiveTypeId.Timestamp
                or Type.Types.PrimitiveTypeId.Timestamp64 => typeof(DateTime),
            Type.Types.PrimitiveTypeId.Bool => typeof(bool),
            Type.Types.PrimitiveTypeId.Int8 => typeof(sbyte),
            Type.Types.PrimitiveTypeId.Uint8 => typeof(byte),
            Type.Types.PrimitiveTypeId.Int16 => typeof(short),
            Type.Types.PrimitiveTypeId.Uint16 => typeof(ushort),
            Type.Types.PrimitiveTypeId.Int32 => typeof(int),
            Type.Types.PrimitiveTypeId.Uint32 => typeof(uint),
            Type.Types.PrimitiveTypeId.Int64 => typeof(long),
            Type.Types.PrimitiveTypeId.Uint64 => typeof(ulong),
            Type.Types.PrimitiveTypeId.Float => typeof(float),
            Type.Types.PrimitiveTypeId.Double => typeof(double),
            Type.Types.PrimitiveTypeId.Interval
                or Type.Types.PrimitiveTypeId.Interval64 => typeof(TimeSpan),
            Type.Types.PrimitiveTypeId.Utf8
                or Type.Types.PrimitiveTypeId.JsonDocument
                or Type.Types.PrimitiveTypeId.Json => typeof(string),
            Type.Types.PrimitiveTypeId.String => typeof(byte[]),
            Type.Types.PrimitiveTypeId.Yson => typeof(byte[]),
            Type.Types.PrimitiveTypeId.Uuid => typeof(Guid),
            _ => throw new YdbException($"Unsupported ydb type {type}")
        };
    }

    /// <summary>
    /// Gets the value of the specified column as a single-precision floating point number.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    public override float GetFloat(int ordinal) =>
        GetPrimitiveValue(Type.Types.PrimitiveTypeId.Float, ordinal).UnpackFloat();

    /// <summary>
    /// Gets the value of the specified column as a globally unique identifier (GUID).
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    public override Guid GetGuid(int ordinal) =>
        GetPrimitiveValue(Type.Types.PrimitiveTypeId.Uuid, ordinal).UnpackUuid();

    /// <summary>
    /// Gets the value of the specified column as a 16-bit signed integer.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    public override short GetInt16(int ordinal)
    {
        var type = UnwrapColumnType(ordinal);

        return type.TypeId switch
        {
            Type.Types.PrimitiveTypeId.Int16 => CurrentRow[ordinal].UnpackInt16(),
            Type.Types.PrimitiveTypeId.Int8 => CurrentRow[ordinal].UnpackInt8(),
            Type.Types.PrimitiveTypeId.Uint8 => CurrentRow[ordinal].UnpackUint8(),
            _ => throw InvalidCastException<short>(ordinal)
        };
    }

    /// <summary>
    /// Gets the value of the specified column as a 16-bit unsigned integer.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    public ushort GetUint16(int ordinal)
    {
        var type = UnwrapColumnType(ordinal);

        return type.TypeId switch
        {
            Type.Types.PrimitiveTypeId.Uint16 => CurrentRow[ordinal].UnpackUint16(),
            Type.Types.PrimitiveTypeId.Uint8 => CurrentRow[ordinal].UnpackUint8(),
            _ => throw InvalidCastException<ushort>(ordinal)
        };
    }

    /// <summary>
    /// Gets the value of the specified column as a 32-bit signed integer.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    /// <remarks>
    /// <para>
    /// For <b>Date32</b> type, this method returns the raw storage value as a signed 32-bit integer
    /// representing the number of days since Unix epoch (1970-01-01).
    /// </para>
    /// <para>
    /// This allows reading dates outside the DateTime supported range without conversion errors.
    /// </para>
    /// </remarks>
    public override int GetInt32(int ordinal)
    {
        var type = UnwrapColumnType(ordinal);

        return type.TypeId switch
        {
            Type.Types.PrimitiveTypeId.Int32 => CurrentRow[ordinal].UnpackInt32(),
            Type.Types.PrimitiveTypeId.Int16 => CurrentRow[ordinal].UnpackInt16(),
            Type.Types.PrimitiveTypeId.Int8 => CurrentRow[ordinal].UnpackInt8(),
            Type.Types.PrimitiveTypeId.Uint16 => CurrentRow[ordinal].UnpackUint16(),
            Type.Types.PrimitiveTypeId.Uint8 => CurrentRow[ordinal].UnpackUint8(),
            Type.Types.PrimitiveTypeId.Date32 => CurrentRow[ordinal].Int32Value,
            _ => throw InvalidCastException<int>(ordinal)
        };
    }

    /// <summary>
    /// Gets the value of the specified column as a 32-bit unsigned integer.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    public uint GetUint32(int ordinal)
    {
        var type = UnwrapColumnType(ordinal);

        return type.TypeId switch
        {
            Type.Types.PrimitiveTypeId.Uint32 => CurrentRow[ordinal].UnpackUint32(),
            Type.Types.PrimitiveTypeId.Uint16 => CurrentRow[ordinal].UnpackUint16(),
            Type.Types.PrimitiveTypeId.Uint8 => CurrentRow[ordinal].UnpackUint8(),
            _ => throw InvalidCastException<uint>(ordinal)
        };
    }

    /// <summary>
    /// Gets the value of the specified column as a 64-bit signed integer.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    /// <remarks>
    /// <para>
    /// For extended range date/time types, this method returns the raw storage value:
    /// </para>
    /// <list type="bullet">
    /// <item><description>
    /// <b>Datetime64</b>: Returns the number of seconds since Unix epoch (1970-01-01 00:00:00 UTC).
    /// </description></item>
    /// <item><description>
    /// <b>Timestamp64</b>: Returns the number of microseconds since Unix epoch (1970-01-01 00:00:00 UTC).
    /// </description></item>
    /// <item><description>
    /// <b>Interval64</b>: Returns the number of microseconds in the time interval.
    /// </description></item>
    /// </list>
    /// <para>
    /// This allows reading values outside the DateTime/TimeSpan supported range without conversion errors.
    /// </para>
    /// </remarks>
    public override long GetInt64(int ordinal)
    {
        var type = UnwrapColumnType(ordinal);

        return type.TypeId switch
        {
            Type.Types.PrimitiveTypeId.Int64 => CurrentRow[ordinal].UnpackInt64(),
            Type.Types.PrimitiveTypeId.Int32 => CurrentRow[ordinal].UnpackInt32(),
            Type.Types.PrimitiveTypeId.Int16 => CurrentRow[ordinal].UnpackInt16(),
            Type.Types.PrimitiveTypeId.Int8 => CurrentRow[ordinal].UnpackInt8(),
            Type.Types.PrimitiveTypeId.Uint32 => CurrentRow[ordinal].UnpackUint32(),
            Type.Types.PrimitiveTypeId.Uint16 => CurrentRow[ordinal].UnpackUint16(),
            Type.Types.PrimitiveTypeId.Uint8 => CurrentRow[ordinal].UnpackUint8(),
            Type.Types.PrimitiveTypeId.Datetime64 => CurrentRow[ordinal].Int64Value,
            Type.Types.PrimitiveTypeId.Timestamp64 => CurrentRow[ordinal].Int64Value,
            Type.Types.PrimitiveTypeId.Interval64 => CurrentRow[ordinal].Int64Value,
            _ => throw InvalidCastException<long>(ordinal)
        };
    }

    /// <summary>
    /// Gets the value of the specified column as a 64-bit unsigned integer.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    public ulong GetUint64(int ordinal)
    {
        var type = UnwrapColumnType(ordinal);

        return type.TypeId switch
        {
            Type.Types.PrimitiveTypeId.Uint64 => CurrentRow[ordinal].UnpackUint64(),
            Type.Types.PrimitiveTypeId.Uint32 => CurrentRow[ordinal].UnpackUint32(),
            Type.Types.PrimitiveTypeId.Uint16 => CurrentRow[ordinal].UnpackUint16(),
            Type.Types.PrimitiveTypeId.Uint8 => CurrentRow[ordinal].UnpackUint8(),
            _ => throw InvalidCastException<ulong>(ordinal)
        };
    }

    /// <summary>
    /// Gets the name of the specified column.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The name of the specified column.</returns>
    public override string GetName(int ordinal) => ReaderMetadata.GetColumn(ordinal).Name;

    /// <summary>
    /// Gets the column ordinal given the name of the column.
    /// </summary>
    /// <param name="name">The name of the column.</param>
    /// <returns>The zero-based column ordinal.</returns>
    /// <exception cref="IndexOutOfRangeException">Thrown when the column name is not found.</exception>
    public override int GetOrdinal(string name)
    {
        if (ReaderMetadata.ColumnNameToOrdinal.TryGetValue(name, out var ordinal))
        {
            return ordinal;
        }

        for (var i = 0; i < ReaderMetadata.FieldCount; i++)
        {
            if (string.Equals(ReaderMetadata.GetColumn(i).Name, name, StringComparison.OrdinalIgnoreCase))
            {
                return i;
            }
        }

        throw new IndexOutOfRangeException($"Field not found in row: {name}");
    }

    /// <summary>
    /// Gets the value of the specified column as a string.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column.</returns>
    public override string GetString(int ordinal)
    {
        var type = UnwrapColumnType(ordinal);

        return type.TypeId is Type.Types.PrimitiveTypeId.Utf8 or Type.Types.PrimitiveTypeId.Json
            or Type.Types.PrimitiveTypeId.JsonDocument
            ? CurrentRow[ordinal].UnpackText()
            : throw InvalidCastException<ulong>(ordinal);
    }

    /// <summary>
    /// Gets the value of the specified column as a TextReader.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>A TextReader containing the column value.</returns>
    public override TextReader GetTextReader(int ordinal) => new StringReader(GetString(ordinal));

    /// <summary>
    /// Gets the value of the specified column in its native format.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column in its native format.</returns>
    public override object GetValue(int ordinal)
    {
        var type = GetColumnType(ordinal);
        var ydbValue = CurrentRow[ordinal];

        if (ydbValue.IsNull())
        {
            return DBNull.Value;
        }

        if (type.TypeCase == Type.TypeOneofCase.OptionalType)
        {
            type = type.OptionalType.Item;
        }

        return ydbValue.UnpackObject(type);
    }

    /// <summary>
    /// Populates an array of objects with the column values of the current row.
    /// </summary>
    /// <param name="values">An array of Object into which to copy the attribute columns.</param>
    /// <returns>The number of instances of Object in the array.</returns>
    public override int GetValues(object[] values)
    {
        ArgumentNullException.ThrowIfNull(values);
        if (FieldCount == 0)
        {
            throw new InvalidOperationException("No resultset is currently being traversed");
        }

        var count = Math.Min(FieldCount, values.Length);
        for (var i = 0; i < count; i++)
            values[i] = GetValue(i);
        return count;
    }

    /// <summary>
    /// Gets a value that indicates whether the specified column contains null values.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>true if the specified column is equivalent to DBNull; otherwise, false.</returns>
    public override bool IsDBNull(int ordinal) => CurrentRow[ordinal].IsNull();

    /// <summary>
    /// Gets the number of columns in the current row.
    /// </summary>
    public override int FieldCount => ReaderMetadata.FieldCount;

    /// <summary>
    /// Gets the value of the specified column in its native format given the column ordinal.
    /// </summary>
    /// <param name="ordinal">The zero-based column ordinal.</param>
    /// <returns>The value of the specified column in its native format.</returns>
    public override object this[int ordinal] => GetValue(ordinal);

    /// <summary>
    /// Gets the value of the specified column in its native format given the column name.
    /// </summary>
    /// <param name="name">The name of the column.</param>
    /// <returns>The value of the specified column in its native format.</returns>
    public override object this[string name] => GetValue(GetOrdinal(name));

    /// <summary>
    /// Gets the number of rows changed, inserted, or deleted by execution of the SQL statement.
    /// </summary>
    /// <remarks>
    /// Returns the server-provided affected-row count when collection was enabled; otherwise -1.
    /// </remarks>
    public override int RecordsAffected => QueryStats?.AffectedRows is { } rows && rows <= int.MaxValue
        ? (int)rows
        : -1;

    /// <summary>
    /// Gets a value that indicates whether the data reader contains one or more rows.
    /// </summary>
    public override bool HasRows => ReaderMetadata.RowsCount > 0;

    /// <summary>
    /// Gets a value that indicates whether the data reader is closed.
    /// </summary>
    public override bool IsClosed => ReaderState == State.Close;

    /// <summary>
    /// Advances the data reader to the next result set.
    /// </summary>
    /// <returns>true if there are more result sets; otherwise, false.</returns>
    public override bool NextResult() => NextResultAsync().GetAwaiter().GetResult();

    /// <summary>
    /// Advances the data reader to the next record.
    /// </summary>
    /// <returns>true if there are more rows; otherwise, false.</returns>
    public override bool Read() => ReadAsync().GetAwaiter().GetResult();

    /// <summary>
    /// Asynchronously advances the data reader to the next result set.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that represents the asynchronous operation. The task result indicates whether there are more result sets.</returns>
    public override async Task<bool> NextResultAsync(CancellationToken cancellationToken)
    {
        ThrowIfClosed();

        ReaderState = ReaderState switch
        {
            State.IsConsumed => State.IsConsumed,
            State.NewResultSet => State.ReadResultSet,
            State.ReadResultSet => await new Func<Task<State>>(async () =>
            {
                State state;
                while ((state = await NextExecPart(cancellationToken).ConfigureAwait(false)) == State.ReadResultSet)
                {
                }

                return state == State.NewResultSet ? State.ReadResultSet : state;
            })().ConfigureAwait(false),
            State.Close => State.Close, // not invoke
            _ => throw new ArgumentOutOfRangeException(ReaderState.ToString())
        };

        return ReaderState != State.IsConsumed;
    }

    /// <summary>
    /// Asynchronously advances the data reader to the next record.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that represents the asynchronous operation. The task result indicates whether there are more rows.</returns>
    public override async Task<bool> ReadAsync(CancellationToken cancellationToken)
    {
        ThrowIfClosed();

        if (ReaderState == State.IsConsumed)
        {
            return false;
        }

        if (++_currentRowIndex < RowsCount)
        {
            return true;
        }

        while ((ReaderState = await NextExecPart(cancellationToken).ConfigureAwait(false)) ==
               State.ReadResultSet) // reset _currentRowIndex
        {
            if (++_currentRowIndex < RowsCount)
            {
                return true;
            }
        }

        return false;
    }

    private void ThrowIfClosed()
    {
        if (ReaderState == State.Close)
        {
            throw new InvalidOperationException("The reader is closed");
        }
    }

    /// <summary>
    /// Gets a value indicating the depth of nesting for the current row.
    /// </summary>
    /// <remarks>
    /// For YdbDataReader, this always returns 0 as YDB does not support nested result sets.
    /// </remarks>
    public override int Depth => 0;

    /// <summary>
    /// Returns an enumerator that iterates through the <see cref="YdbDataReader"/>.
    /// </summary>
    /// <returns>An enumerator that can be used to iterate through the <see cref="YdbDataRecord"/> collection.</returns>
    /// <remarks>
    /// This method provides synchronous enumeration over the data reader records.
    /// Each iteration advances the reader to the next row.
    /// </remarks>
    public override IEnumerator<YdbDataRecord> GetEnumerator()
    {
        while (Read())
        {
            yield return new YdbDataRecord(this);
        }
    }

    /// <summary>
    /// Asynchronously closes the <see cref="YdbDataReader"/> object.
    /// </summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    /// <remarks>
    /// This method closes the reader and releases any resources associated with it.
    /// If the reader is closed during a transaction, the transaction will be marked as failed.
    /// 
    /// <para>
    /// Important: If the stream is not fully read to the end, the session associated with this stream
    /// and the corresponding <see cref="YdbConnection"/> will be marked as invalid to avoid
    /// <see cref="StatusCode.SessionBusy"/> errors. Because the session may be returned to the pool
    /// and immediately reused for a new request while the previous one is still not completed.
    /// </para>
    /// </remarks>
    public override async Task CloseAsync()
        => await CloseAsyncCore(closeConnection: true).ConfigureAwait(false);

    internal async Task CloseFromConnectionAsync()
    {
        _connectionClosed = true;
        await CloseAsyncCore(closeConnection: false).ConfigureAwait(false);
    }

    private async Task CloseAsyncCore(bool closeConnection)
    {
        try
        {
            await CloseReaderAsync().ConfigureAwait(false);
        }
        finally
        {
            // CommandBehavior.CloseConnection: "the associated Connection object is closed when the associated
            // DataReader object is closed", also when closing the reader throws or a failed read already closed it.
            if (closeConnection && (_behavior & CommandBehavior.CloseConnection) != 0 && !_connectionClosed)
            {
                _connectionClosed = true;
                await _connection.CloseAsync().ConfigureAwait(false);
            }
        }
    }

    private async Task CloseReaderAsync()
    {
        if (ReaderState == State.Close)
        {
            return;
        }

        var isConsumed = ReaderState == State.IsConsumed ||
                         (!await ReadAsync().ConfigureAwait(false) && ReaderState == State.IsConsumed);
        ReaderMetadata = CloseMetadata.Instance;
        ReaderState = State.Close;
        _dbActivity?.Dispose();
        CompleteCommandMetrics();

        if (isConsumed)
        {
            return;
        }

        _connection.OnNotSuccessStatusCode(StatusCode.StreamCancelled);
        _stream.Dispose();

        if (_ydbTransaction != null)
        {
            _ydbTransaction.Failed = true;
            _metricsReporter.ReportOperationFailed(StatusCode.StreamCancelled, OperationName);

            throw new YdbException(StatusCode.StreamCancelled,
                "YdbDataReader was closed during transaction execution. Transaction is broken!");
        }
    }

    private void CompleteCommandMetrics() =>
        _metricsReporter.ReportCommandStop(_startTimestamp, OperationName);

    /// <summary>
    /// Closes the <see cref="YdbDataReader"/> object.
    /// </summary>
    /// <remarks>
    /// This method closes the reader and releases any resources associated with it.
    /// If the reader is closed during a transaction, the transaction will be marked as failed.
    /// 
    /// <para>
    /// Important: If the stream is not fully read to the end, the session associated with this stream
    /// and the corresponding <see cref="YdbConnection"/> will be marked as invalid to avoid
    /// <see cref="StatusCode.SessionBusy"/> errors. Because the session may be returned to the pool
    /// and immediately reused for a new request while the previous one is still not completed.
    /// </para>
    /// </remarks>
    public override void Close() => CloseAsync().GetAwaiter().GetResult();

    private Type UnwrapColumnType(int ordinal)
    {
        var type = GetColumnType(ordinal);

        if (CurrentRow[ordinal].IsNull())
            throw new InvalidCastException("Field is null.");

        return type.TypeCase == Type.TypeOneofCase.OptionalType ? type.OptionalType.Item : type;
    }

    private Type GetColumnType(int ordinal) => ReaderMetadata.GetColumn(ordinal).Type;

    /// <summary>
    /// Returns schema information for the columns in the current result set.
    /// </summary>
    public ReadOnlyCollection<YdbDbColumn> GetColumnSchema()
    {
        var columns = new YdbDbColumn[FieldCount];
        for (var i = 0; i < columns.Length; i++)
        {
            columns[i] = new YdbDbColumn(i, GetName(i), GetFieldType(i), GetDataTypeName(i), GetColumnType(i));
        }

        return new ReadOnlyCollection<YdbDbColumn>(columns);
    }

    ReadOnlyCollection<DbColumn> IDbColumnSchemaGenerator.GetColumnSchema() =>
        new(GetColumnSchema().ToArray<DbColumn>());

    /// <summary>
    /// Returns a <see cref="DataTable"/> that describes the column metadata of the current result set.
    /// </summary>
    public override DataTable? GetSchemaTable()
    {
        if (FieldCount == 0)
        {
            return null;
        }

        var table = new DataTable("SchemaTable");

        table.Columns.Add("ColumnName", typeof(string));
        table.Columns.Add("ColumnOrdinal", typeof(int));
        table.Columns.Add("ColumnSize", typeof(int));
        table.Columns.Add("NumericPrecision", typeof(int));
        table.Columns.Add("NumericScale", typeof(int));
        table.Columns.Add("IsUnique", typeof(bool));
        table.Columns.Add("IsKey", typeof(bool));
        table.Columns.Add("BaseServerName", typeof(string));
        table.Columns.Add("BaseCatalogName", typeof(string));
        table.Columns.Add("BaseColumnName", typeof(string));
        table.Columns.Add("BaseSchemaName", typeof(string));
        table.Columns.Add("BaseTableName", typeof(string));
        table.Columns.Add("DataType", typeof(System.Type));
        table.Columns.Add("AllowDBNull", typeof(bool));
        table.Columns.Add("ProviderType", typeof(int));
        table.Columns.Add("IsAliased", typeof(bool));
        table.Columns.Add("IsExpression", typeof(bool));
        table.Columns.Add("IsIdentity", typeof(bool));
        table.Columns.Add("IsAutoIncrement", typeof(bool));
        table.Columns.Add("IsRowVersion", typeof(bool));
        table.Columns.Add("IsHidden", typeof(bool));
        table.Columns.Add("IsLong", typeof(bool));
        table.Columns.Add("IsReadOnly", typeof(bool));
        table.Columns.Add("ProviderSpecificDataType", typeof(System.Type));
        table.Columns.Add("DataTypeName", typeof(string));

        foreach (var column in GetColumnSchema())
        {
            var row = table.NewRow();

            row["ColumnName"] = column.ColumnName;
            row["ColumnOrdinal"] = column.ColumnOrdinal ?? -1;
            row["ColumnSize"] = column.ColumnSize ?? -1;
            row["NumericPrecision"] = column.NumericPrecision ?? 0;
            row["NumericScale"] = column.NumericScale ?? 0;
            row["IsUnique"] = column.IsUnique == true;
            row["IsKey"] = column.IsKey == true;
            row["BaseServerName"] = "";
            row["BaseCatalogName"] = column.BaseCatalogName;
            row["BaseColumnName"] = column.BaseColumnName;
            row["BaseSchemaName"] = column.BaseSchemaName;
            row["BaseTableName"] = column.BaseTableName;
            row["DataType"] = column.DataType;
            row["AllowDBNull"] = (object?)column.AllowDBNull ?? DBNull.Value;
            row["ProviderType"] = (object?)column.YdbDbType ?? DBNull.Value;
            row["IsAliased"] = column.IsAliased == true;
            row["IsExpression"] = column.IsExpression == true;
            row["IsIdentity"] = column.IsIdentity == true;
            row["IsAutoIncrement"] = column.IsAutoIncrement == true;
            row["IsRowVersion"] = false;
            row["IsHidden"] = column.IsHidden == true;
            row["IsLong"] = column.IsLong == true;
            row["IsReadOnly"] = column.IsReadOnly == true;
            row["DataTypeName"] = column.DataTypeName;

            table.Rows.Add(row);
        }

        return table;
    }

    private Ydb.Value GetPrimitiveValue(Type.Types.PrimitiveTypeId primitiveTypeId, int ordinal)
    {
        var type = UnwrapColumnType(ordinal);
        var ydbValue = CurrentRow[ordinal];

        return type.TypeId == primitiveTypeId ? ydbValue : throw InvalidCastException(primitiveTypeId, ordinal);
    }

    private async ValueTask<State> NextExecPart(CancellationToken cancellationToken)
    {
        try
        {
            _currentRowIndex = -1;

            if (!await _stream.MoveNextAsync(cancellationToken).ConfigureAwait(false))
            {
                if (_ydbTransaction?.AutoCommit == true)
                {
                    _ydbTransaction.Completed = true;
                }

                return State.IsConsumed;
            }

            var part = _stream.Current;

            if (part.SnapshotTimestamp is not null)
            {
                SnapshotTimestamp ??= new YdbVirtualTimestamp(part.SnapshotTimestamp);
            }

            if (part.ExecStats is not null)
            {
                QueryStats ??= new YdbQueryStats(part.ExecStats);
            }

            if (_ydbTransaction is not null && part.CommitTimestamp is not null)
            {
                _ydbTransaction.CommitTimestamp ??= new YdbVirtualTimestamp(part.CommitTimestamp);
            }

            _issueMessagesInStream.AddRange(part.Issues);

            if (part.Status.IsNotSuccess())
            {
                while (await _stream.MoveNextAsync(cancellationToken).ConfigureAwait(false))
                {
                    _issueMessagesInStream.AddRange(_stream.Current.Issues);
                }

                throw YdbException.FromServer(part.Status, _issueMessagesInStream);
            }

            _currentResultSet = part.ResultSet;
            ReaderMetadata = _currentResultSet != null ? new Metadata(_currentResultSet) : EmptyMetadata.Instance;

            if (_ydbTransaction != null && part.TxMeta != null)
            {
                _ydbTransaction.TxId ??= part.TxMeta.Id;
            }

            if (part.ResultSetIndex <= _resultSetIndex)
            {
                return State.ReadResultSet;
            }

            _resultSetIndex = part.ResultSetIndex;

            return State.NewResultSet;
        }
        catch (YdbException e)
        {
            var cancellationException =
                e.Code == StatusCode.ClientTransportCancelled && cancellationToken.IsCancellationRequested
                    ? new OperationCanceledException(e.Message, e, cancellationToken)
                    : null;

            ReaderState = State.Close;

            if (_ydbTransaction != null)
            {
                _ydbTransaction.Failed = true;
            }

            CompleteCommandMetrics();

            _metricsReporter.ReportOperationFailed(e.Code, OperationName);
            _connection.OnNotSuccessStatusCode(e.Code);
            _dbActivity?.SetException((Exception?)cancellationException ?? e);
            _dbActivity?.Dispose();

            await CloseConnectionAfterErrorAsync().ConfigureAwait(false);

            if (cancellationException is not null)
            {
                throw cancellationException;
            }

            throw;
        }
        catch (OperationCanceledException)
        {
            ReaderState = State.Close;
            CompleteCommandMetrics();
            _dbActivity?.Dispose();

            await CloseConnectionAfterErrorAsync().ConfigureAwait(false);

            throw;
        }
    }

    private async Task CloseConnectionAfterErrorAsync()
    {
        if ((_behavior & CommandBehavior.CloseConnection) == 0 || _connectionClosed)
        {
            return;
        }

        _connectionClosed = true;
        try
        {
            await _connection.CloseAsync().ConfigureAwait(false);
        }
        catch (Exception closeException)
        {
            // Keep the original read/stream exception as the one the caller sees; the close failure is logged.
            _logger.LogWarning(closeException, "Failed to close the connection after a reader error.");
        }
    }

    /// <summary>
    /// Asynchronously releases the unmanaged resources used by the YdbDataReader.
    /// </summary>
    /// <returns>A ValueTask representing the asynchronous disposal operation.</returns>
    /// <remarks>
    /// This method closes the reader and releases any resources associated with it.
    /// 
    /// <para>
    /// Important: If the stream is not fully read to the end, the session associated with this stream
    /// and the corresponding <see cref="YdbConnection"/> will be marked as invalid to avoid
    /// <see cref="StatusCode.SessionBusy"/> errors. Because the session may be returned to the pool
    /// and immediately reused for a new request while the previous one is still not completed.
    /// </para>
    /// </remarks>
    public override async ValueTask DisposeAsync() => await CloseAsync().ConfigureAwait(false);

    /// <summary>
    /// Returns an async enumerator that iterates through the YdbDataReader asynchronously.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the enumeration.</param>
    /// <returns>An async enumerator that can be used to iterate through the YdbDataRecord collection.</returns>
    /// <remarks>
    /// This method provides asynchronous enumeration over the data reader records.
    /// Each iteration advances the reader to the next row asynchronously.
    /// </remarks>
    public async IAsyncEnumerator<YdbDataRecord> GetAsyncEnumerator(CancellationToken cancellationToken = new())
    {
        while (await ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            yield return new YdbDataRecord(this);
        }
    }

    private class EmptyMetadata : IMetadata
    {
        public static readonly IMetadata Instance = new EmptyMetadata();

        private EmptyMetadata()
        {
        }

        public IReadOnlyDictionary<string, int> ColumnNameToOrdinal =>
            throw new InvalidOperationException("No resultset is currently being traversed");

        public int FieldCount => 0;
        public int RowsCount => 0;

        public Column GetColumn(int ordinal) =>
            throw new InvalidOperationException("No resultset is currently being traversed");
    }

    private class CloseMetadata : IMetadata
    {
        public static readonly IMetadata Instance = new CloseMetadata();

        private CloseMetadata()
        {
        }

        public IReadOnlyDictionary<string, int> ColumnNameToOrdinal =>
            throw new InvalidOperationException("The reader is closed");

        public int FieldCount => throw new InvalidOperationException("The reader is closed");
        public int RowsCount => 0;

        public Column GetColumn(int ordinal) => throw new InvalidOperationException("The reader is closed");
    }

    private class Metadata : IMetadata
    {
        private RepeatedField<Column> Columns { get; }

        public IReadOnlyDictionary<string, int> ColumnNameToOrdinal { get; }
        public int FieldCount { get; }
        public int RowsCount { get; }

        public Metadata(ResultSet resultSet)
        {
            Columns = resultSet.Columns;
            ColumnNameToOrdinal = Columns
                .Select((c, idx) => (c.Name, Index: idx))
                .ToDictionary(t => t.Name, t => t.Index);
            RowsCount = resultSet.Rows.Count;
            FieldCount = resultSet.Columns.Count;
        }

        public Column GetColumn(int ordinal)
        {
            if (ordinal < 0 || ordinal >= FieldCount)
            {
                throw new IndexOutOfRangeException("Ordinal must be between 0 and " + (FieldCount - 1));
            }

            return Columns[ordinal];
        }
    }

    private InvalidCastException InvalidCastException<T>(int ordinal) =>
        new($"Field YDB type {GetColumnType(ordinal)} can't be cast to {typeof(T)} type.");

    private InvalidCastException InvalidCastException(Type.Types.PrimitiveTypeId expectedType, int ordinal) =>
        new($"Invalid type of YDB value, expected primitive typeId: {expectedType}, actual: {GetColumnType(ordinal)}.");

    private InvalidCastException InvalidCastException(Type.TypeOneofCase expectedType, int ordinal)
        => new($"Invalid type of YDB value, expected: {expectedType}, actual: {GetColumnType(ordinal)}.");
}
