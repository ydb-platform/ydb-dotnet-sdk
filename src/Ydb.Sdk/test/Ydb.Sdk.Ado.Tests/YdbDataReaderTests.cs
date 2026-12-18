using System.Data;
using System.Reflection;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;
using Ydb.Issue;
using Ydb.Query;
using Ydb.Sdk.Ado.Session;
using Ydb.Sdk.Ado.Tests.Utils;
using Ydb.Sdk.Ado.YdbType;
using Ydb.TableStats;

namespace Ydb.Sdk.Ado.Tests;

public class YdbDataReaderTests : TestBase
{
    [Fact]
    public async Task BasedIteration_WhenNotCallMethodRead_ThrowException()
    {
        await using var ydbConnection = await CreateOpenConnectionAsync();
        var reader = await CreateYdbDataReader(EnumeratorSuccess(), ydbConnection);

        Assert.Null(reader.QueryStats);
        Assert.Null(reader.SnapshotTimestamp);

        // Read first metadata
        Assert.True(reader.HasRows);
        Assert.Equal(1, reader.FieldCount);
        Assert.Equal("Bool", reader.GetDataTypeName(0));

        Assert.Equal("No row is available", Assert.Throws<InvalidOperationException>(() => reader.GetValue(0)).Message);

        Assert.Equal("No row is available",
            Assert.Throws<InvalidOperationException>(() => reader.GetValue(0)).Message); // Need Read()

        Assert.True(reader.Read());
        Assert.True(reader.GetBoolean(0));

        Assert.Equal("Ordinal must be between 0 and 0",
            Assert.Throws<IndexOutOfRangeException>(() => reader.GetBoolean(1)).Message);

        Assert.False(reader.Read());
        Assert.False(reader.IsClosed);

        Assert.Equal("No row is available",
            Assert.Throws<InvalidOperationException>(() => reader.GetValue(0)).Message);
        Assert.Equal(ConnectionState.Open, ydbConnection.State);

        await reader.CloseAsync();
        Assert.True(reader.IsClosed);
        Assert.Equal("The reader is closed",
            Assert.Throws<InvalidOperationException>(() => reader.GetValue(0)).Message);
        Assert.Equal("The reader is closed",
            Assert.Throws<InvalidOperationException>(() => reader.Read()).Message);
    }

    [Fact]
    public async Task CreateYdbDataReader_WhenAbortedStatus_ThrowException()
    {
        await using var ydbConnection = await CreateOpenConnectionAsync();

        Assert.Equal("Status: BadSession", (await Assert.ThrowsAsync<YdbException>(() =>
            CreateYdbDataReader(SingleEnumeratorFailed, ydbConnection))).Message);
        Assert.Equal(ConnectionState.Broken, ydbConnection.State);
    }

    [Fact]
    public async Task NextResult_WhenNextResultSkipResultSet_ReturnNextResultSet()
    {
        await using var ydbConnection = await CreateOpenConnectionAsync();
        var reader = await CreateYdbDataReader(EnumeratorSuccess(2), ydbConnection);

        Assert.True(reader.NextResult());
        Assert.True(reader.Read());
        Assert.True((bool)reader.GetValue(0));

        Assert.False(reader.Read());
        Assert.False(reader.NextResult());
        Assert.Equal(ConnectionState.Open, ydbConnection.State);
    }

    [Fact]
    public async Task NextResult_WhenFirstRead_ReturnResultSet()
    {
        await using var ydbConnection = await CreateOpenConnectionAsync();
        var reader = await CreateYdbDataReader(EnumeratorSuccess(2), ydbConnection);

        Assert.True(reader.Read());
        Assert.True((bool)reader.GetValue(0));
        Assert.False(reader.Read());

        Assert.True(reader.NextResult());
        Assert.True(reader.Read());
        Assert.True((bool)reader.GetValue(0));

        Assert.False(reader.NextResult());
        Assert.False(reader.Read());
        Assert.Equal(ConnectionState.Open, ydbConnection.State);
    }

    [Fact]
    public async Task NextResult_WhenLongResultSet_ReturnResultSet()
    {
        await using var ydbConnection = await CreateOpenConnectionAsync();
        var reader = await CreateYdbDataReader(EnumeratorSuccess(2, true), ydbConnection);

        Assert.True(reader.Read());
        Assert.True((bool)reader.GetValue(0));
        Assert.True(reader.Read());
        Assert.True((bool)reader.GetValue(0));
        Assert.False(reader.Read());

        Assert.True(reader.NextResult());
        Assert.True(reader.Read());
        Assert.True((bool)reader.GetValue(0));

        Assert.False(reader.NextResult());
        Assert.False(reader.Read());
        Assert.Equal(ConnectionState.Open, ydbConnection.State);
    }

    [Fact]
    public async Task Read_WhenReadAsyncThrowException_AggregateIssuesBeforeErrorAndAfter()
    {
        var result = ResultSet.Parser.ParseJson(
            "{ \"columns\": [ { \"name\": \"column0\", " +
            "\"type\": { \"typeId\": \"BOOL\" } } ], " +
            "\"rows\": [ { \"items\": [ { \"boolValue\": true } ] } ] }"
        );

        var successPart = new ExecuteQueryResponsePart
            { ResultSetIndex = 0, Status = StatusIds.Types.StatusCode.Success, ResultSet = result };
        successPart.Issues.Add(new IssueMessage { Message = "Some message 1" });

        var failPart = new ExecuteQueryResponsePart { Status = StatusIds.Types.StatusCode.Aborted };
        failPart.Issues.Add(new IssueMessage { Message = "Some message 2" });
        failPart.Issues.Add(new IssueMessage { Message = "Some message 2" });

        var nextFailPart = new ExecuteQueryResponsePart { Status = StatusIds.Types.StatusCode.Aborted };
        nextFailPart.Issues.Add(new IssueMessage { Message = "Some message 3" });

        await using var ydbConnection = await CreateOpenConnectionAsync();
        var reader = await CreateYdbDataReader(new MockAsyncEnumerator<ExecuteQueryResponsePart>(
            new List<ExecuteQueryResponsePart> { successPart, failPart, nextFailPart }), ydbConnection);

        Assert.True(reader.Read());
        Assert.Equal("""
                     Status: Aborted, Issues:
                     [0] Fatal: Some message 1
                     [0] Fatal: Some message 2
                     [0] Fatal: Some message 2
                     [0] Fatal: Some message 3
                     """, Assert.Throws<YdbException>(() => reader.Read()).Message);
        Assert.Equal(ConnectionState.Open, ydbConnection.State);
    }

    [Fact]
    public async Task GetEnumerator_WhenReadMultiSelect_ReadFirstResultSet()
    {
        await using var ydbConnection = await CreateOpenConnectionAsync();
        var ydbCommand = new YdbCommand(ydbConnection)
        {
            CommandText = @"
$new_data = AsList(
    AsStruct(1 AS Key, 'text' AS Value),
    AsStruct(1 AS Key, 'text' AS Value)
);

SELECT Key, Cast(Value AS Text) FROM AS_TABLE($new_data); SELECT 1, 'text';"
        };
        var ydbDataReader = await ydbCommand.ExecuteReaderAsync();

        foreach (var row in ydbDataReader)
        {
            Assert.Equal(1, row.GetInt32(0));
            Assert.Equal("text", row.GetString(1));
        }

        Assert.True(ydbDataReader.NextResult());
        Assert.True(ydbDataReader.Read());
        Assert.Equal(1, ydbDataReader.GetInt32(0));
        Assert.Equal("text"u8.ToArray(), ydbDataReader.GetBytes(1));
        Assert.False(ydbDataReader.Read());

        ydbDataReader = await ydbCommand.ExecuteReaderAsync();
        await foreach (var row in ydbDataReader)
        {
            Assert.Equal(1, row.GetInt32(0));
            Assert.Equal("text", row.GetString(1));
        }

        Assert.True(ydbDataReader.NextResult());
        Assert.True(ydbDataReader.Read());
        Assert.Equal(1, ydbDataReader.GetInt32(0));
        Assert.Equal("text"u8.ToArray(), ydbDataReader.GetBytes(1));
        Assert.False(ydbDataReader.Read());
    }

    [Fact]
    public void GetChars_WhenSelectText_MoveCharsToBuffer()
    {
        using var connection = CreateOpenConnection();
        var ydbDataReader =
            new YdbCommand(connection) { CommandText = "SELECT CAST('abacaba' AS Text)" }.ExecuteReader();
        Assert.True(ydbDataReader.Read());
        var bufferChars = new char[10];
        var checkBuffer = new char[10];

        Assert.Equal(7, ydbDataReader.GetChars(0, 4, null, 0, 6));
        Assert.Equal($"dataOffset must be between 0 and {int.MaxValue}",
            Assert.Throws<IndexOutOfRangeException>(() => ydbDataReader.GetChars(0, -1, null, 0, 6)).Message);
        Assert.Equal($"dataOffset must be between 0 and {int.MaxValue}",
            Assert.Throws<IndexOutOfRangeException>(() =>
                ydbDataReader.GetChars(0, long.MaxValue, null, 0, 6)).Message);

        Assert.Equal("bufferOffset must be between 0 and 10",
            Assert.Throws<IndexOutOfRangeException>(() => ydbDataReader.GetChars(0, 0, bufferChars, -1, 6)).Message);
        Assert.Equal("bufferOffset must be between 0 and 10",
            Assert.Throws<IndexOutOfRangeException>(() => ydbDataReader.GetChars(0, 0, bufferChars, -1, 6)).Message);

        Assert.Equal("length must be between 0 and 10",
            Assert.Throws<IndexOutOfRangeException>(() => ydbDataReader.GetChars(0, 0, bufferChars, 3, -1)).Message);
        Assert.Equal("bufferOffset must be between 0 and 5",
            Assert.Throws<IndexOutOfRangeException>(() => ydbDataReader.GetChars(0, 0, bufferChars, 8, 5)).Message);

        Assert.Equal(6, ydbDataReader.GetChars(0, 0, bufferChars, 4, 6));
        checkBuffer[4] = 'a';
        checkBuffer[5] = 'b';
        checkBuffer[6] = 'a';
        checkBuffer[7] = 'c';
        checkBuffer[8] = 'a';
        checkBuffer[9] = 'b';
        Assert.Equal(checkBuffer, bufferChars);
        bufferChars = new char[10];
        checkBuffer = new char[10];

        Assert.Equal(4, ydbDataReader.GetChars(0, 3, bufferChars, 4, 6));
        checkBuffer[4] = 'c';
        checkBuffer[5] = 'a';
        checkBuffer[6] = 'b';
        checkBuffer[7] = 'a';
        Assert.Equal(checkBuffer, bufferChars);

        Assert.Equal('a', ydbDataReader.GetChar(0));
        Assert.False(ydbDataReader.Read());
    }

    [Fact]
    public void GetBytes_WhenSelectBytes_MoveBytesToBuffer()
    {
        using var connection = CreateOpenConnection();
        var ydbDataReader = new YdbCommand(connection) { CommandText = "SELECT 'abacaba'" }.ExecuteReader();
        Assert.True(ydbDataReader.Read());
        var bufferChars = new byte[10];
        var checkBuffer = new byte[10];

        Assert.Equal(7, ydbDataReader.GetBytes(0, 4, null, 0, 6));
        Assert.Equal($"dataOffset must be between 0 and {int.MaxValue}",
            Assert.Throws<IndexOutOfRangeException>(() => ydbDataReader.GetBytes(0, -1, null, 0, 6)).Message);
        Assert.Equal($"dataOffset must be between 0 and {int.MaxValue}", Assert.Throws<IndexOutOfRangeException>(() =>
            ydbDataReader.GetBytes(0, long.MaxValue, null, 0, 6)).Message);

        Assert.Equal("bufferOffset must be between 0 and 10",
            Assert.Throws<IndexOutOfRangeException>(() => ydbDataReader.GetBytes(0, 0, bufferChars, -1, 6)).Message);
        Assert.Equal("bufferOffset must be between 0 and 10", Assert.Throws<IndexOutOfRangeException>(() =>
            ydbDataReader.GetBytes(0, 0, bufferChars, -1, 6)).Message);

        Assert.Equal("length must be between 0 and 10", Assert.Throws<IndexOutOfRangeException>(() =>
            ydbDataReader.GetBytes(0, 0, bufferChars, 3, -1)).Message);
        Assert.Equal("bufferOffset must be between 0 and 5", Assert.Throws<IndexOutOfRangeException>(() =>
            ydbDataReader.GetBytes(0, 0, bufferChars, 8, 5)).Message);

        Assert.Equal(6, ydbDataReader.GetBytes(0, 0, bufferChars, 4, 6));
        checkBuffer[4] = (byte)'a';
        checkBuffer[5] = (byte)'b';
        checkBuffer[6] = (byte)'a';
        checkBuffer[7] = (byte)'c';
        checkBuffer[8] = (byte)'a';
        checkBuffer[9] = (byte)'b';
        Assert.Equal(checkBuffer, bufferChars);
        bufferChars = new byte[10];
        checkBuffer = new byte[10];

        Assert.Equal(4, ydbDataReader.GetBytes(0, 3, bufferChars, 4, 5));
        checkBuffer[4] = (byte)'c';
        checkBuffer[5] = (byte)'a';
        checkBuffer[6] = (byte)'b';
        checkBuffer[7] = (byte)'a';
        Assert.Equal(checkBuffer, bufferChars);
        Assert.False(ydbDataReader.Read());
    }

    [Fact]
    public async Task ExecuteReaderAsync_WhenSelectManyResultSets_ReturnsCorrectDataAndMetaInfo()
    {
        await using var connection = await CreateOpenConnectionAsync();
        var dbCommand = connection.CreateCommand();
        dbCommand.CommandText = @"
DECLARE $var1 AS Datetime;
DECLARE $var2 AS Timestamp;  
        
SELECT 1 as a, CAST('text' AS Text) as b;

$data = ListReplicate(AsStruct(true AS bool_field, 1.5 AS double_field, 23 AS int_field), 1500);

SELECT bool_field, double_field, int_field  FROM AS_TABLE($data);

SELECT CAST(NULL AS Int8) AS null_field;      
        
$new_data = AsList(
    AsStruct($var1 AS Key, $var2 AS Value),
    AsStruct($var1 AS Key, $var2 AS Value)
);

SELECT Key, Value FROM AS_TABLE($new_data);
";

        var dateTime = new DateTime(2021, 08, 21, 23, 30, 47);
        var timestamp = DateTime.Parse("2029-08-03T06:59:44.8578730Z");

        dbCommand.Parameters.Add(new YdbParameter("$var1", DbType.DateTime, new DateTime(2021, 08, 21, 23, 30, 47)));
        dbCommand.Parameters.Add(new YdbParameter("$var2", DbType.DateTime2,
            DateTime.Parse("2029-08-03T06:59:44.8578730Z")));

        var ydbDataReader = await dbCommand.ExecuteReaderAsync();
        // Read meta info 
        Assert.Equal(2, ydbDataReader.FieldCount);
        Assert.True(ydbDataReader.HasRows);
        Assert.Equal("Int32", ydbDataReader.GetDataTypeName(0));
        Assert.Equal(0, ydbDataReader.GetOrdinal("a"));
        Assert.Equal(1, ydbDataReader.GetOrdinal("b"));
        Assert.Equal(typeof(int), ydbDataReader.GetFieldType(0));
        Assert.Equal(typeof(string), ydbDataReader.GetFieldType(1));
        Assert.Equal("a", ydbDataReader.GetName(0));
        Assert.Equal("b", ydbDataReader.GetName(1));

        // Read 1 result set
        Assert.True(await ydbDataReader.ReadAsync());
        Assert.Equal(1, ydbDataReader.GetInt32(0));
        Assert.Equal("text", ydbDataReader.GetString(1));
        Assert.Equal("Ordinal must be between 0 and 1",
            Assert.Throws<IndexOutOfRangeException>(() => ydbDataReader.GetValue(2)).Message);
        Assert.False(await ydbDataReader.ReadAsync());
        Assert.Equal("No row is available",
            Assert.Throws<InvalidOperationException>(() => ydbDataReader.GetValue(0)).Message);

        Assert.True(ydbDataReader.HasRows);
        // Read 2 result set
        Assert.True(await ydbDataReader.NextResultAsync());
        Assert.Equal("Bool", ydbDataReader.GetDataTypeName(0));
        Assert.Equal("Double", ydbDataReader.GetDataTypeName(1));
        Assert.Equal("Int32", ydbDataReader.GetDataTypeName(2));
        for (var i = 0; i < 1500; i++)
        {
            // Read meta info 
            Assert.Equal(3, ydbDataReader.FieldCount);
            Assert.True(ydbDataReader.HasRows);
            Assert.Equal("int_field", ydbDataReader.GetName(2));

            Assert.True(await ydbDataReader.ReadAsync());

            Assert.Equal(true, ydbDataReader.GetValue("bool_field"));
            Assert.Equal(1.5, ydbDataReader.GetDouble(1));
            Assert.Equal(23, ydbDataReader.GetValue("int_field"));
        }

        Assert.False(await ydbDataReader.ReadAsync());

        // Read 3 result set
        Assert.True(await ydbDataReader.NextResultAsync());
        Assert.Equal("Int8", ydbDataReader.GetDataTypeName(0));
        Assert.Equal("null_field", ydbDataReader.GetName(0));
        Assert.True(await ydbDataReader.ReadAsync());
        Assert.True(ydbDataReader.IsDBNull(0));
        Assert.Equal(DBNull.Value, ydbDataReader.GetValue(0));
        Assert.False(await ydbDataReader.ReadAsync());

        // Read 4 result set
        Assert.True(await ydbDataReader.NextResultAsync());
        Assert.Equal("Datetime", ydbDataReader.GetDataTypeName(0));
        Assert.Equal("Key", ydbDataReader.GetName(0));
        Assert.Equal("Timestamp", ydbDataReader.GetDataTypeName(1));
        Assert.Equal("Value", ydbDataReader.GetName(1));
        Assert.True(await ydbDataReader.ReadAsync());
        Assert.Equal(dateTime, ydbDataReader.GetDateTime(0));
        Assert.Equal(timestamp, ydbDataReader.GetDateTime(1));
        Assert.Equal("Field not found in row: non_existing_column",
            Assert.Throws<IndexOutOfRangeException>(() => ydbDataReader.GetValue("non_existing_column")).Message);
        Assert.True(await ydbDataReader.ReadAsync());
        Assert.Equal(dateTime, ydbDataReader.GetDateTime(0));
        Assert.Equal(timestamp, ydbDataReader.GetDateTime(1));
        Assert.False(await ydbDataReader.ReadAsync());
        Assert.False(await ydbDataReader.NextResultAsync());
        Assert.False(ydbDataReader.IsClosed); // For IsClosed, invoke Close on YdbConnection or YdbDataReader.
    }

    [Theory]
    [InlineData(StatsMode.Basic)]
    [InlineData(StatsMode.Full)]
    [InlineData(StatsMode.Profile)]
    public async Task ExecuteReaderAsync_WhenStatsEnabled_ReturnStatistics(StatsMode statsMode)
    {
        await using var connection = await CreateOpenConnectionAsync();
        await using var command = new YdbCommand("SELECT 1;", connection) { StatsMode = statsMode };
        await using var reader = await command.ExecuteReaderAsync();

        Assert.False(await reader.NextResultAsync());

        Assert.NotNull(reader.QueryStats);
    }

    [Fact]
    public async Task QueryStats_WhenCommandReused_BelongsToEachReader()
    {
        await using var connection = await CreateOpenConnectionAsync();
        await using var command = new YdbCommand("SELECT 1;", connection) { StatsMode = StatsMode.Full };
        await using var first = await command.ExecuteReaderAsync();
        Assert.False(await first.NextResultAsync());
        var statistics = Assert.IsType<YdbQueryStats>(first.QueryStats);
        await first.CloseAsync();

        command.StatsMode = StatsMode.None;
        await using var second = await command.ExecuteReaderAsync();
        Assert.False(await second.NextResultAsync());

        Assert.Null(second.QueryStats);
        Assert.Same(statistics, first.QueryStats);
    }

    [Fact]
    public async Task Metadata_WhenResponseContainsValues_ReturnAllFields()
    {
        await using var connection = await CreateOpenConnectionAsync();
        var snapshot = new VirtualTimestamp { PlanStep = 16, TxId = 17 };
        var responses = new[]
        {
            new ExecuteQueryResponsePart
            {
                Status = StatusIds.Types.StatusCode.Success,
                ResultSet = new ResultSet(),
                SnapshotTimestamp = snapshot,
                ExecStats = new QueryStats
                {
                    QueryPlan = "{}",
                    QueryAst = "()",
                    ProcessCpuTimeUs = 1,
                    TotalDurationUs = 2,
                    TotalCpuTimeUs = 3,
                    Compilation = new CompilationStats { FromCache = true, DurationUs = 4, CpuTimeUs = 5 },
                    QueryPhases =
                    {
                        new QueryPhaseStats
                        {
                            DurationUs = 6,
                            CpuTimeUs = 7,
                            AffectedShards = 8,
                            LiteralPhase = true,
                            TableAccess =
                            {
                                new TableAccessStats
                                {
                                    Name = "/local/table",
                                    PartitionsCount = 9,
                                    Reads = new OperationStats { Rows = 10, Bytes = 11 },
                                    Updates = new OperationStats { Rows = 12, Bytes = 13 },
                                    Deletes = new OperationStats { Rows = 14, Bytes = 15 },
                                    AffectedRows = 16
                                }
                            }
                        }
                    }
                }
            },
            new ExecuteQueryResponsePart
            {
                Status = StatusIds.Types.StatusCode.Success,
                SnapshotTimestamp = new VirtualTimestamp { PlanStep = 23, TxId = 29 }
            },
            new ExecuteQueryResponsePart { Status = StatusIds.Types.StatusCode.Success }
        };
        responses[1].ExecStats = responses[0].ExecStats.Clone();
        responses[1].ExecStats.ProcessCpuTimeUs = 100;
        await using var reader = await YdbDataReader.CreateYdbDataReader(
            new MockAsyncEnumerator<ExecuteQueryResponsePart>(responses), connection, null, 0);

        var stats = Assert.IsType<YdbQueryStats>(reader.QueryStats);
        Assert.Equal("{}", stats.QueryPlan);
        Assert.Equal("()", stats.QueryAst);
        Assert.Equal((ulong)1, stats.ProcessCpuTimeUs);
        Assert.Equal((ulong)2, stats.TotalDurationUs);
        Assert.Equal((ulong)3, stats.TotalCpuTimeUs);
        Assert.True(stats.CompilationStats.FromCache);
        Assert.Equal((ulong)4, stats.CompilationStats.DurationUs);
        Assert.Equal((ulong)5, stats.CompilationStats.CpuTimeUs);
        var phase = Assert.Single(stats.Phases);
        Assert.Equal((ulong)6, phase.DurationUs);
        Assert.Equal((ulong)7, phase.CpuTimeUs);
        Assert.Equal((ulong)8, phase.AffectedShards);
        Assert.True(phase.LiteralPhase);
        var table = Assert.Single(phase.TableAccesses);
        Assert.Equal("/local/table", table.TableName);
        Assert.Equal((ulong)9, table.PartitionsCount);
        Assert.Equal((ulong)10, table.Reads.Rows);
        Assert.Equal((ulong)11, table.Reads.Bytes);
        Assert.Equal((ulong)12, table.Updates.Rows);
        Assert.Equal((ulong)13, table.Updates.Bytes);
        Assert.Equal((ulong)14, table.Deletes.Rows);
        Assert.Equal((ulong)15, table.Deletes.Bytes);
        Assert.Equal((ulong)16, table.AffectedRows);
        Assert.Equal((ulong)16, stats.AffectedRows);
        Assert.Equal(16, reader.RecordsAffected);

        snapshot.PlanStep = 100;
        var timestamp = Assert.IsType<YdbVirtualTimestamp>(reader.SnapshotTimestamp);
        Assert.Equal((ulong)16, timestamp.PlanStep);
        Assert.Equal((ulong)17, timestamp.TxId);
        Assert.False(await reader.NextResultAsync());
        Assert.Same(timestamp, reader.SnapshotTimestamp);
        Assert.Same(stats, reader.QueryStats);
    }

    [Fact]
    public async Task GetOrdinal_WhenNoExactMatch_FallsBackToCaseInsensitiveMatch()
    {
        await using var ydbConnection = await CreateOpenConnectionAsync();
        await using var reader = await new YdbCommand("SELECT 1 AS `a`, 2 AS `A`, 3 AS `value`;", ydbConnection)
            .ExecuteReaderAsync();

        Assert.Equal(0, reader.GetOrdinal("a"));
        Assert.Equal(1, reader.GetOrdinal("A"));
        Assert.Equal(2, reader.GetOrdinal("VALUE"));
        Assert.Equal(2, reader.GetOrdinal("Value"));
        Assert.Throws<IndexOutOfRangeException>(() => reader.GetOrdinal("missing"));
    }

    [Fact]
    public async Task NextResultAsync_WhenStreamFailsWithCloseConnection_ClosesConnection()
    {
        await using var connection = await CreateOpenConnectionAsync();
        var success = new List<ExecuteQueryResponsePart>
        {
            new() { Status = StatusIds.Types.StatusCode.Success, ResultSet = new ResultSet() }
        };
        success.Add(new ExecuteQueryResponsePart
        {
            Status = StatusIds.Types.StatusCode.BadRequest,
            Issues = { new IssueMessage { Message = "query failed" } }
        });
        await using var reader = await YdbDataReader.CreateYdbDataReader(
            new MockAsyncEnumerator<ExecuteQueryResponsePart>(success),
            connection,
            null,
            0,
            behavior: CommandBehavior.CloseConnection);

        var exception = await Assert.ThrowsAsync<YdbException>(() => reader.NextResultAsync());

        Assert.Equal(StatusCode.BadRequest, exception.Code);
        Assert.True(reader.IsClosed);
        Assert.Equal(ConnectionState.Closed, connection.State);
    }

    [Fact]
    public async Task CreateYdbDataReader_WhenCloseFailsAfterReadError_LogsCloseFailureAndRethrowsReadError()
    {
        var logs = new CapturingLoggerFactory();
        await using var connection = new YdbConnection(new YdbConnectionStringBuilder(ConnectionString)
        {
            LoggerFactory = logs
        });
        await connection.OpenAsync();
        // The session field is private; install a session whose first Dispose fails, so closing the
        // connection after the read error throws.
        var sessionField = typeof(YdbConnection).GetField("_session", BindingFlags.NonPublic | BindingFlags.Instance)!;
        ((IDisposable)sessionField.GetValue(connection)!).Dispose();
        sessionField.SetValue(connection, new DisposeFailingSession());

        var stream = new Mock<IServerStream<ExecuteQueryResponsePart>>(MockBehavior.Strict);
        stream.Setup(s => s.MoveNextAsync(It.IsAny<CancellationToken>()))
            .ThrowsAsync(new OperationCanceledException());
        stream.Setup(s => s.Dispose());

        await Assert.ThrowsAsync<OperationCanceledException>(() => YdbDataReader.CreateYdbDataReader(
            stream.Object, connection, null, 0, behavior: CommandBehavior.CloseConnection));

        Assert.Contains(logs.Entries, entry => entry.Level == LogLevel.Warning &&
                                               entry.Error?.Message == "session dispose failed");
    }

    private sealed class DisposeFailingSession : ISession
    {
        private bool _failed;

        public IDriver Driver => null!;

        public bool IsBroken => false;

        public ValueTask<IServerStream<ExecuteQueryResponsePart>> ExecuteQuery(string query,
            Dictionary<string, TypedValue> parameters, GrpcRequestSettings settings, TransactionControl? txControl,
            StatsMode statsMode = StatsMode.None, bool collectAffectedRows = false) =>
            throw new NotSupportedException();

        public void OnNotSuccessStatusCode(StatusCode code)
        {
        }

        public void Dispose()
        {
            if (_failed)
            {
                return;
            }

            _failed = true;
            throw new InvalidOperationException("session dispose failed");
        }
    }

    [Fact]
    public async Task NextResultAsync_WhenStreamFailsWithoutCloseConnection_LeavesConnectionOpen()
    {
        await using var connection = await CreateOpenConnectionAsync();
        var success = new List<ExecuteQueryResponsePart>
        {
            new() { Status = StatusIds.Types.StatusCode.Success, ResultSet = new ResultSet() }
        };
        success.Add(new ExecuteQueryResponsePart { Status = StatusIds.Types.StatusCode.BadRequest });
        await using var reader = await YdbDataReader.CreateYdbDataReader(
            new MockAsyncEnumerator<ExecuteQueryResponsePart>(success), connection, null, 0);

        await Assert.ThrowsAsync<YdbException>(() => reader.NextResultAsync());

        Assert.Equal(ConnectionState.Open, connection.State);
    }

    [Fact]
    public async Task NextResultAsync_WhenStreamIsCancelledWithCloseConnection_ClosesConnection()
    {
        await using var connection = await CreateOpenConnectionAsync();
        var stream = new Mock<IServerStream<ExecuteQueryResponsePart>>(MockBehavior.Strict);
        stream.SetupSequence(s => s.MoveNextAsync(It.IsAny<CancellationToken>()))
            .ReturnsAsync(true)
            .ThrowsAsync(new OperationCanceledException());
        stream.SetupSequence(s => s.Current)
            .Returns(new ExecuteQueryResponsePart
            {
                Status = StatusIds.Types.StatusCode.Success,
                ResultSet = new ResultSet()
            });
        stream.Setup(s => s.Dispose());

        await using var reader = await YdbDataReader.CreateYdbDataReader(
            stream.Object, connection, null, 0, behavior: CommandBehavior.CloseConnection);

        await Assert.ThrowsAsync<OperationCanceledException>(() => reader.NextResultAsync());

        Assert.True(reader.IsClosed);
        Assert.Equal(ConnectionState.Closed, connection.State);
    }

    [Fact]
    public async Task RecordsAffected_WhenStatsAreMissingOrTooLarge_ReturnsMinusOne()
    {
        await using var connection = await CreateOpenConnectionAsync();
        await using var withoutStats = await YdbDataReader.CreateYdbDataReader(
            new MockAsyncEnumerator<ExecuteQueryResponsePart>([
                new ExecuteQueryResponsePart
                    { Status = StatusIds.Types.StatusCode.Success, ResultSet = new ResultSet() }
            ]),
            connection,
            null,
            0);

        Assert.Equal(-1, withoutStats.RecordsAffected);

        var tooLargeStats = new QueryStats
        {
            QueryPhases =
            {
                new QueryPhaseStats
                {
                    TableAccess = { new TableAccessStats { AffectedRows = ulong.MaxValue } }
                }
            }
        };
        await using var withTooLargeStats = await YdbDataReader.CreateYdbDataReader(
            new MockAsyncEnumerator<ExecuteQueryResponsePart>([
                new ExecuteQueryResponsePart
                {
                    Status = StatusIds.Types.StatusCode.Success,
                    ResultSet = new ResultSet(),
                    ExecStats = tooLargeStats
                }
            ]),
            connection,
            null,
            0);

        Assert.Equal(-1, withTooLargeStats.RecordsAffected);
    }

    [Fact]
    public async Task RecordsAffected_WhenTableCountsOverflowUlong_ReturnsMinusOne()
    {
        await using var connection = await CreateOpenConnectionAsync();
        var overflowingStats = new QueryStats
        {
            QueryPhases =
            {
                new QueryPhaseStats
                {
                    TableAccess =
                    {
                        new TableAccessStats { AffectedRows = ulong.MaxValue },
                        new TableAccessStats { AffectedRows = 1 }
                    }
                }
            }
        };
        await using var reader = await YdbDataReader.CreateYdbDataReader(
            new MockAsyncEnumerator<ExecuteQueryResponsePart>([
                new ExecuteQueryResponsePart
                {
                    Status = StatusIds.Types.StatusCode.Success,
                    ResultSet = new ResultSet(),
                    ExecStats = overflowingStats
                }
            ]),
            connection,
            null,
            0);

        Assert.Equal(-1, reader.RecordsAffected);
    }

    [Fact]
    public void AffectedRows_WhenMultipleTablesAreReported_SumsOnlyReportedTables()
    {
        var stats = new YdbQueryStats(new QueryStats
        {
            QueryPhases =
            {
                new QueryPhaseStats
                {
                    TableAccess =
                    {
                        new TableAccessStats { AffectedRows = 2 },
                        new TableAccessStats()
                    }
                },
                new QueryPhaseStats
                {
                    TableAccess = { new TableAccessStats { AffectedRows = 3 } }
                }
            }
        });

        Assert.Equal((ulong)2, stats.Phases[0].TableAccesses[0].AffectedRows);
        Assert.Null(stats.Phases[0].TableAccesses[1].AffectedRows);
        Assert.Equal((ulong)5, stats.AffectedRows);
    }

    [Fact]
    public async Task GetColumnSchema_WhenSelectColumns_ReturnYdbColumns()
    {
        await using var ydbConnection = await CreateOpenConnectionAsync();
        await using var reader = await new YdbCommand(
            "SELECT 1 AS a, Nothing(Int32?) AS b, Decimal('1.5', 22, 9) AS c;", ydbConnection).ExecuteReaderAsync();

        var columns = reader.GetColumnSchema();
        Assert.Equal(YdbDbType.Int32, columns[0].YdbDbType);
        Assert.False(columns[0].AllowDBNull);
        Assert.Equal(YdbDbType.Int32, columns[1].YdbDbType);
        Assert.True(columns[1].AllowDBNull);
        Assert.Equal(YdbDbType.Decimal, columns[2].YdbDbType);
        Assert.Equal(22, columns[2].NumericPrecision);
        Assert.Equal(9, columns[2].NumericScale);

        var row = reader.GetSchemaTable()!.Rows[2];
        Assert.Equal("c", row["ColumnName"]);
        Assert.Equal(typeof(decimal), row["DataType"]);
        Assert.Equal(22, row["NumericPrecision"]);
        Assert.Equal((int)YdbDbType.Decimal, row["ProviderType"]);
    }

    private static async Task<YdbDataReader> CreateYdbDataReader(
        MockAsyncEnumerator<ExecuteQueryResponsePart> enumerator,
        YdbConnection ydbConnection
    ) => await YdbDataReader.CreateYdbDataReader(enumerator, ydbConnection, null, 0, CancellationToken.None);

    private static MockAsyncEnumerator<ExecuteQueryResponsePart> EnumeratorSuccess(int size = 1,
        bool longFirstResultSet = false)
    {
        var result = ResultSet.Parser.ParseJson(
            "{ \"columns\": [ { \"name\": \"column0\", " +
            "\"type\": { \"typeId\": \"BOOL\" } } ], " +
            "\"rows\": [ { \"items\": [ { \"boolValue\": true } ] } ] }"
        );

        var list = new List<ExecuteQueryResponsePart>();

        if (longFirstResultSet)
        {
            list.Add(new ExecuteQueryResponsePart
                { ResultSetIndex = 0, Status = StatusIds.Types.StatusCode.Success, ResultSet = result });
        }

        for (var i = 0; i < size; i++)
        {
            list.Add(new ExecuteQueryResponsePart
                { ResultSetIndex = i, Status = StatusIds.Types.StatusCode.Success, ResultSet = result });
        }

        return new MockAsyncEnumerator<ExecuteQueryResponsePart>(list);
    }

    private static MockAsyncEnumerator<ExecuteQueryResponsePart> SingleEnumeratorFailed =>
        new(new List<ExecuteQueryResponsePart> { new() { Status = StatusIds.Types.StatusCode.BadSession } });
}
