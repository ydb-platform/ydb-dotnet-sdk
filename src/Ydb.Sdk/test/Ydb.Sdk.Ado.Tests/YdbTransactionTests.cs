using System.Data;
using Moq;
using Xunit;
using Ydb.Query;
using Ydb.Query.V1;
using Ydb.Sdk.Ado.Session;
using Ydb.Sdk.Ado.Tests.Utils;
using TransactionAbortedException = System.Transactions.TransactionAbortedException;
using TransactionScope = System.Transactions.TransactionScope;
using TransactionScopeAsyncFlowOption = System.Transactions.TransactionScopeAsyncFlowOption;

namespace Ydb.Sdk.Ado.Tests;

public class YdbTransactionTests : TestBase
{
    private static readonly TemporaryTables<YdbTransactionTests> Tables = new();

    [Fact]
    public async Task Savepoints_WhenNotSupported_EveryMethodThrowsNotSupportedException()
    {
        await using var connection = await CreateOpenConnectionAsync();
        await using var transaction = connection.BeginTransaction();

        Assert.False(transaction.SupportsSavepoints);
        Assert.Throws<NotSupportedException>(() => transaction.Save("sp"));
        Assert.Throws<NotSupportedException>(() => transaction.Rollback("sp"));
        Assert.Throws<NotSupportedException>(() => transaction.Release("sp"));
        await Assert.ThrowsAsync<NotSupportedException>(() => transaction.SaveAsync("sp"));
        await Assert.ThrowsAsync<NotSupportedException>(() => transaction.RollbackAsync("sp"));
        await Assert.ThrowsAsync<NotSupportedException>(() => transaction.ReleaseAsync("sp"));
    }

    [Fact]
    public void Rollback_WhenUpsertThenRollback_ReturnPrevRow()
    {
        using var connection = CreateOpenConnection();

        var ydbTransaction = connection.BeginTransaction();
        var ydbCommand = connection.CreateCommand();
        ydbCommand.Transaction = ydbTransaction;

        ydbCommand.CommandText = $"""
                                  UPSERT INTO {Tables.Seasons} (series_id, season_id, first_aired) 
                                  VALUES (@series_id, @season_id, @air_date);
                                  """;
        ydbCommand.Parameters.Add(new YdbParameter
            { ParameterName = "$series_id", DbType = DbType.UInt64, Value = 1U });
        ydbCommand.Parameters.Add(new YdbParameter
            { ParameterName = "$season_id", DbType = DbType.UInt64, Value = 3U });
        ydbCommand.Parameters.Add(new YdbParameter
            { ParameterName = "$air_date", DbType = DbType.Date, Value = new DateTime(2022, 2, 24) });
        ydbCommand.ExecuteNonQuery();

        ydbTransaction.Rollback();

        ydbCommand.CommandText = $"SELECT first_aired FROM {Tables.Seasons} WHERE series_id = 1 AND season_id = 3";
        Assert.Equal(new DateTime(2008, 11, 21), ydbCommand.ExecuteScalar());
    }

    [Fact]
    public void Commit_WhenUpdateWithYdbDataReader_ReturnUpdatedRow()
    {
        using var connection = CreateOpenConnection();
        var ydbTransaction = connection.BeginTransaction();
        var ydbCommand = new YdbCommand(connection)
        {
            CommandText = $"""
                           UPDATE {Tables.Episodes} SET title="test Episode 2"
                           WHERE series_id = 2 AND season_id = 5 AND episode_id = 1;
                           """
        };
        var executeReaderAsync = ydbCommand.ExecuteReader();
        executeReaderAsync.Close();
        ydbTransaction.Commit();
        Assert.Equal("test Episode 2", new YdbCommand(connection)
        {
            CommandText = $"""
                           SELECT title FROM {Tables.Episodes}
                           WHERE series_id = 2 AND season_id = 5 AND episode_id = 1;
                           """
        }.ExecuteScalar());
    }

    // Strict isolation requires table_service_config.enable_strict_serializable_isolation=true,
    // not YDB_FEATURE_FLAGS. Re-enable these tests when the CI server enables it.
    /*
    [Fact]
    public async Task Commit_WhenStrictSerializableRw_ReturnUpdatedRow()
    {
        await using var connection = await CreateOpenConnectionAsync();
        await using var ydbTransaction = connection.BeginTransaction(TransactionMode.StrictSerializableRw);

        var ydbCommand = new YdbCommand(connection)
        {
            CommandText = $"""
                           UPDATE {Tables.Episodes} SET title="test Episode 2"
                           WHERE series_id = 2 AND season_id = 5 AND episode_id = 1;
                           """
        };
        await using (var reader = await ydbCommand.ExecuteReaderAsync())
        {
            Assert.False(await reader.NextResultAsync());
        }

        await ydbTransaction.CommitAsync();

        Assert.Equal("test Episode 2", await new YdbCommand(connection)
        {
            CommandText = $"""
                           SELECT title FROM {Tables.Episodes}
                           WHERE series_id = 2 AND season_id = 5 AND episode_id = 1;
                           """
        }.ExecuteScalarAsync());
    }

    [Fact]
    public async Task Commit_WhenUpsertThenSelect_ReturnsCommitTimestamp()
    {
        await using var connection = await CreateOpenConnectionAsync();
        await using var transaction = connection.BeginTransaction(TransactionMode.StrictSerializableRw);
        await new YdbCommand(connection)
        {
            CommandText = $"""
                           UPSERT INTO {Tables.Episodes} (series_id, season_id, episode_id, title, air_date)
                           VALUES (2, 5, 111, "Commit timestamp", Date("2024-01-01"));
                           """
        }.ExecuteNonQueryAsync();
        await using var command = new YdbCommand("SELECT 1", connection);

        Assert.Equal(1, await command.ExecuteScalarAsync());
        await transaction.CommitAsync();

        Assert.NotNull(transaction.CommitTimestamp);
    }

    [Fact]
    public async Task AutoCommit_WhenUpsertThenSelect_ReturnsCommitTimestamp()
    {
        await using var connection = await CreateOpenConnectionAsync();
        await using var transaction = connection.BeginTransaction(TransactionMode.StrictSerializableRw);
        await new YdbCommand(connection)
        {
            CommandText = $"""
                           UPSERT INTO {Tables.Episodes} (series_id, season_id, episode_id, title, air_date)
                           VALUES (2, 5, 112, "AutoCommit timestamp", Date("2024-01-01"));
                           """
        }.ExecuteNonQueryAsync();
        connection.EnableAutoCommit();
        await using var command = new YdbCommand("SELECT 1", connection);

        Assert.Equal(1, await command.ExecuteScalarAsync());

        Assert.NotNull(transaction.CommitTimestamp);
    }
    */

    [Fact]
    public void Commit_WhenMakeTwoUpsertOperation_ReturnUpdatedTables()
    {
        using var connection = CreateOpenConnection();

        var ydbTransaction = connection.BeginTransaction(IsolationLevel.Serializable);
        var ydbCommand = connection.CreateCommand();

        ydbCommand.CommandText = $"""
                                  INSERT INTO {Tables.Seasons} (series_id, season_id, title, first_aired, last_aired) 
                                  VALUES (2, 6, "Season6", Date("2006-02-03"), Date("2006-03-03"));
                                  """;
        ydbCommand.ExecuteNonQuery();
        ydbCommand.CommandText = $"""
                                  INSERT INTO {Tables.Episodes} (series_id, season_id, episode_id, title, air_date)
                                  VALUES (2, 6, 1, "Yesterday's Jam", Date("2006-02-03"))
                                  """;
        ydbCommand.ExecuteNonQuery();
        ydbTransaction.Commit();

        ydbTransaction = connection.BeginTransaction(TransactionMode.SnapshotRo);
        ydbCommand.Transaction = ydbTransaction;
        ydbCommand.CommandText = $"SELECT title FROM {Tables.Seasons} WHERE series_id = 2 AND season_id = 6";
        var dbDataReader = ydbCommand.ExecuteReader();

        Assert.True(dbDataReader.Read());
        Assert.Equal("Season6", dbDataReader.GetString(0));
        Assert.False(dbDataReader.Read());

        ydbCommand.CommandText =
            $"SELECT title FROM {Tables.Episodes} WHERE series_id = 2 AND season_id = 6 AND episode_id = 1";
        dbDataReader = ydbCommand.ExecuteReader();

        Assert.True(dbDataReader.Read());
        Assert.Equal("Yesterday's Jam", dbDataReader.GetString(0));
        Assert.False(dbDataReader.Read());

        ydbTransaction.Commit();
    }

    [Fact]
    public void Commit_WhenEmptyYdbCommand_DoNothing()
    {
        using var connection = CreateOpenConnection();

        var ydbTransaction = connection.BeginTransaction();
        var ydbCommand = connection.CreateCommand();
        ydbCommand.Transaction = ydbTransaction;
        ydbTransaction.Commit(); // Do nothing

        // Out transaction executing
        ydbCommand.CommandText = $"SELECT first_aired FROM {Tables.Seasons} WHERE series_id = 1 AND season_id = 3";
        Assert.Equal(new DateTime(2008, 11, 21), ydbCommand.ExecuteScalar());
    }

    [Fact]
    public void CommitAndRollback_WhenDoubleCommit_ThrowException()
    {
        using var connection = CreateOpenConnection();

        var ydbTransaction = connection.BeginTransaction();

        ydbTransaction.Commit(); // Do nothing
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbTransaction.Commit()).Message);
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbTransaction.Rollback()).Message);

        ydbTransaction = connection.BeginTransaction();
        var ydbCommand = connection.CreateCommand();
        ydbCommand.CommandText = "SELECT 1";
        Assert.Equal(1, ydbCommand.ExecuteScalar());
        ydbTransaction.Commit();
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbTransaction.Commit()).Message);
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbTransaction.Rollback()).Message);
    }

    [Fact]
    public void BeginTransaction_WhenYdbDataReaderIsClosed_ThrowExceptionTransactionIsBroken()
    {
        using var connection = CreateOpenConnection();

        using var ydbTransaction = connection.BeginTransaction();
        var ydbCommand = connection.CreateCommand();
        ydbCommand.CommandText = "SELECT 1; SELECT 2; SELECT 3";
        var dbDataReader = ydbCommand.ExecuteReader();
        dbDataReader.Read();
        Assert.Equal("YdbDataReader was closed during transaction execution. Transaction is broken!",
            Assert.Throws<YdbException>(() => dbDataReader.Close()).Message);
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbTransaction.Commit()).Message);
        ydbTransaction.Rollback();
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbTransaction.Commit()).Message);
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbTransaction.Rollback()).Message);
    }

    [Fact]
    public async Task BeginTransaction_WhenTxIdIsReceivedThenYdbDataReaderIsClosed_SuccessCommit()
    {
        await using var connection = await CreateOpenConnectionAsync();

        var tx = connection.BeginTransaction();
        var ydbCommand1 = connection.CreateCommand();
        ydbCommand1.CommandText = "SELECT 1";
        Assert.Equal(1, await ydbCommand1.ExecuteScalarAsync());
        var ydbCommand2 = connection.CreateCommand();
        ydbCommand2.CommandText = "SELECT 1; SELECT 2; SELECT 3";
        var dbDataReader = await ydbCommand2.ExecuteReaderAsync();
        await dbDataReader.NextResultAsync();
        var exception = await Assert.ThrowsAsync<YdbException>(() => dbDataReader.CloseAsync());
        Assert.Equal(StatusCode.StreamCancelled, exception.Code);
        Assert.Equal("YdbDataReader was closed during transaction execution. Transaction is broken!",
            exception.Message);
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            (await Assert.ThrowsAsync<InvalidOperationException>(() => tx.CommitAsync())).Message);
        await tx.RollbackAsync(); // do nothing transaction
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            (await Assert.ThrowsAsync<InvalidOperationException>(() => tx.CommitAsync())).Message);
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            (await Assert.ThrowsAsync<InvalidOperationException>(() => tx.RollbackAsync())).Message);
    }

    [Fact]
    public void CommitAndRollback_WhenStreamIsOpened_ThrowException()
    {
        using var connection = CreateOpenConnection();

        var ydbTransaction = connection.BeginTransaction();
        var ydbCommand = connection.CreateCommand();

        ydbCommand.CommandText = "SELECT 1; SELECT 2; SELECT 3";
        var dbDataReader = ydbCommand.ExecuteReader(); // Open stream

        Assert.Equal("A command is already in progress: SELECT 1; SELECT 2; SELECT 3",
            Assert.Throws<YdbOperationInProgressException>(() => ydbTransaction.Commit()).Message);
        Assert.Equal("A command is already in progress: SELECT 1; SELECT 2; SELECT 3",
            Assert.Throws<YdbOperationInProgressException>(() => ydbTransaction.Rollback()).Message);

        Assert.True(dbDataReader.NextResult());
        Assert.True(dbDataReader.NextResult());
        Assert.False(dbDataReader.NextResult());

        dbDataReader.Close(); // Close stream
        ydbTransaction.Commit();
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbTransaction.Rollback()).Message);
    }

    [Fact]
    public void CommitAndRollback_WhenConnectionIsClosed_ThrowException()
    {
        using var connection = CreateOpenConnection();

        var ydbTransaction = connection.BeginTransaction();
        var ydbCommand = connection.CreateCommand();
        ydbCommand.Transaction = ydbTransaction;

        ydbCommand.CommandText = "SELECT true;";
        Assert.Equal(true, ydbCommand.ExecuteScalar());

        connection.Close();
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbTransaction.Commit()).Message);
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbTransaction.Rollback()).Message);
    }

    [Fact]
    public void CommitAndRollback_WhenConnectionIsClosedAndTxDoesNotStarted_ThrowException()
    {
        using var connection = CreateOpenConnection();

        var ydbTransaction = connection.BeginTransaction();
        connection.Close();

        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbTransaction.Commit()).Message);
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbTransaction.Rollback()).Message);
    }

    [Fact]
    public void CommitAndRollback_WhenTransactionIsFailed_ThrowException()
    {
        using var connection = CreateOpenConnection();

        var ydbCommand = connection.CreateCommand();
        ydbCommand.Transaction = connection.BeginTransaction();
        ydbCommand.Transaction.Failed = true;
        ydbCommand.Transaction.TxId = "no_tx";

        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbCommand.Transaction.Commit()).Message);

        ydbCommand.Transaction.Rollback(); // Make completed
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbCommand.Transaction.Commit()).Message);
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            Assert.Throws<InvalidOperationException>(() => ydbCommand.Transaction.Rollback()).Message);
    }

    [Fact]
    public async Task EnableAutoCommit_WhenExecuteNonQuery_CommitsOnServer_AndCommitIsNoOp()
    {
        await using var connection = await CreateOpenConnectionAsync();
        await using var transaction = connection.BeginTransaction();
        connection.EnableAutoCommit();

        var command = connection.CreateCommand();
        command.CommandText = $"""
                               UPSERT INTO {Tables.Episodes} (series_id, season_id, episode_id, title, air_date)
                               VALUES (2, 5, 100, "AutoCommit Episode", Date("2024-01-15"));
                               """;
        await command.ExecuteNonQueryAsync();

        await using (var other = await CreateOpenConnectionAsync())
        {
            Assert.Equal("AutoCommit Episode", await new YdbCommand(other)
            {
                CommandText = $"""
                               SELECT title FROM {Tables.Episodes}
                               WHERE series_id = 2 AND season_id = 5 AND episode_id = 100
                               """
            }.ExecuteScalarAsync());
        }

        await transaction.CommitAsync(); // no-op after commit_tx
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            (await Assert.ThrowsAsync<InvalidOperationException>(() => transaction.CommitAsync())).Message);
    }

    [Fact]
    public async Task EnableAutoCommit_WhenExecuteScalar_CommitsOnServer_AndRollbackThrows()
    {
        await using var connection = await CreateOpenConnectionAsync();
        await using var transaction = connection.BeginTransaction();
        connection.EnableAutoCommit();

        var command = connection.CreateCommand();
        command.CommandText = $"""
                               UPSERT INTO {Tables.Episodes} (series_id, season_id, episode_id, title, air_date)
                               VALUES (2, 5, 101, "Scalar AutoCommit", Date("2024-02-01"));
                               SELECT title FROM {Tables.Episodes}
                               WHERE series_id = 2 AND season_id = 5 AND episode_id = 101;
                               """;
        Assert.Equal("Scalar AutoCommit", await command.ExecuteScalarAsync());

        await using (var other = await CreateOpenConnectionAsync())
        {
            Assert.Equal("Scalar AutoCommit", await new YdbCommand(other)
            {
                CommandText = $"""
                               SELECT title FROM {Tables.Episodes}
                               WHERE series_id = 2 AND season_id = 5 AND episode_id = 101
                               """
            }.ExecuteScalarAsync());
        }

        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            (await Assert.ThrowsAsync<InvalidOperationException>(() => transaction.RollbackAsync())).Message);
    }

    [Fact]
    public async Task EnableAutoCommit_OnlyOnLastStatement_CommitsWholeInteractiveTx()
    {
        await using var connection = await CreateOpenConnectionAsync();

        await using var transaction = connection.BeginTransaction();
        var command = connection.CreateCommand();

        command.CommandText = $"""
                               UPSERT INTO {Tables.Episodes} (series_id, season_id, episode_id, title, air_date)
                               VALUES (2, 5, 104, "First", Date("2024-05-01"));
                               """;
        await command.ExecuteNonQueryAsync();

        await using (var other = await CreateOpenConnectionAsync())
        {
            Assert.Null(await new YdbCommand(other)
            {
                CommandText = $"""
                               SELECT title FROM {Tables.Episodes}
                               WHERE series_id = 2 AND season_id = 5 AND episode_id = 104
                               """
            }.ExecuteScalarAsync());
        }

        connection.EnableAutoCommit();
        command.CommandText = $"""
                               UPSERT INTO {Tables.Episodes} (series_id, season_id, episode_id, title, air_date)
                               VALUES (2, 5, 105, "Last", Date("2024-05-02"));
                               """;
        await command.ExecuteNonQueryAsync();

        await using (var other = await CreateOpenConnectionAsync())
        {
            Assert.Equal("First", await new YdbCommand(other)
            {
                CommandText = $"""
                               SELECT title FROM {Tables.Episodes}
                               WHERE series_id = 2 AND season_id = 5 AND episode_id = 104
                               """
            }.ExecuteScalarAsync());
            Assert.Equal("Last", await new YdbCommand(other)
            {
                CommandText = $"""
                               SELECT title FROM {Tables.Episodes}
                               WHERE series_id = 2 AND season_id = 5 AND episode_id = 105
                               """
            }.ExecuteScalarAsync());
        }

        await transaction.CommitAsync(); // no-op
    }

    [Fact]
    public async Task ExecuteInTransaction_EnableAutoCommit_WithoutFollowingExecute_ThenCommit_Works()
    {
        await using var dataSource = new YdbDataSource(ConnectionString + ";PoolName=YdbTransactionTests.AutoCommit");
        const int episodeId = 109;

        await dataSource.ExecuteInTransactionAsync(async connection =>
        {
            await new YdbCommand(connection)
            {
                CommandText = $"""
                               UPSERT INTO {Tables.Episodes} (series_id, season_id, episode_id, title, air_date)
                               VALUES (2, 5, {episodeId}, "No Follow-Up Execute", Date("2024-09-01"));
                               """
            }.ExecuteNonQueryAsync();

            connection.EnableAutoCommit();
            // No further Execute* — Commit from ExecuteInTransaction must still commit the tx.
        });

        await using var verify = await CreateOpenConnectionAsync();
        Assert.Equal("No Follow-Up Execute", await new YdbCommand(verify)
        {
            CommandText = $"""
                           SELECT title FROM {Tables.Episodes}
                           WHERE series_id = 2 AND season_id = 5 AND episode_id = {episodeId}
                           """
        }.ExecuteScalarAsync());
    }

    [Fact]
    public async Task EnableAutoCommit_AfterStatement_WithoutFollowingExecute_ThenRollback_DiscardsChanges()
    {
        await using var connection = await CreateOpenConnectionAsync();
        await using var transaction = connection.BeginTransaction();

        await new YdbCommand(connection)
        {
            CommandText = $"""
                           UPSERT INTO {Tables.Episodes} (series_id, season_id, episode_id, title, air_date)
                           VALUES (2, 5, 110, "Rollback After Enable", Date("2024-09-02"));
                           """
        }.ExecuteNonQueryAsync();

        connection.EnableAutoCommit();
        await transaction.RollbackAsync();

        await using var verify = await CreateOpenConnectionAsync();
        Assert.Null(await new YdbCommand(verify)
        {
            CommandText = $"""
                           SELECT title FROM {Tables.Episodes}
                           WHERE series_id = 2 AND season_id = 5 AND episode_id = 110
                           """
        }.ExecuteScalarAsync());
    }

    [Fact]
    public async Task EnableAutoCommit_WithoutExecute_ThenRollback_Succeeds()
    {
        await using var connection = await CreateOpenConnectionAsync();
        await using var transaction = connection.BeginTransaction();
        connection.EnableAutoCommit();

        await transaction.RollbackAsync();

        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            (await Assert.ThrowsAsync<InvalidOperationException>(() => transaction.RollbackAsync())).Message);
    }

    [Fact]
    public async Task EnableAutoCommit_WhenReaderClosedEarly_MarksTransactionFailed()
    {
        await using var connection = await CreateOpenConnectionAsync();
        await using var transaction = connection.BeginTransaction();
        connection.EnableAutoCommit();

        var command = connection.CreateCommand();
        command.CommandText = "SELECT 1; SELECT 2; SELECT 3";

        var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        Assert.Equal("YdbDataReader was closed during transaction execution. Transaction is broken!",
            (await Assert.ThrowsAsync<YdbException>(() => reader.CloseAsync())).Message);

        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            (await Assert.ThrowsAsync<InvalidOperationException>(() => transaction.CommitAsync())).Message);

        await transaction.RollbackAsync(); // no-op for failed tx
    }

    [Fact]
    public async Task ExecuteInTransaction_WithEnableAutoCommit_SingleStatement_Works()
    {
        await using var dataSource = new YdbDataSource(ConnectionString + ";PoolName=YdbTransactionTests.AutoCommit");
        const int episodeId = 106;

        await dataSource.ExecuteInTransactionAsync(async connection =>
        {
            connection.EnableAutoCommit();
            await new YdbCommand(connection)
            {
                CommandText = $"""
                               UPSERT INTO {Tables.Episodes} (series_id, season_id, episode_id, title, air_date)
                               VALUES (2, 5, {episodeId}, "EIT AutoCommit", Date("2024-06-01"));
                               """
            }.ExecuteNonQueryAsync();
        });

        await using var verify = await CreateOpenConnectionAsync();
        Assert.Equal("EIT AutoCommit", await new YdbCommand(verify)
        {
            CommandText = $"""
                           SELECT title FROM {Tables.Episodes}
                           WHERE series_id = 2 AND season_id = 5 AND episode_id = {episodeId}
                           """
        }.ExecuteScalarAsync());
    }

    [Fact]
    public async Task ExecuteInTransaction_WithoutAutoCommit_MultiStatement_StillWorks()
    {
        await using var dataSource = new YdbDataSource(ConnectionString + ";PoolName=YdbTransactionTests.AutoCommit");
        const int episodeId = 107;

        await dataSource.ExecuteInTransactionAsync(async connection =>
        {
            await new YdbCommand(connection)
            {
                CommandText = $"""
                               UPSERT INTO {Tables.Episodes} (series_id, season_id, episode_id, title, air_date)
                               VALUES (2, 5, {episodeId}, "Multi", Date("2024-07-01"));
                               """
            }.ExecuteNonQueryAsync();

            await new YdbCommand(connection)
            {
                CommandText = $"""
                               UPDATE {Tables.Episodes} SET title = "MultiUpdated"
                               WHERE series_id = 2 AND season_id = 5 AND episode_id = {episodeId};
                               """
            }.ExecuteNonQueryAsync();
        });

        await using var verify = await CreateOpenConnectionAsync();
        Assert.Equal("MultiUpdated", await new YdbCommand(verify)
        {
            CommandText = $"""
                           SELECT title FROM {Tables.Episodes}
                           WHERE series_id = 2 AND season_id = 5 AND episode_id = {episodeId}
                           """
        }.ExecuteScalarAsync());
    }

    [Fact]
    public async Task ExecuteInTransaction_WithEnableAutoCommit_OnLastStatement_Works()
    {
        await using var dataSource = new YdbDataSource(ConnectionString + ";PoolName=YdbTransactionTests.AutoCommit");
        const int episodeId = 108;

        await dataSource.ExecuteInTransactionAsync(async connection =>
        {
            await new YdbCommand(connection)
            {
                CommandText = $"""
                               UPSERT INTO {Tables.Episodes} (series_id, season_id, episode_id, title, air_date)
                               VALUES (2, 5, {episodeId}, "Step1", Date("2024-08-01"));
                               """
            }.ExecuteNonQueryAsync();

            connection.EnableAutoCommit();
            await new YdbCommand(connection)
            {
                CommandText = $"""
                               UPDATE {Tables.Episodes} SET title = "Step2"
                               WHERE series_id = 2 AND season_id = 5 AND episode_id = {episodeId};
                               """
            }.ExecuteNonQueryAsync();
        });

        await using var verify = await CreateOpenConnectionAsync();
        Assert.Equal("Step2", await new YdbCommand(verify)
        {
            CommandText = $"""
                           SELECT title FROM {Tables.Episodes}
                           WHERE series_id = 2 AND season_id = 5 AND episode_id = {episodeId}
                           """
        }.ExecuteScalarAsync());
    }

    [Fact]
    public async Task EnableAutoCommit_WhenQueryFails_TransactionFailed_CommitThrows()
    {
        await using var connection = await CreateOpenConnectionAsync();
        await using var transaction = connection.BeginTransaction();
        connection.EnableAutoCommit();

        var command = connection.CreateCommand();
        command.CommandText = "SELECT * FROM table_that_does_not_exist_autocommit";

        await Assert.ThrowsAsync<YdbException>(() => command.ExecuteNonQueryAsync());
        Assert.Equal("This YdbTransaction has completed; it is no longer usable",
            (await Assert.ThrowsAsync<InvalidOperationException>(() => transaction.CommitAsync())).Message);
        await transaction.RollbackAsync(); // no-op for failed tx
    }

    [Fact]
    public async Task Commit_WhenSuccess_SetsCommitTimestamp()
    {
        var driver = new Mock<IDriver>();
        driver.Setup(d => d.UnaryCall(
                QueryService.CommitTransactionMethod,
                It.Is<CommitTransactionRequest>(request => request.TxId == "txId"),
                It.IsAny<GrpcRequestSettings>()))
            .ReturnsAsync(new CommitTransactionResponse
            {
                Status = StatusIds.Types.StatusCode.Success,
                CommitTimestamp = new VirtualTimestamp { PlanStep = 7, TxId = 11 }
            });
        var settings = new YdbConnectionStringBuilder { LoggerFactory = TestUtils.LoggerFactory };
        var factory = new PoolingSessionFactory(driver.Object, settings);
        await using var source = new PoolingSessionSource<PoolingSession>(factory, settings);
        await using var connection = await CreateOpenConnectionAsync();
        await using var transaction = new YdbTransaction(connection, TransactionMode.SerializableRw,
            factory.NewSession(source)) { TxId = "txId" };

        await transaction.CommitAsync();

        var timestamp = Assert.IsType<YdbVirtualTimestamp>(transaction.CommitTimestamp);
        Assert.Equal((ulong)7, timestamp.PlanStep);
        Assert.Equal((ulong)11, timestamp.TxId);
    }

    [Fact]
    public async Task CommitTimestamp_WhenReceived_KeepsFirstValue()
    {
        await using var connection = await CreateOpenConnectionAsync();
        await using var transaction = connection.BeginTransaction(TransactionMode.StrictSerializableRw);
        connection.EnableAutoCommit();
        await using var reader = await YdbDataReader.CreateYdbDataReader(
            new MockAsyncEnumerator<ExecuteQueryResponsePart>(
            [
                new ExecuteQueryResponsePart
                {
                    Status = StatusIds.Types.StatusCode.Success,
                    CommitTimestamp = new VirtualTimestamp { PlanStep = 13, TxId = 17 }
                },
                new ExecuteQueryResponsePart
                {
                    Status = StatusIds.Types.StatusCode.Success,
                    CommitTimestamp = new VirtualTimestamp { PlanStep = 29, TxId = 31 }
                },
                new ExecuteQueryResponsePart { Status = StatusIds.Types.StatusCode.Success }
            ]), connection, null, 0);

        var commit = Assert.IsType<YdbVirtualTimestamp>(transaction.CommitTimestamp);
        Assert.Equal((ulong)13, commit.PlanStep);
        Assert.Equal((ulong)17, commit.TxId);
        Assert.False(await reader.NextResultAsync());
        Assert.Same(commit, transaction.CommitTimestamp);
    }

    [Fact]
    public async Task TransactionScope_WhenCompleted_CommitsConnectionsOpenedOneAfterAnother()
    {
        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await using (var connection = await CreateOpenConnectionAsync())
            {
                await new YdbCommand($"UPSERT INTO {Tables.Seasons} (series_id, season_id) VALUES (100, 1)",
                    connection).ExecuteNonQueryAsync();
            }

            await using (var connection = await CreateOpenConnectionAsync())
            {
                await new YdbCommand($"UPSERT INTO {Tables.Seasons} (series_id, season_id) VALUES (100, 2)",
                    connection).ExecuteNonQueryAsync();
            }

            scope.Complete();
        }

        Assert.Equal(2UL, await CountSeasons(100));
    }

    [Fact]
    public async Task TransactionScope_WhenNotCompleted_RollsBack()
    {
        using (new TransactionScope())
        {
            using var connection = CreateOpenConnection();
            new YdbCommand($"UPSERT INTO {Tables.Seasons} (series_id, season_id) VALUES (100, 1)", connection)
                .ExecuteNonQuery();
        }

        Assert.Equal(0UL, await CountSeasons(100));
    }

    [Fact]
    public async Task TransactionScope_WhenEnlistIsFalse_DoesNotEnlist()
    {
        using (new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            await using var connection =
                new YdbConnection(new YdbConnectionStringBuilder(ConnectionString) { Enlist = false });
            await connection.OpenAsync();
            await new YdbCommand($"UPSERT INTO {Tables.Seasons} (series_id, season_id) VALUES (100, 1)", connection)
                .ExecuteNonQueryAsync();
        }

        Assert.Equal(1UL, await CountSeasons(100));
    }

    [Fact]
    public async Task TransactionScope_WhenTwoConnectionsAreOpenAtOnce_ThrowsTransactionAbortedException()
    {
        var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
        await using (var first = await CreateOpenConnectionAsync())
        await using (var second = await CreateOpenConnectionAsync())
        {
            await new YdbCommand($"UPSERT INTO {Tables.Seasons} (series_id, season_id) VALUES (100, 1)", first)
                .ExecuteNonQueryAsync();
            await new YdbCommand($"UPSERT INTO {Tables.Seasons} (series_id, season_id) VALUES (100, 2)", second)
                .ExecuteNonQueryAsync();
        }

        scope.Complete();

        var exception = Assert.Throws<TransactionAbortedException>(scope.Dispose);
        Assert.IsType<NotSupportedException>(exception.InnerException);
        Assert.Equal(0UL, await CountSeasons(100));
    }

    private static async Task<object?> CountSeasons(ulong seriesId)
    {
        await using var connection = await CreateOpenConnectionAsync();
        return await new YdbCommand(
            $"SELECT COUNT(*) FROM {Tables.Seasons} WHERE series_id = {seriesId}", connection).ExecuteScalarAsync();
    }

    protected override async Task OnInitializeAsync()
    {
        await using var connection = await CreateOpenConnectionAsync();
        var ydbCommand = connection.CreateCommand();
        ydbCommand.CommandText = Tables.CreateTables;
        await ydbCommand.ExecuteNonQueryAsync();
        ydbCommand.CommandText = Tables.UpsertData;
        await ydbCommand.ExecuteNonQueryAsync();
    }

    protected override async Task OnDisposeAsync()
    {
        await using var connection = await CreateOpenConnectionAsync();
        var ydbCommand = connection.CreateCommand();
        ydbCommand.CommandText = Tables.DeleteTables;
        await ydbCommand.ExecuteNonQueryAsync();
    }
}
