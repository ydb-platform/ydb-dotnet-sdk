using System.Data;
using System.Data.Common;
using Ydb.Query;
using Ydb.Query.V1;
using Ydb.Sdk.Ado.Internal;
using Ydb.Sdk.Ado.Session;
using Ydb.Sdk.Ado.Transaction;
using Ydb.Sdk.Tracing;
using CommitTransactionRequest = Ydb.Query.CommitTransactionRequest;

namespace Ydb.Sdk.Ado;

/// <summary>
/// Represents a YDB transaction. This class cannot be inherited.
/// </summary>
/// <remarks>
/// YdbTransaction represents a database transaction in YDB. It provides methods to commit or rollback
/// changes made within the transaction. The transaction mode determines the isolation level and
/// consistency guarantees.
/// 
/// <para>
/// For more information about YDB transaction modes, see:
/// <see href="https://ydb.tech/docs/en/concepts/transactions">YDB Transactions Documentation</see>.
/// </para>
/// </remarks>
public sealed class YdbTransaction : DbTransaction
{
    private readonly TransactionMode _transactionMode;
    private readonly IDriver _driver;
    private readonly string _sessionId;
    private readonly long _nodeId;

    private bool _failed;
    private YdbConnection? _ydbConnection;
    private bool _isDisposed;

    /// <summary>
    /// Gets the virtual commit timestamp, if returned by the server.
    /// </summary>
    /// <remarks>
    /// This is database time, not wall-clock time. Values from different databases must not be compared.
    /// </remarks>
    public YdbVirtualTimestamp? CommitTimestamp { get; internal set; }

    /// <summary>
    /// Gets or sets the transaction identifier.
    /// </summary>
    /// <remarks>
    /// The transaction ID is assigned by YDB when the transaction is started.
    /// This property is used internally for transaction management.
    /// </remarks>
    internal string? TxId { get; set; }

    /// <summary>
    /// When true, <see cref="TransactionControl"/> sets <c>commit_tx</c>.
    /// After that, <see cref="Commit"/> is a no-op (same pattern as <see cref="Failed"/>).
    /// </summary>
    internal bool AutoCommit { get; private set; }

    /// <summary>
    /// Enables <c>commit_tx</c> for the next command execution within this transaction.
    /// </summary>
    internal void EnableAutoCommit() => AutoCommit = true;

    internal void BindConnection(YdbConnection ydbConnection) => _ydbConnection = ydbConnection;

    /// <summary>
    /// Gets a value indicating whether the transaction has been completed.
    /// </summary>
    /// <remarks>
    /// A transaction is considered completed when it has been committed, rolled back, or failed.
    /// Once completed, the transaction cannot be used for further operations.
    /// </remarks>
    internal bool Completed { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the transaction has failed.
    /// </summary>
    /// <remarks>
    /// When true, indicates that the transaction has been rolled back by the server.
    /// A failed transaction cannot be committed. The <see cref="Rollback"/> method
    /// can be called to mark the transaction as completed.
    /// </remarks>
    internal bool Failed
    {
        private get => _failed;
        set
        {
            _failed = value;
            Completed = true;
            AutoCommit = false;
        }
    }

    /// <summary>
    /// Gets the transaction control for YDB operations.
    /// </summary>
    /// <remarks>
    /// Returns null if the transaction is completed, otherwise returns the appropriate
    /// transaction control based on whether the transaction has been started.
    /// When auto-commit is enabled, <c>CommitTx</c> is set on the control.
    /// </remarks>
    internal TransactionControl? TransactionControl => Completed
        ? null
        : TxId == null
            ? new TransactionControl { BeginTx = _transactionMode.TransactionSettings(), CommitTx = AutoCommit }
            : new TransactionControl { TxId = TxId, CommitTx = AutoCommit };

    internal YdbTransaction(YdbConnection ydbConnection, TransactionMode transactionMode, PoolingSession session)
    {
        _ydbConnection = ydbConnection;
        _transactionMode = transactionMode;
        _driver = session.Driver;
        _sessionId = session.SessionId;
        _nodeId = session.NodeId;
    }

    /// <summary>
    /// Commits the database transaction.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// Thrown when the transaction has already been completed or the connection is closed.
    /// </exception>
    /// <exception cref="YdbOperationInProgressException">
    /// Thrown when another operation is in progress on the connection.
    /// </exception>
    /// <exception cref="YdbException">
    /// Thrown when the commit operation fails.
    /// </exception>
    public override void Commit() => CommitAsync().GetAwaiter().GetResult();

    /// <summary>
    /// Asynchronously commits the database transaction.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    /// <exception cref="InvalidOperationException">
    /// Thrown when the transaction has already been completed or the connection is closed.
    /// </exception>
    /// <exception cref="YdbOperationInProgressException">
    /// Thrown when another operation is in progress on the connection.
    /// </exception>
    /// <exception cref="YdbException">
    /// Thrown when the commit operation fails.
    /// </exception>
    public override Task CommitAsync(CancellationToken cancellationToken = new())
    {
        if (!AutoCommit || !Completed)
            return FinishTransaction(isCommit: true, "ydb.Commit", cancellationToken);

        AutoCommit = false;
        _ydbConnection = null;
        return Task.CompletedTask;
    }

    /// <summary>
    /// Rolls back the database transaction.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// Thrown when the transaction has already been completed or the connection is closed.
    /// </exception>
    /// <exception cref="YdbOperationInProgressException">
    /// Thrown when another operation is in progress on the connection.
    /// </exception>
    /// <exception cref="YdbException">
    /// Thrown when the rollback operation fails.
    /// </exception>
    public override void Rollback() => RollbackAsync().GetAwaiter().GetResult();

    /// <summary>
    /// Asynchronously rolls back the database transaction.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    /// <exception cref="InvalidOperationException">
    /// Thrown when the transaction has already been completed or the connection is closed.
    /// </exception>
    /// <exception cref="YdbOperationInProgressException">
    /// Thrown when another operation is in progress on the connection.
    /// </exception>
    /// <exception cref="YdbException">
    /// Thrown when the rollback operation fails.
    /// </exception>
    public override Task RollbackAsync(CancellationToken cancellationToken = new())
    {
        if (!Failed)
            return FinishTransaction(isCommit: false, "ydb.Rollback", cancellationToken);

        Failed = false;
        AutoCommit = false;
        return Task.CompletedTask;
    }

    /// <summary>
    /// YDB transactions have no savepoints, so there is no savepoint to release.
    /// </summary>
    /// <param name="savepointName">The name of the savepoint to release.</param>
    /// <exception cref="NotSupportedException">
    /// Always thrown, since <see cref="DbTransaction.SupportsSavepoints"/> is false.
    /// </exception>
    /// <remarks>
    /// <see cref="DbTransaction.Save"/> and <see cref="DbTransaction.Rollback(string)"/> already throw; the base
    /// <c>Release</c> does nothing, which reports success for a savepoint that was never created.
    /// </remarks>
    public override void Release(string savepointName) =>
        throw new NotSupportedException("YDB does not support savepoints.");

    /// <summary>
    /// Gets the database connection associated with this transaction.
    /// </summary>
    /// <returns>The YdbConnection associated with this transaction, or null if disposed.</returns>
    /// <exception cref="ObjectDisposedException">
    /// Thrown when the transaction has been disposed.
    /// </exception>
    protected override YdbConnection? DbConnection
    {
        get
        {
            CheckDisposed();
            return _ydbConnection;
        }
    }

    /// <summary>
    /// Gets the isolation level of this transaction.
    /// </summary>
    /// <remarks>
    /// Maps the YDB transaction mode to the corresponding ADO.NET
    /// <see cref="System.Data.IsolationLevel"/> value:
    /// <list type="bullet">
    ///   <item>
    ///     <description>
    ///       <see cref="TransactionMode.SerializableRw"/> → <see cref="System.Data.IsolationLevel.Serializable"/>
    ///     </description>
    ///   </item>
    ///   <item>
    ///     <description>
    ///        <see cref="TransactionMode.SnapshotRw"/> → <see cref="System.Data.IsolationLevel.Snapshot"/>
    ///     </description>
    ///   </item>
    ///   <item>
    ///     <description>
    ///       All other modes → <see cref="System.Data.IsolationLevel.Unspecified"/>
    ///     </description>
    ///   </item>
    /// </list>
    ///
    /// Note that for <see cref="TransactionMode.SnapshotRw"/> YDB uses optimistic
    /// concurrency with snapshot isolation: concurrent write conflicts may cause
    /// the transaction to be aborted by the server. This behavior is similar to
    /// <see cref="System.Data.IsolationLevel.Snapshot"/> in ADO.NET.
    /// </remarks>
    public override IsolationLevel IsolationLevel => _transactionMode switch
    {
        TransactionMode.SerializableRw or TransactionMode.StrictSerializableRw => IsolationLevel.Serializable,
        TransactionMode.SnapshotRw => IsolationLevel.Snapshot,
        _ => IsolationLevel.Unspecified
    };

    private async Task FinishTransaction(bool isCommit, string spanName, CancellationToken cancellationToken)
    {
        using var dbActivity = YdbActivitySource.StartActivity(spanName);

        if (DbConnection?.State is ConnectionState.Closed or ConnectionState.Broken || Completed)
        {
            throw new InvalidOperationException("This YdbTransaction has completed; it is no longer usable");
        }

        if (DbConnection!.IsBusy)
        {
            throw new YdbOperationInProgressException(DbConnection);
        }

        var operationName = isCommit ? "Commit" : "Rollback";
        var startTimestamp = YdbMetricsReporter.ReportCommandStart();
        try
        {
            Completed = true;

            if (TxId == null)
            {
                return; // transaction isn't started
            }

            var settings = new GrpcRequestSettings
            {
                CancellationToken = cancellationToken,
                NodeId = _nodeId,
                DbActivity = dbActivity
            };

            if (isCommit)
            {
                var response = await _driver.UnaryCall(
                    QueryService.CommitTransactionMethod,
                    new CommitTransactionRequest { SessionId = _sessionId, TxId = TxId },
                    settings
                ).ConfigureAwait(false);

                if (response.Status.IsNotSuccess())
                {
                    throw YdbException.FromServer(response.Status, response.Issues);
                }

                if (response.CommitTimestamp is not null)
                {
                    CommitTimestamp ??= new YdbVirtualTimestamp(response.CommitTimestamp);
                }
            }
            else
            {
                var response = await _driver.UnaryCall(
                    QueryService.RollbackTransactionMethod,
                    new RollbackTransactionRequest { SessionId = _sessionId, TxId = TxId },
                    settings
                ).ConfigureAwait(false);

                if (response.Status.IsNotSuccess())
                {
                    throw YdbException.FromServer(response.Status, response.Issues);
                }
            }
        }
        catch (YdbException e)
        {
            Failed = true;
            DbConnection.MetricsReporter.ReportOperationFailed(e.Code, operationName);
            DbConnection.OnNotSuccessStatusCode(e.Code);
            dbActivity?.SetException(e);

            throw;
        }
        finally
        {
            DbConnection.MetricsReporter.ReportCommandStop(startTimestamp, operationName);
            _ydbConnection = null;
        }
    }

    /// <summary>
    /// Releases the unmanaged resources used by the YdbTransaction and optionally releases the managed resources.
    /// </summary>
    /// <param name="disposing">true to release both managed and unmanaged resources; false to release only unmanaged resources.</param>
    /// <remarks>
    /// If the transaction is not completed, it will be rolled back before disposal.
    /// </remarks>
    protected override void Dispose(bool disposing)
    {
        if (_isDisposed || !disposing)
            return;

        if (!Completed)
        {
            Rollback();
        }

        _isDisposed = true;
    }

    /// <summary>
    /// Asynchronously releases the unmanaged resources used by the YdbTransaction.
    /// </summary>
    /// <returns>A ValueTask representing the asynchronous disposal operation.</returns>
    /// <remarks>
    /// If the transaction is not completed, it will be rolled back before disposal.
    /// </remarks>
    public override async ValueTask DisposeAsync()
    {
        if (_isDisposed)
            return;

        if (!Completed)
        {
            await RollbackAsync().ConfigureAwait(false);
        }

        _isDisposed = true;
    }

    private void CheckDisposed()
    {
        if (_isDisposed)
        {
            throw new ObjectDisposedException(nameof(YdbTransaction));
        }
    }
}
