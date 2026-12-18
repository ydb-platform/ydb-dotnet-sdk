using System.Collections.Concurrent;
using System.Transactions;
using Microsoft.Extensions.Logging;
using Ydb.Sdk.Ado.Session;
using SystemTransaction = System.Transactions.Transaction;

namespace Ydb.Sdk.Ado;

/// <summary>
/// Enlists a <see cref="YdbConnection"/> in a <see cref="SystemTransaction"/> as a volatile resource manager.
/// </summary>
/// <remarks>
/// YDB has no prepared transactions, so only single-phase commit is supported:
/// a two-phase commit (more than one resource in the same transaction) is rolled back.
///
/// A connection closed before its transaction scope completes hands its session and YDB transaction
/// over to a detached connection, and the next connection opened in the same scope takes them back.
/// </remarks>
internal sealed class VolatileResourceManager : ISinglePhaseNotification
{
    private static readonly ConcurrentDictionary<(ISessionSource, SystemTransaction), VolatileResourceManager>
        PendingEnlistments = new();

    private readonly ISessionSource _sessionSource;
    private readonly YdbTransaction _localTx;
    private readonly ILogger _logger;

    private YdbConnection _connection;

    internal VolatileResourceManager(
        YdbConnection connection,
        ISessionSource sessionSource,
        SystemTransaction transaction,
        ILogger logger
    )
    {
        _connection = connection;
        _sessionSource = sessionSource;
        _logger = logger;
        Transaction = transaction;
        _localTx = connection.BeginTransaction(transaction.IsolationLevel switch
        {
            IsolationLevel.Serializable or IsolationLevel.Unspecified => TransactionMode.SerializableRw,
            IsolationLevel.Snapshot or IsolationLevel.RepeatableRead => TransactionMode.SnapshotRw,
            _ => throw new ArgumentException("Unsupported isolationLevel: " + transaction.IsolationLevel)
        });

        try
        {
            transaction.EnlistVolatile(this, EnlistmentOptions.None);
        }
        catch
        {
            _localTx.Dispose();
            throw;
        }
    }

    internal SystemTransaction Transaction { get; }

    internal static bool TryRentPending(
        ISessionSource sessionSource,
        SystemTransaction transaction,
        YdbConnection connection
    )
    {
        if (!PendingEnlistments.TryRemove((sessionSource, transaction), out var resourceManager))
            return false;

        resourceManager._connection.MoveSessionTo(connection);
        resourceManager._connection = connection;
        connection.EnlistedResourceManager = resourceManager;

        return true;
    }

    internal void Detach()
    {
        var detachedConnection = new YdbConnection();
        _connection.MoveSessionTo(detachedConnection);
        _connection.EnlistedResourceManager = null;
        _connection = detachedConnection;

        PendingEnlistments.TryAdd((_sessionSource, Transaction), this);
    }

    public void SinglePhaseCommit(SinglePhaseEnlistment singlePhaseEnlistment)
    {
        try
        {
            _localTx.Commit();
            singlePhaseEnlistment.Committed();
        }
        catch (YdbException e) when (e.Code.IsTransportError() || e.Code == StatusCode.Undetermined)
        {
            singlePhaseEnlistment.InDoubt(e);
        }
        catch (Exception e)
        {
            singlePhaseEnlistment.Aborted(e);
        }
        finally
        {
            Dispose();
        }
    }

    public void Prepare(PreparingEnlistment preparingEnlistment)
    {
        RollbackLocal();
        Dispose();

        preparingEnlistment.ForceRollback(new NotSupportedException(
            "YDB does not support distributed transactions: only one connection can be enlisted " +
            "in a TransactionScope at a time."));
    }

    public void Commit(Enlistment enlistment) => enlistment.Done(); // Prepare never votes Prepared

    public void Rollback(Enlistment enlistment)
    {
        try
        {
            RollbackLocal();
        }
        finally
        {
            Dispose();
            enlistment.Done();
        }
    }

    public void InDoubt(Enlistment enlistment) => Rollback(enlistment);

    private void RollbackLocal()
    {
        try
        {
            _localTx.Rollback();
        }
        catch (Exception e)
        {
            _logger.LogError(e, "Failed to roll back the transaction enlisted in a TransactionScope");
        }
    }

    private void Dispose()
    {
        if (_connection.EnlistedResourceManager == this)
        {
            _connection.EnlistedResourceManager = null;
            return;
        }

        PendingEnlistments.TryRemove(
            new KeyValuePair<(ISessionSource, SystemTransaction), VolatileResourceManager>(
                (_sessionSource, Transaction), this));
        _connection.Close();
    }
}
