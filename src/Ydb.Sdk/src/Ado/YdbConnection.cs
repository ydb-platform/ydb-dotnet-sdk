using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;
using Ydb.Sdk.Ado.BulkUpsert;
using Ydb.Sdk.Ado.RetryPolicy;
using Ydb.Sdk.Ado.Session;
using static System.Data.IsolationLevel;

namespace Ydb.Sdk.Ado;

/// <summary>
/// Represents a connection to a YDB database.
/// </summary>
/// <remarks>
/// YdbConnection provides a standard ADO.NET connection interface for YDB databases.
/// It manages database sessions and provides access to YDB-specific functionality.
/// </remarks>
public sealed class YdbConnection : DbConnection
{
    private static readonly StateChangeEventArgs ClosedToOpenEventArgs =
        new(ConnectionState.Closed, ConnectionState.Open);

    private static readonly StateChangeEventArgs OpenToClosedEventArgs =
        new(ConnectionState.Open, ConnectionState.Closed);

    private bool _disposed;
    private YdbConnectionStringBuilder? _connectionStringBuilder;
    private ISessionSource? _sessionSource;

    private YdbConnectionStringBuilder ConnectionStringBuilder
    {
        get => _connectionStringBuilder ??
               throw new InvalidOperationException("The ConnectionString property has not been initialized.");
        [param: AllowNull] init => _connectionStringBuilder = value;
    }

    internal ISession Session
    {
        get
        {
            ThrowIfConnectionClosed();

            return _session;
        }
        private set => _session = value;
    }

    private ISession _session = null!;

    /// <summary>
    /// Initializes a new instance of the <see cref="YdbConnection"/> class.
    /// </summary>
    public YdbConnection()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="YdbConnection"/> class with the specified connection string.
    /// </summary>
    /// <param name="connectionString">The connection string used to establish the connection.</param>
    public YdbConnection(string connectionString)
    {
        ConnectionStringBuilder = new YdbConnectionStringBuilder(connectionString);
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="YdbConnection"/> class with the specified connection string builder.
    /// </summary>
    /// <param name="connectionStringBuilder">
    /// The <see cref="YdbConnectionStringBuilder"/> used to establish the connection.
    /// </param>
    public YdbConnection(YdbConnectionStringBuilder connectionStringBuilder)
    {
        ConnectionStringBuilder = connectionStringBuilder;
    }

    /// <summary>
    /// Begins a database transaction with the specified isolation level.
    /// </summary>
    /// <remarks>
    /// Maps the requested ADO.NET <see cref="IsolationLevel"/> to a YDB
    /// <see cref="TransactionMode"/>:
    /// <list type="bullet">
    ///   <item>
    ///     <description>
    ///       <see cref="IsolationLevel.Serializable"/> or
    ///       <see cref="IsolationLevel.Unspecified"/> →
    ///       <see cref="TransactionMode.SerializableRw"/>
    ///     </description>
    ///   </item>
    ///   <item>
    ///     <description>
    ///       <see cref="IsolationLevel.Snapshot"/> or
    ///       <see cref="IsolationLevel.RepeatableRead"/> →
    ///       <see cref="TransactionMode.SnapshotRw"/>
    ///     </description>
    ///   </item>
    /// </list>
    ///
    /// The <see cref="TransactionMode.SnapshotRw"/> mode in YDB provides snapshot
    /// isolation with optimistic concurrency: if there is a concurrent write
    /// conflict, the transaction may be aborted by the server. This behavior is similar to
    /// <see cref="IsolationLevel.Snapshot"/> in ADO.NET.
    /// </remarks>
    protected override YdbTransaction BeginDbTransaction(IsolationLevel isolationLevel) =>
        BeginTransaction(isolationLevel switch
        {
            Serializable or Unspecified => TransactionMode.SerializableRw,
            Snapshot or RepeatableRead => TransactionMode.SnapshotRw,
            _ => throw new ArgumentException("Unsupported isolationLevel: " + isolationLevel)
        });

    public new YdbTransaction BeginTransaction(IsolationLevel isolationLevel) => BeginDbTransaction(isolationLevel);

    public YdbTransaction BeginTransaction(TransactionMode transactionMode = TransactionMode.SerializableRw)
    {
        if (CurrentTransaction is { Completed: false })
        {
            throw new InvalidOperationException(
                "A transaction is already in progress; nested/concurrent transactions aren't supported."
            );
        }

        if (Session is not PoolingSession session)
        {
            throw new YdbException(
                "Transactions are not supported in implicit or retry mode. Check your connection settings.");
        }

        CurrentTransaction = new YdbTransaction(this, transactionMode, session);

        return CurrentTransaction;
    }

    /// <summary>
    /// Enables auto-commit for the active transaction.
    /// </summary>
    /// <remarks>
    /// Use this before executing the statement that should commit the current transaction.
    /// For multi-statement transactions, call it only before the last statement.
    /// </remarks>
    /// <exception cref="InvalidOperationException">
    /// Thrown when there is no active transaction on this connection.
    /// </exception>
    public void EnableAutoCommit()
    {
        if (CurrentTransaction is not { Completed: false })
        {
            throw new InvalidOperationException("EnableAutoCommit must be used inside an active transaction.");
        }

        CurrentTransaction.EnableAutoCommit();
    }

    public override void ChangeDatabase(string databaseName) => throw new NotSupportedException();

    public override void Close() => CloseAsync().GetAwaiter().GetResult();

    public override void Open() => OpenAsync().GetAwaiter().GetResult();

    internal YdbMetricsReporter MetricsReporter => _sessionSource!.MetricsReporter;

    public override async Task OpenAsync(CancellationToken cancellationToken)
    {
        ThrowIfConnectionOpen();

        var transaction = ConnectionStringBuilder.Enlist ? System.Transactions.Transaction.Current : null;

        _sessionSource ??= await PoolManager.Get(ConnectionStringBuilder, cancellationToken).ConfigureAwait(false);

        if (transaction == null || !VolatileResourceManager.TryRentPending(_sessionSource, transaction, this))
        {
            Session = await _sessionSource.OpenSession(cancellationToken).ConfigureAwait(false);
        }

        OnStateChange(ClosedToOpenEventArgs);

        ConnectionState = ConnectionState.Open;

        if (transaction != null && EnlistedResourceManager == null)
        {
            try
            {
                EnlistTransaction(transaction);
            }
            catch
            {
                await CloseAsync().ConfigureAwait(false);
                throw;
            }
        }
    }

    /// <summary>
    /// Enlists in the specified transaction as a volatile resource manager.
    /// </summary>
    /// <remarks>
    /// YDB has no distributed transactions: when another resource is enlisted in the same transaction,
    /// the transaction is rolled back.
    /// </remarks>
    public override void EnlistTransaction(System.Transactions.Transaction? transaction)
    {
        if (EnlistedResourceManager != null)
        {
            if (EnlistedResourceManager.Transaction.Equals(transaction))
                return;

            throw new InvalidOperationException("Already enlisted in a transaction.");
        }

        if (transaction == null)
            return;

        EnlistedResourceManager = new VolatileResourceManager(this, _sessionSource!, transaction,
            ConnectionStringBuilder.LoggerFactory.CreateLogger<VolatileResourceManager>());
    }

    internal async ValueTask OpenAsync(
        YdbRetryPolicyExecutor retryPolicyExecutor,
        CancellationToken cancellationToken = default
    )
    {
        ThrowIfConnectionOpen();

        Session = new RetryableSession(
            _sessionSource ??= await PoolManager.Get(ConnectionStringBuilder, cancellationToken).ConfigureAwait(false),
            retryPolicyExecutor);

        ConnectionState = ConnectionState.Open;
    }

    public override async Task CloseAsync()
    {
        // ReSharper disable once SwitchStatementHandlesSomeKnownEnumValuesWithDefault
        switch (State)
        {
            case ConnectionState.Closed:
                return;
            case ConnectionState.Broken:
                ConnectionState = ConnectionState.Closed;
                _session.Dispose();
                return;
            default:
                try
                {
                    if (LastReader is { IsClosed: false })
                    {
                        await LastReader.CloseAsync().ConfigureAwait(false);
                    }

                    if (EnlistedResourceManager == null && CurrentTransaction is { Completed: false })
                    {
                        await CurrentTransaction.RollbackAsync().ConfigureAwait(false);
                    }

                    OnStateChange(OpenToClosedEventArgs);

                    ConnectionState = ConnectionState.Closed;
                }
                finally
                {
                    if (EnlistedResourceManager != null)
                    {
                        EnlistedResourceManager.Detach();
                    }
                    else
                    {
                        _session.Dispose();
                    }
                }

                break;
        }
    }

    public override string ConnectionString
    {
        get => _connectionStringBuilder?.ConnectionString ?? string.Empty;
#pragma warning disable CS8765 // Nullability of type of parameter doesn't match overridden member (possibly because of nullability attributes).
        set
#pragma warning restore CS8765 // Nullability of type of parameter doesn't match overridden member (possibly because of nullability attributes).
        {
            ThrowIfConnectionOpen();

            // ReSharper disable once ConditionIsAlwaysTrueOrFalseAccordingToNullableAPIContract
            _connectionStringBuilder = value != null ? new YdbConnectionStringBuilder(value) : null;
        }
    }

    public override string Database => _connectionStringBuilder?.Database ?? string.Empty;

    public override ConnectionState State =>
        ConnectionState != ConnectionState.Closed && _session.IsBroken // maybe is updated asynchronously
            ? ConnectionState.Broken
            : ConnectionState;

    private ConnectionState ConnectionState { get; set; } = ConnectionState.Closed; // Invoke AsyncOpen()

    internal void OnNotSuccessStatusCode(StatusCode code) => _session.OnNotSuccessStatusCode(code);

    internal YdbDataReader? LastReader { get; set; }
    internal string LastCommand { get; set; } = string.Empty;
    internal bool IsBusy => LastReader is { IsOpen: true };
    internal YdbTransaction? CurrentTransaction { get; private set; }
    internal VolatileResourceManager? EnlistedResourceManager { get; set; }

    internal void MoveSessionTo(YdbConnection connection)
    {
        connection._sessionSource = _sessionSource;
        connection.Session = _session;
        connection.CurrentTransaction = CurrentTransaction;
        connection.ConnectionState = ConnectionState.Open;
        CurrentTransaction?.BindConnection(connection);
        CurrentTransaction = null;
    }

    public override string DataSource => string.Empty; // TODO

    public override string ServerVersion
    {
        get
        {
            ThrowIfConnectionClosed();

            return string.Empty; // TODO ServerVersion
        }
    }

    protected override YdbCommand CreateDbCommand() => new(this);

    public new YdbCommand CreateCommand() => CreateDbCommand();

    public override DataTable GetSchema() => GetSchemaAsync().GetAwaiter().GetResult();

    public override DataTable GetSchema(string collectionName) =>
        GetSchemaAsync(collectionName).GetAwaiter().GetResult();

    public override DataTable GetSchema(string collectionName, string?[] restrictionValues) =>
        GetSchemaAsync(collectionName, restrictionValues).GetAwaiter().GetResult();

    public override Task<DataTable> GetSchemaAsync(CancellationToken cancellationToken = default) =>
        GetSchemaAsync("MetaDataCollections", cancellationToken);

    public override Task<DataTable>
        GetSchemaAsync(string collectionName, CancellationToken cancellationToken = default) =>
        GetSchemaAsync(collectionName, new string[4], cancellationToken);

    public override Task<DataTable> GetSchemaAsync(
        string collectionName,
        string?[] restrictionValues,
        CancellationToken cancellationToken = default
    ) => YdbSchema.GetSchemaAsync(this, collectionName, restrictionValues, cancellationToken);

    internal void ThrowIfConnectionClosed()
    {
        if (ConnectionState == ConnectionState.Closed)
        {
            throw new InvalidOperationException("Connection is closed");
        }
    }

    private void ThrowIfConnectionOpen()
    {
        if (State == ConnectionState.Open)
        {
            throw new InvalidOperationException("Connection already open");
        }
    }

    /// <summary>
    /// Releases all resources used by the <see cref="YdbConnection"/>.
    /// </summary>
    /// <param name="disposing"><see langword="true"/> when called from <see cref="Dispose"/>;
    /// <see langword="false"/> when being called from the finalizer.</param>
    protected override void Dispose(bool disposing)
    {
        if (_disposed)
            return;
        if (disposing)
            Close();
        _disposed = true;
    }

    /// <summary>
    /// Releases all resources used by the <see cref="YdbConnection"/>.
    /// </summary>
    public override async ValueTask DisposeAsync()
    {
        if (_disposed)
            return;

        await CloseAsync().ConfigureAwait(false);
        _disposed = true;
    }

    /// <summary>
    /// DB provider factory.
    /// </summary>
    protected override DbProviderFactory DbProviderFactory => YdbProviderFactory.Instance;

    /// <summary>
    /// Clears the connection pool. All idle physical connections in the pool of the given connection are
    /// immediately closed, and any busy connections which were opened before <see cref="ClearPool"/> was called
    /// will be closed when returned to the pool.
    /// </summary>
    public static Task ClearPool(YdbConnection connection) =>
        PoolManager.ClearPool(connection.ConnectionStringBuilder.PoolKey);

    /// <summary>
    /// Clear all connection pools. All idle physical connections in all pools are immediately closed, and any busy
    /// connections which were opened before <see cref="ClearAllPools"/> was called will be closed when returned
    /// to their pool.
    /// </summary>
    public static Task ClearAllPools() => PoolManager.ClearAllPools();

    public IBulkUpsertImporter BeginBulkUpsertImport(
        string name,
        IReadOnlyList<string> columns,
        CancellationToken cancellationToken = default)
    {
        if (CurrentTransaction is { Completed: false })
            throw new InvalidOperationException("BulkUpsert cannot be used inside an active transaction.");

        var database = ConnectionStringBuilder.Database.TrimEnd('/');
        var tablePath = name.StartsWith(database) ? name : $"{database}/{name}";

        var maxBytes = ConnectionStringBuilder.MaxSendMessageSize;

        return new BulkUpsertImporter(Session.Driver, tablePath, columns, maxBytes, cancellationToken);
    }
}
