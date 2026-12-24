using System.Diagnostics;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.Extensions.Logging;
using Ydb.Sdk.Ado;
using Ydb.Sdk.Auth;
using Ydb.Sdk.Pool;
using YdbMetadata = Ydb.Sdk.Internal.Metadata;

namespace Ydb.Sdk;

/// <summary>
/// Core interface for YDB driver operations.
/// </summary>
/// <remarks>
/// The IDriver interface defines the contract for YDB client drivers.
/// It provides methods for executing gRPC calls and managing driver lifecycle.
/// </remarks>
public interface IDriver : IAsyncDisposable
{
    /// <summary>
    /// Executes a unary gRPC call.
    /// </summary>
    /// <typeparam name="TRequest">The request message type.</typeparam>
    /// <typeparam name="TResponse">The response message type.</typeparam>
    /// <param name="method">The gRPC method to call.</param>
    /// <param name="request">The request message.</param>
    /// <param name="settings">gRPC request settings.</param>
    /// <returns>A task that represents the asynchronous operation. The task result contains the response message.</returns>
    public Task<TResponse> UnaryCall<TRequest, TResponse>(
        Method<TRequest, TResponse> method,
        TRequest request,
        GrpcRequestSettings settings)
        where TRequest : class
        where TResponse : class;

    /// <summary>
    /// Executes a server streaming gRPC call.
    /// </summary>
    /// <typeparam name="TRequest">The request message type.</typeparam>
    /// <typeparam name="TResponse">The response message type.</typeparam>
    /// <param name="method">The gRPC method to call.</param>
    /// <param name="request">The request message.</param>
    /// <param name="settings">gRPC request settings.</param>
    /// <returns>A value task that represents the asynchronous operation. The task result contains the server stream.</returns>
    public ValueTask<IServerStream<TResponse>> ServerStreamCall<TRequest, TResponse>(
        Method<TRequest, TResponse> method,
        TRequest request,
        GrpcRequestSettings settings)
        where TRequest : class
        where TResponse : class;

    /// <summary>
    /// Executes a bidirectional streaming gRPC call.
    /// </summary>
    /// <typeparam name="TRequest">The request message type.</typeparam>
    /// <typeparam name="TResponse">The response message type.</typeparam>
    /// <param name="method">The gRPC method to call.</param>
    /// <param name="settings">gRPC request settings.</param>
    /// <returns>A value task that represents the asynchronous operation. The task result contains the bidirectional stream.</returns>
    public ValueTask<IBidirectionalStream<TRequest, TResponse>> BidirectionalStreamCall<TRequest, TResponse>(
        Method<TRequest, TResponse> method,
        GrpcRequestSettings settings)
        where TRequest : class
        where TResponse : class;

    /// <summary>
    /// Gets the logger factory used by this driver.
    /// </summary>
    ILoggerFactory LoggerFactory { get; }

    /// <summary>
    /// Registers a new owner of this driver instance.
    /// </summary>
    /// <remarks>
    /// This method is used to track how many components are using this driver.
    /// The driver will not be disposed until all owners are released.
    /// Returns false if the driver is already disposed.
    /// </remarks>
    bool RegisterOwner();

    /// <summary>
    /// Gets a value indicating whether this driver has been disposed.
    /// </summary>
    bool IsDisposed { get; }

    /// <summary>
    /// Gets the database path for this driver instance.
    /// </summary>
    string Database { get; }

    /// <summary>
    /// Deprioritizes the endpoint for the given node id (for example after a <c>NodeShutdown</c> session hint).
    /// Implementations without a node pool (single fixed endpoint) typically no-op.
    /// </summary>
    /// <param name="nodeId">YDB node id; values less than or equal to zero are ignored.</param>
    void PessimizeNode(long nodeId);
}

/// <summary>
/// Represents a bidirectional gRPC stream for sending requests and receiving responses.
/// </summary>
/// <typeparam name="TRequest">The type of request messages.</typeparam>
/// <typeparam name="TResponse">The type of response messages.</typeparam>
public interface IBidirectionalStream<in TRequest, out TResponse> : IDisposable
{
    /// <summary>
    /// Writes a request message to the stream.
    /// </summary>
    /// <param name="request">The request message to write.</param>
    /// <returns>A task that represents the asynchronous write operation.</returns>
    public Task Write(TRequest request);

    /// <summary>
    /// Advances the stream to the next response message.
    /// </summary>
    /// <returns>A task that represents the asynchronous operation. The task result indicates whether a response was available.</returns>
    public Task<bool> MoveNextAsync();

    /// <summary>
    /// Gets the current response message.
    /// </summary>
    public TResponse Current { get; }

    /// <summary>
    /// Gets the current authentication token.
    /// </summary>
    /// <returns>A value task that represents the asynchronous operation. The task result contains the authentication token.</returns>
    public ValueTask<string?> AuthToken();

    /// <summary>
    /// Completes the request stream.
    /// </summary>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public Task RequestStreamComplete();
}

/// <summary>
/// Represents a server streaming gRPC stream for receiving response messages.
/// </summary>
/// <typeparam name="TResponse">The type of response messages.</typeparam>
public interface IServerStream<out TResponse> : IDisposable
{
    /// <summary>
    /// Advances the stream to the next response message.
    /// </summary>
    /// <param name="cancellationToken">A cancellation token to cancel the operation.</param>
    /// <returns>A task that represents the asynchronous operation. The task result indicates whether a response was available.</returns>
    public Task<bool> MoveNextAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Gets the current response message.
    /// </summary>
    public TResponse Current { get; }
}

/// <summary>
/// Base implementation of the IDriver interface providing common functionality.
/// </summary>
/// <remarks>
/// BaseDriver provides the core implementation for YDB drivers including gRPC channel management,
/// authentication handling, request metadata management, and error handling.
/// </remarks>
internal abstract class BaseDriver : IDriver
{
    private readonly ICredentialsProvider? _credentialsProvider;

    protected readonly YdbConnectionStringBuilder Settings;
    protected readonly EndpointInfo EndpointInfo;
    protected readonly ILogger Logger;

    internal readonly IChannelFactory<GrpcChannel> ChannelFactory;
    internal readonly ChannelPool<GrpcChannel> ChannelPool;

    private readonly object _ownerLock = new();

    private int _ownerCount;
    private volatile int _disposed;

    internal BaseDriver(
        YdbConnectionStringBuilder settings,
        IChannelFactory<GrpcChannel> channelFactory,
        ILogger logger
    )
    {
        Settings = settings;
        EndpointInfo = settings.EndpointInfo;
        Logger = logger;
        LoggerFactory = settings.LoggerFactory;

        ChannelFactory = channelFactory;
        ChannelPool = new ChannelPool<GrpcChannel>(LoggerFactory, ChannelFactory);

        _credentialsProvider = settings.User != null
            ? new CachedCredentialsProvider(
                new StaticCredentialsAuthClient(settings, ChannelFactory),
                LoggerFactory
            )
            : settings.CredentialsProvider ?? (settings.EnableMetadataCredentials
                ? CredentialsProviderUtils.LoadMetadataProvider(LoggerFactory)
                : settings.ServiceAccountKeyFilePath != null
                    ? CredentialsProviderUtils.LoadServiceAccountProvider(settings.ServiceAccountKeyFilePath,
                        LoggerFactory)
                    : null);
    }

    /// <inheritdoc />
    public virtual void PessimizeNode(long nodeId)
    {
    }

    public async Task<TResponse> UnaryCall<TRequest, TResponse>(
        Method<TRequest, TResponse> method,
        TRequest request,
        GrpcRequestSettings settings)
        where TRequest : class
        where TResponse : class
    {
        var endpointInfo = GetEndpoint(settings.NodeId);
        var channel = ChannelPool.GetChannel(endpointInfo);

        var callInvoker = channel.CreateCallInvoker();

        Logger.LogTrace("Unary call, method: {MethodName}, endpoint: {Endpoint}", method.Name, endpointInfo.Endpoint);

        try
        {
            using var call = callInvoker.AsyncUnaryCall(
                method: method,
                host: null,
                options: await GetCallOptions(settings, endpointInfo).ConfigureAwait(false),
                request: request
            );

            return await call.ResponseAsync.ConfigureAwait(false);
        }
        catch (RpcException e)
        {
            OnRpcError(endpointInfo, e);

            throw new YdbException(e);
        }
        catch (Exception e)
        {
            throw new YdbException(StatusCode.ClientTransportUnknown, "Unexpected transport exception", e);
        }
    }

    public async ValueTask<IServerStream<TResponse>> ServerStreamCall<TRequest, TResponse>(
        Method<TRequest, TResponse> method,
        TRequest request,
        GrpcRequestSettings settings)
        where TRequest : class
        where TResponse : class
    {
        var endpointInfo = GetEndpoint(settings.NodeId);
        var channel = ChannelPool.GetChannel(endpointInfo);

        var callInvoker = channel.CreateCallInvoker();

        var call = callInvoker.AsyncServerStreamingCall(
            method: method,
            host: null,
            options: await GetCallOptions(settings, endpointInfo).ConfigureAwait(false),
            request: request);

        return new ServerStream<TResponse>(call, e => { OnRpcError(endpointInfo, e); });
    }

    public async ValueTask<IBidirectionalStream<TRequest, TResponse>> BidirectionalStreamCall<TRequest, TResponse>(
        Method<TRequest, TResponse> method,
        GrpcRequestSettings settings)
        where TRequest : class
        where TResponse : class
    {
        var endpointInfo = GetEndpoint(settings.NodeId);
        var channel = ChannelPool.GetChannel(endpointInfo);

        var callInvoker = channel.CreateCallInvoker();

        var call = callInvoker.AsyncDuplexStreamingCall(
            method: method,
            host: null,
            options: await GetCallOptions(settings, endpointInfo).ConfigureAwait(false));

        return new BidirectionalStream<TRequest, TResponse>(
            call,
            e => { OnRpcError(endpointInfo, e); },
            _credentialsProvider
        );
    }

    protected abstract EndpointInfo GetEndpoint(long nodeId);

    protected abstract void OnRpcError(EndpointInfo endpointInfo, RpcException e);

    protected async ValueTask<CallOptions> GetCallOptions(GrpcRequestSettings settings, EndpointInfo endpointInfo)
    {
        var meta = Settings.CallMetadata;

        if (_credentialsProvider != null)
        {
            meta.Add(YdbMetadata.RpcAuthHeader, await _credentialsProvider.GetAuthInfoAsync().ConfigureAwait(false));
        }

        if (settings.TraceId.Length > 0)
        {
            meta.Add(YdbMetadata.RpcTraceIdHeader, settings.TraceId);
        }

        // Propagate W3C trace context to YDB server to build an end-to-end trace.
        // YDB expects "traceparent" gRPC metadata header.
        if (settings.DbActivity is { IdFormat: ActivityIdFormat.W3C } dbActivity)
        {
            if (dbActivity.IsAllDataRequested)
            {
                // https://opentelemetry.io/docs/specs/semconv/db/database-spans/
                dbActivity.SetTag("db.system.name", "ydb");
                dbActivity.SetTag("db.namespace", Settings.Database);
                dbActivity.SetTag("server.address", EndpointInfo.Host);
                dbActivity.SetTag("server.port", EndpointInfo.Port);
                dbActivity.SetTag("network.peer.address", endpointInfo.Host);
                dbActivity.SetTag("network.peer.port", endpointInfo.Port);

                // custom YDB tags
                dbActivity.SetTag("ydb.node.id", endpointInfo.NodeId);
                dbActivity.SetTag("ydb.node.dc", endpointInfo.LocationDc);
            }

            // W3C: after Start(), Id is guaranteed to be non-null
            meta.Add(YdbMetadata.TraceParentHeader, dbActivity.Id!);
        }

        foreach (var clientCapabilitiesHeader in settings.ClientCapabilities)
        {
            meta.Add(YdbMetadata.RpcClientCapabilitiesHeader, clientCapabilitiesHeader);
        }

        var options = new CallOptions(headers: meta, cancellationToken: settings.CancellationToken);

        if (settings.TransportTimeout != TimeSpan.Zero)
        {
            options = options.WithDeadline(DateTime.UtcNow + settings.TransportTimeout);
        }

        return options;
    }

    public ILoggerFactory LoggerFactory { get; }

    public bool RegisterOwner()
    {
        lock (_ownerLock)
        {
            if (_disposed == 1)
            {
                return false;
            }

            _ownerCount++;
            return true;
        }
    }

    public bool IsDisposed => _disposed == 1;
    public string Database => Settings.Database;

    public async ValueTask DisposeAsync()
    {
        if (_disposed == 1)
        {
            return;
        }

        lock (_ownerLock)
        {
            if (_disposed == 1)
            {
                return;
            }

            _ownerCount--;

            switch (_ownerCount)
            {
                case > 0:
                    return;
                case < 0:
                    throw new InvalidOperationException(
                        "DisposeAsync called more times than RegisterOwner (report bug!).");
                default:
                    _disposed = 1;
                    break;
            }
        }

        await DisposeAsyncCore().ConfigureAwait(false);
        await ChannelPool.DisposeAsync().ConfigureAwait(false);

        GC.SuppressFinalize(this);
    }

    protected virtual ValueTask DisposeAsyncCore() => ValueTask.CompletedTask;
}

internal sealed class ServerStream<TResponse> : IServerStream<TResponse>
{
    private readonly AsyncServerStreamingCall<TResponse> _stream;
    private readonly Action<RpcException> _rpcErrorAction;

    internal ServerStream(AsyncServerStreamingCall<TResponse> stream, Action<RpcException> rpcErrorAction)
    {
        _stream = stream;
        _rpcErrorAction = rpcErrorAction;
    }

    public async Task<bool> MoveNextAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            return await _stream.ResponseStream.MoveNext(cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException e)
        {
            _rpcErrorAction(e);

            throw new YdbException(e);
        }
        catch (Exception e)
        {
            throw new YdbException(StatusCode.ClientTransportUnknown, "Unexpected transport exception", e);
        }
    }

    public TResponse Current => _stream.ResponseStream.Current;

    public void Dispose() => _stream.Dispose();
}

internal class BidirectionalStream<TRequest, TResponse> : IBidirectionalStream<TRequest, TResponse>
{
    private readonly AsyncDuplexStreamingCall<TRequest, TResponse> _stream;
    private readonly Action<RpcException> _rpcErrorAction;
    private readonly ICredentialsProvider? _credentialsProvider;

    internal BidirectionalStream(
        AsyncDuplexStreamingCall<TRequest, TResponse> stream,
        Action<RpcException> rpcErrorAction,
        ICredentialsProvider? credentialsProvider)
    {
        _stream = stream;
        _rpcErrorAction = rpcErrorAction;
        _credentialsProvider = credentialsProvider;
    }

    public async Task Write(TRequest request)
    {
        try
        {
            await _stream.RequestStream.WriteAsync(request).ConfigureAwait(false);
        }
        catch (RpcException e)
        {
            _rpcErrorAction(e);

            throw new YdbException(e);
        }
        catch (Exception e)
        {
            throw new YdbException(StatusCode.ClientTransportUnknown, "Unexpected transport exception", e);
        }
    }

    public async Task<bool> MoveNextAsync()
    {
        try
        {
            return await _stream.ResponseStream.MoveNext(CancellationToken.None).ConfigureAwait(false);
        }
        catch (RpcException e)
        {
            _rpcErrorAction(e);

            throw new YdbException(e);
        }
        catch (Exception e)
        {
            throw new YdbException(StatusCode.ClientTransportUnknown, "Unexpected transport exception", e);
        }
    }

    public TResponse Current => _stream.ResponseStream.Current;

    public async ValueTask<string?> AuthToken()
    {
        try
        {
            return _credentialsProvider != null
                ? await _credentialsProvider.GetAuthInfoAsync().ConfigureAwait(false)
                : null;
        }
        catch (Exception e) when (e is not YdbException)
        {
            throw new YdbException(StatusCode.ClientTransportUnknown, "Failed to get auth token", e);
        }
    }

    public async Task RequestStreamComplete()
    {
        try
        {
            await _stream.RequestStream.CompleteAsync().ConfigureAwait(false);
        }
        catch (RpcException e)
        {
            _rpcErrorAction(e);
        }
    }

    public void Dispose() => _stream.Dispose();
}
