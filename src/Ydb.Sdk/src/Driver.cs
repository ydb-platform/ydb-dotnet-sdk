using System.Collections.Immutable;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.Extensions.Logging;
using Ydb.Discovery;
using Ydb.Discovery.V1;
using Ydb.Sdk.Ado;
using Ydb.Sdk.Ado.Internal;
using Ydb.Sdk.Ado.RetryPolicy;
using Ydb.Sdk.Internal;
using Ydb.Sdk.Pool;
using EndpointInfo = Ydb.Sdk.Pool.EndpointInfo;

namespace Ydb.Sdk;

/// <summary>
/// Main YDB driver implementation that handles endpoint discovery and connection management.
/// </summary>
/// <remarks>
/// The Driver class provides the primary interface for connecting to YDB clusters.
/// It automatically discovers available endpoints and manages gRPC connections.
/// </remarks>
internal sealed class Driver : BaseDriver
{
    private static readonly YdbRetryPolicyExecutor DiscoveryRetryPolicy =
        new(YdbRetryPolicy.IdempotenceDefault, "ydb.Driver.Initialize");

    private static readonly TimeSpan DiscoveryInterval = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan DiscoveryTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan LongPollInterval = TimeSpan.FromMilliseconds(250);

    private readonly EndpointPool _endpointPool;
    private readonly EndpointLocalDcDetector _endpointLocalDcDetector;
    private readonly CancellationTokenSource _disposeCts = new();

    private volatile TaskCompletionSource _wakeUp = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private ByteString _snapshotHash = ByteString.Empty;

    /// <summary>
    /// Initializes a new instance of the Driver class.
    /// </summary>
    /// <param name="settings">Snapshot of the connection settings.</param>
    /// <param name="channelFactory">Factory of the gRPC channels.</param>
    private Driver(YdbConnectionStringBuilder settings, IChannelFactory<GrpcChannel> channelFactory)
        : base(settings, channelFactory, settings.LoggerFactory.CreateLogger<Driver>())
    {
        _endpointPool = new EndpointPool(LoggerFactory);
        _endpointLocalDcDetector = new EndpointLocalDcDetector(LoggerFactory);
    }

    /// <summary>
    /// Creates and initializes a new Driver instance in one operation.
    /// </summary>
    /// <param name="settings">Snapshot of the connection settings.</param>
    /// <param name="channelFactory">Factory of the gRPC channels.</param>
    /// <returns>A fully initialized Driver instance ready for use.</returns>
    /// <exception cref="YdbException">Thrown when endpoint discovery fails after all retry attempts.</exception>
    public static async Task<Driver> CreateInitialized(
        YdbConnectionStringBuilder settings,
        IChannelFactory<GrpcChannel> channelFactory
    )
    {
        var driver = new Driver(settings, channelFactory);
        await driver.Initialize().ConfigureAwait(false);
        return driver;
    }

    /// <summary>
    /// Initializes the driver by discovering available endpoints.
    /// </summary>
    /// <remarks>
    /// This method performs initial endpoint discovery and starts periodic discovery.
    /// It will retry up to 10 times with exponential backoff if discovery fails.
    /// </remarks>
    /// <exception cref="YdbException">Thrown when endpoint discovery fails after all retry attempts.</exception>
    private async Task Initialize()
    {
        Logger.LogInformation("Started initial endpoint discovery");

        await DiscoveryRetryPolicy
            .ExecuteAsync(async _ => await DiscoverEndpoints(ByteString.Empty).ConfigureAwait(false))
            .ConfigureAwait(false);

        _ = RunDiscoveryLoop();
    }

    // Exactly one discovery is in flight: the loop sleeps until the next discovery or a wake-up
    private async Task RunDiscoveryLoop()
    {
        var delay = _snapshotHash.IsEmpty ? DiscoveryInterval : LongPollInterval;

        while (true)
        {
            // The hash is fixed before the delay: a pessimization in the meantime doesn't turn the poll into
            // a full discovery that would restore the pessimized endpoints
            var snapshotHash = _snapshotHash;
            var wakeUp = _wakeUp.Task;
            await Task.WhenAny(Task.Delay(delay, _disposeCts.Token), wakeUp).ConfigureAwait(false);
            if (_disposeCts.IsCancellationRequested)
            {
                return;
            }

            if (wakeUp.IsCompleted)
            {
                _wakeUp = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                snapshotHash = ByteString.Empty;
            }

            try
            {
                await DiscoverEndpoints(snapshotHash).ConfigureAwait(false);
                delay = _snapshotHash.IsEmpty ? DiscoveryInterval : LongPollInterval;
            }
            catch (YdbException e) when (e.Code == StatusCode.ClientTransportTimeout && !snapshotHash.IsEmpty)
            {
                Logger.LogDebug("Endpoint discovery long polling finished without changes");
                // The poll has already waited: after a pessimization during it the full discovery runs at once
                delay = _snapshotHash.IsEmpty ? TimeSpan.Zero : LongPollInterval;
            }
            catch (YdbException e) when (e.Code == StatusCode.Aborted && !snapshotHash.IsEmpty)
            {
                // TriggerRediscovery on the server: ListEndpoints is repeated at once without the hash
                Logger.LogInformation("Endpoint discovery long polling is aborted by the server");
                _snapshotHash = ByteString.Empty;
                delay = TimeSpan.Zero;
            }
            catch (Exception) when (_disposeCts.IsCancellationRequested)
            {
                return;
            }
            catch (Exception e)
            {
                _snapshotHash = ByteString.Empty;
                Logger.LogWarning(e, "Error during endpoint discovery");
                delay = DiscoveryInterval;
            }
        }
    }

    protected override EndpointInfo GetEndpoint(long nodeId) => _endpointPool.GetEndpoint(nodeId);

    protected override void OnRpcError(EndpointInfo endpointInfo, RpcException e)
    {
        Logger.LogWarning("gRPC error [{Status}] on channel {Endpoint}", e.Status, endpointInfo.Endpoint);

        if (e.StatusCode is
            Grpc.Core.StatusCode.Cancelled or
            Grpc.Core.StatusCode.DeadlineExceeded or
            Grpc.Core.StatusCode.ResourceExhausted
           )
        {
            return;
        }

        var degraded = _endpointPool.PessimizeEndpoint(endpointInfo);
        // After the pessimization: a hash published by a concurrent discovery is reset too
        _snapshotHash = ByteString.Empty;
        if (degraded)
        {
            InterruptDiscovery();
        }
    }

    /// <inheritdoc />
    public override void PessimizeNode(long nodeId)
    {
        var degraded = _endpointPool.PessimizeByNodeId(nodeId);
        _snapshotHash = ByteString.Empty;
        if (degraded)
        {
            InterruptDiscovery();
        }
    }

    private void InterruptDiscovery()
    {
        Logger.LogInformation("Too many pessimized endpoints, initiated endpoint rediscovery.");

        // Interrupts a running long poll and wakes up the loop for a full discovery
        _wakeUp.TrySetResult();
    }

    /// <summary>
    /// Disposes the driver and stops periodic endpoint discovery.
    /// </summary>
    protected override async ValueTask DisposeAsyncCore() =>
        await _disposeCts.CancelAsync().ConfigureAwait(false);

    private async Task DiscoverEndpoints(ByteString snapshotHash)
    {
        try
        {
            using var channel = ChannelFactory.CreateChannel(EndpointInfo.Endpoint);

            var client = new DiscoveryService.DiscoveryServiceClient(channel);

            var request = new ListEndpointsRequest { Database = Settings.Database, SnapshotHash = snapshotHash };
            var grpcSettings = new GrpcRequestSettings
            {
                TransportTimeout = snapshotHash.IsEmpty ? DiscoveryTimeout : DiscoveryInterval,
                CancellationToken = _disposeCts.Token
            };

            var options = await GetCallOptions(grpcSettings, EndpointInfo).ConfigureAwait(false);
            // Observability adoption is reported only on Discovery; regular RPCs keep the base header.
            options.Headers!.AppendObservabilityChain();

            using var call = client.ListEndpointsAsync(request: request, options: options);
            if (!snapshotHash.IsEmpty &&
                await Task.WhenAny(call.ResponseAsync, _wakeUp.Task).ConfigureAwait(false) != call.ResponseAsync)
            {
                Logger.LogDebug("Endpoint discovery long polling is interrupted");
                return;
            }

            var response = await call.ResponseAsync.ConfigureAwait(false);

            var operation = response.Operation;
            if (operation.Status.IsNotSuccess())
            {
                throw YdbException.FromServer(operation.Status, operation.Issues);
            }

            var resultProto = operation.Result.Unpack<ListEndpointsResult>();
            var discoveredEndpoints = resultProto.Endpoints.Select(infoProto =>
                new EndpointInfo(infoProto.NodeId, infoProto.Ssl, infoProto.Address, infoProto.Port, infoProto.Location)
            ).ToImmutableList();

            string? preferredLocation = null;
            if (Settings.EnablePreferNearestDcBalancing)
            {
                try
                {
                    using var nearestDcCts =
                        new CancellationTokenSource(Settings.ConnectTimeout.Seconds());
                    var detectedLocation = await _endpointLocalDcDetector.DetectNearestLocationDc(
                        discoveredEndpoints,
                        nearestDcCts.Token
                    ).ConfigureAwait(false);

                    if (!string.IsNullOrEmpty(detectedLocation))
                    {
                        preferredLocation = detectedLocation;
                        Logger.LogInformation(
                            "Detected nearest DC via TCP latency: {DetectedLocation} (server reported: {SelfLocation})",
                            detectedLocation,
                            resultProto.SelfLocation
                        );
                    }
                    else
                    {
                        Logger.LogWarning(
                            "Failed to detect nearest DC via TCP latency, no preferred location will be used"
                        );
                    }
                }
                catch (Exception e)
                {
                    Logger.LogWarning(
                        e,
                        "Failed to detect nearest DC via TCP latency, no preferred location will be used"
                    );
                }
            }

            Logger.LogDebug(
                "Successfully discovered endpoints: {EndpointsCount}, self location: {SelfLocation}, preferred location: {PreferredLocation}, sdk version: {YdbSdkVersion}",
                resultProto.Endpoints.Count,
                resultProto.SelfLocation,
                preferredLocation ?? "<disabled>",
                YdbSdkVersion.Value
            );

            // The same hash means that the server didn't wait for changes, the periodic discovery is used.
            // The hash is published before Reset(): a pessimization after Reset() must reset the new hash
            _snapshotHash = resultProto.SnapshotHash.Equals(snapshotHash)
                ? ByteString.Empty
                : resultProto.SnapshotHash;

            await ChannelPool.RemoveChannels(_endpointPool.Reset(
                discoveredEndpoints,
                preferredLocation
            )).ConfigureAwait(false);
        }
        catch (RpcException e)
        {
            throw new YdbException(e);
        }
    }
}
