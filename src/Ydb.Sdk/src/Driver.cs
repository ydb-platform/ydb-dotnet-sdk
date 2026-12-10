using System.Collections.Immutable;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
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

    private volatile Timer? _discoveryTimer;
    private CancellationTokenSource? _requestCts;
    private ByteString _snapshotHash = ByteString.Empty;

    /// <summary>
    /// Initializes a new instance of the Driver class.
    /// </summary>
    /// <param name="config">Driver configuration settings.</param>
    /// <param name="loggerFactory">Optional logger factory for logging. If null, NullLoggerFactory will be used.</param>
    private Driver(DriverConfig config, ILoggerFactory? loggerFactory = null) : base(config,
        loggerFactory ?? NullLoggerFactory.Instance,
        (loggerFactory ?? NullLoggerFactory.Instance).CreateLogger<Driver>()
    )
    {
        _endpointPool = new EndpointPool(LoggerFactory);
        _endpointLocalDcDetector = new EndpointLocalDcDetector(LoggerFactory);
    }

    /// <summary>
    /// Creates and initializes a new Driver instance in one operation.
    /// </summary>
    /// <param name="config">Driver configuration settings.</param>
    /// <param name="loggerFactory">Optional logger factory for logging. If null, NullLoggerFactory will be used.</param>
    /// <returns>A fully initialized Driver instance ready for use.</returns>
    /// <exception cref="YdbException">Thrown when endpoint discovery fails after all retry attempts.</exception>
    public static async Task<Driver> CreateInitialized(DriverConfig config, ILoggerFactory? loggerFactory = null)
    {
        var driver = new Driver(config, loggerFactory);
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

        await DiscoveryRetryPolicy.ExecuteAsync(async _ =>
        {
            await DiscoverEndpoints().ConfigureAwait(false);
            _discoveryTimer = new Timer(OnDiscoveryTimer, null, NextDiscoveryDelay, Timeout.InfiniteTimeSpan);
        }).ConfigureAwait(false);
    }

    private async void OnDiscoveryTimer(object? state)
    {
        try
        {
            await DiscoverEndpoints().ConfigureAwait(false);
        }
        catch (Exception) when (_disposeCts.IsCancellationRequested)
        {
            Logger.LogDebug("Endpoint discovery is cancelled");
        }
        catch (Exception e)
        {
            _snapshotHash = ByteString.Empty;
            Logger.LogWarning(e, "Error during endpoint discovery");
        }

        try
        {
            _discoveryTimer?.Change(NextDiscoveryDelay, Timeout.InfiniteTimeSpan);
        }
        catch (ObjectDisposedException)
        {
            // the driver is disposed
        }
    }

    // With a snapshot hash the next request waits for changes on the server
    private TimeSpan NextDiscoveryDelay =>
        _snapshotHash.IsEmpty ? DiscoveryInterval : LongPollInterval;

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

        if (!_endpointPool.PessimizeEndpoint(endpointInfo))
        {
            return;
        }

        ScheduleRediscoveryIfDegraded();
    }

    /// <inheritdoc />
    public override void PessimizeNode(long nodeId)
    {
        if (!_endpointPool.PessimizeByNodeId(nodeId))
        {
            return;
        }

        ScheduleRediscoveryIfDegraded();
    }

    private void ScheduleRediscoveryIfDegraded()
    {
        Logger.LogInformation("Too many pessimized endpoints, initiated endpoint rediscovery.");

        _snapshotHash = ByteString.Empty;
        try
        {
            if (_requestCts is { } requestCts)
            {
                // The running discovery repeats itself as a full request, so no second timer callback is started
                requestCts.Cancel();
                return;
            }
        }
        catch (ObjectDisposedException)
        {
            // the request has just finished
        }

        // Reset timer to trigger discovery sooner, ensuring single-threaded execution through timer callback
        _discoveryTimer?.Change(TimeSpan.Zero, Timeout.InfiniteTimeSpan);
    }

    /// <summary>
    /// Disposes the driver and stops periodic endpoint discovery.
    /// </summary>
    protected override async ValueTask DisposeAsyncCore()
    {
        await _disposeCts.CancelAsync().ConfigureAwait(false);

        if (_discoveryTimer != null)
        {
            await _discoveryTimer.DisposeAsync().ConfigureAwait(false);
        }
    }

    private async Task DiscoverEndpoints()
    {
        using var requestCts = CancellationTokenSource.CreateLinkedTokenSource(_disposeCts.Token);
        _requestCts = requestCts;
        try
        {
            using var channel = GrpcChannelFactory.CreateChannel(Config.Endpoint);

            var client = new DiscoveryService.DiscoveryServiceClient(channel);

            var request = new ListEndpointsRequest { Database = Config.Database, SnapshotHash = _snapshotHash };
            var grpcSettings = new GrpcRequestSettings
            {
                TransportTimeout = _snapshotHash.IsEmpty ? DiscoveryTimeout : DiscoveryInterval,
                CancellationToken = requestCts.Token
            };

            var options = await GetCallOptions(grpcSettings, Config.EndpointInfo).ConfigureAwait(false);
            // Observability adoption is reported only on Discovery; regular RPCs keep the base header.
            options.Headers!.AppendObservabilityChain();

            var response = await client.ListEndpointsAsync(request: request, options: options)
                .ResponseAsync.ConfigureAwait(false);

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
            if (Config.EnablePreferNearestDcBalancing)
            {
                try
                {
                    using var nearestDcCts = new CancellationTokenSource(Config.ConnectTimeout);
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

            await ChannelPool.RemoveChannels(_endpointPool.Reset(
                discoveredEndpoints,
                preferredLocation
            )).ConfigureAwait(false);

            _snapshotHash = resultProto.SnapshotHash;
        }
        catch (RpcException e) when (!_disposeCts.IsCancellationRequested &&
                                     (requestCts.IsCancellationRequested ||
                                      (e.StatusCode == Grpc.Core.StatusCode.DeadlineExceeded &&
                                       !_snapshotHash.IsEmpty)))
        {
            Logger.LogDebug("Endpoint discovery finished with {StatusCode}, running a full discovery", e.StatusCode);

            // A full request restores the endpoints pessimized during the long poll
            _snapshotHash = ByteString.Empty;
            await DiscoverEndpoints().ConfigureAwait(false);
        }
        catch (RpcException e)
        {
            throw new YdbException(e);
        }
        finally
        {
            _requestCts = null;
        }
    }
}
