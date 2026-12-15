using System.Collections.Immutable;
using Grpc.Core;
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
internal sealed class Driver<T> : BaseDriver<T> where T : ChannelBase, IDisposable
{
    private static readonly YdbRetryPolicyExecutor DiscoveryRetryPolicy =
        new(YdbRetryPolicy.IdempotenceDefault, "ydb.Driver.Initialize");

    private static readonly TimeSpan DiscoveryInterval = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan DiscoveryTimeout = TimeSpan.FromSeconds(10);

    private readonly EndpointPool _endpointPool;
    private readonly EndpointLocalDcDetector _endpointLocalDcDetector;

    private volatile Timer? _discoveryTimer;

    /// <summary>
    /// Initializes a new instance of the Driver class.
    /// </summary>
    /// <param name="settings">Snapshot of the connection settings.</param>
    /// <param name="channelFactory">Factory of the gRPC channels.</param>
    private Driver(YdbConnectionStringBuilder settings, IChannelFactory<T> channelFactory)
        : base(settings, channelFactory, settings.LoggerFactory.CreateLogger("Ydb.Sdk.Driver"))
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
    public static async Task<Driver<T>> CreateInitialized(
        YdbConnectionStringBuilder settings,
        IChannelFactory<T> channelFactory
    )
    {
        var driver = new Driver<T>(settings, channelFactory);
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
            _discoveryTimer = new Timer(
                OnDiscoveryTimer,
                null,
                DiscoveryInterval,
                DiscoveryInterval
            );
        }).ConfigureAwait(false);
    }

    private async void OnDiscoveryTimer(object? state)
    {
        try
        {
            await DiscoverEndpoints().ConfigureAwait(false);
        }
        catch (YdbException e)
        {
            Logger.LogWarning(e, "Error during endpoint discovery");
        }
        catch (Exception e)
        {
            Logger.LogError(e, "Unexpected exception during grpc channel pool periodic check");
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

        // Reset timer to trigger discovery sooner, ensuring single-threaded execution through timer callback
        _discoveryTimer?.Change(TimeSpan.Zero, DiscoveryInterval);
    }

    /// <summary>
    /// Disposes the driver and stops periodic endpoint discovery.
    /// </summary>
    protected override async ValueTask DisposeAsyncCore()
    {
        if (_discoveryTimer != null)
        {
            await _discoveryTimer.DisposeAsync().ConfigureAwait(false);
        }
    }

    private async Task DiscoverEndpoints()
    {
        try
        {
            using var channel = ChannelFactory.CreateChannel(EndpointInfo.Endpoint);

            var client = new DiscoveryService.DiscoveryServiceClient(channel);

            var request = new ListEndpointsRequest { Database = Settings.Database };
            var grpcSettings = new GrpcRequestSettings { TransportTimeout = DiscoveryTimeout };

            var options = await GetCallOptions(grpcSettings, EndpointInfo).ConfigureAwait(false);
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
            if (Settings.EnablePreferNearestDcBalancing)
            {
                try
                {
                    using var nearestDcCts =
                        new CancellationTokenSource(GrpcChannelFactory.Seconds(Settings.ConnectTimeout));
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
        }
        catch (RpcException e)
        {
            throw new YdbException(e);
        }
    }
}
