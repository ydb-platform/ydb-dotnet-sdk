using System.Collections.Immutable;
using Microsoft.Extensions.Logging;
using Ydb.Sdk.Ado.Internal;

namespace Ydb.Sdk.Pool;

internal class EndpointPool
{
    private const int DiscoveryDegradationLimit = 50;

    private readonly ILogger<EndpointPool> _logger;
    private readonly ReaderWriterLockSlim _rwLock = new();
    private readonly IRandom _random;

    // [0, 0, 0, int.Max, int.Max]
    private IReadOnlyList<EndpointInfo> _sortedByPriorityEndpoints = ImmutableArray<EndpointInfo>.Empty;
    private Dictionary<long, EndpointInfo> _nodeIdToEndpoint = new();
    private int _preferredEndpointCount;
    private string? _preferredLocationDc;

    internal EndpointPool(ILoggerFactory loggerFactory, IRandom? random = null)
    {
        _logger = loggerFactory.CreateLogger<EndpointPool>();
        _random = random ?? ThreadLocalRandom.Instance;
    }

    public EndpointInfo GetEndpoint(long nodeId = 0)
    {
        _rwLock.EnterReadLock();
        try
        {
            return nodeId > 0 && _nodeIdToEndpoint.TryGetValue(nodeId, out var endpoint)
                ? endpoint
                : _sortedByPriorityEndpoints[_random.Next(_preferredEndpointCount)];
        }
        finally
        {
            _rwLock.ExitReadLock();
        }
    }

    public ImmutableArray<EndpointInfo> Reset(IReadOnlyList<EndpointInfo> endpointSettingsList,
        string? preferredLocationDc = null)
    {
        Dictionary<long, EndpointInfo> nodeIdToEndpoint = new();
        HashSet<string> newEndpoints = new();

        _logger.LogDebug(
            "Init endpoint pool with {EndpointLength} endpoints. Preferred location: {PreferredLocation}",
            endpointSettingsList.Count,
            preferredLocationDc ?? "<none>"
        );

        var prioritizedEndpoints = endpointSettingsList
            .Select(endpointSettings =>
            {
                _logger.LogDebug("Registered endpoint: {Endpoint}", endpointSettings.Endpoint);

                if (!newEndpoints.Add(endpointSettings.Endpoint))
                {
                    _logger.LogWarning("Duplicate endpoint: {Endpoint}", endpointSettings.Endpoint);
                    return null;
                }

                var prioritizedEndpoint = endpointSettings;
                if (!string.IsNullOrEmpty(preferredLocationDc) &&
                    !string.Equals(endpointSettings.LocationDc, preferredLocationDc, StringComparison.Ordinal))
                {
                    prioritizedEndpoint = endpointSettings with { };
                    prioritizedEndpoint.Pessimize();
                }

                if (prioritizedEndpoint.NodeId != 0) // NodeId == 0 - serverless proxy
                {
                    nodeIdToEndpoint.Add(prioritizedEndpoint.NodeId, prioritizedEndpoint);
                }

                return prioritizedEndpoint;
            })
            .Where(endpointSettings => endpointSettings is not null)
            .Select(endpointSettings => endpointSettings!)
            .ToImmutableArray();

        _rwLock.EnterWriteLock();
        try
        {
            var removed = _sortedByPriorityEndpoints
                .Where(priorityEndpoint => !newEndpoints.Contains(priorityEndpoint.Endpoint))
                .ToImmutableArray();

            _sortedByPriorityEndpoints =
            [
                ..prioritizedEndpoints
                    .OrderBy(priorityEndpoint => priorityEndpoint.Priority)
            ];

            _preferredEndpointCount =
                _sortedByPriorityEndpoints.Count(endpoint =>
                    endpoint.Priority == _sortedByPriorityEndpoints[0].Priority);

            _nodeIdToEndpoint = nodeIdToEndpoint;
            _preferredLocationDc = preferredLocationDc;

            return removed;
        }
        finally
        {
            _rwLock.ExitWriteLock();
        }
    }

    /// <summary>
    /// Restores the priority of the pessimized endpoints, except the endpoints outside the preferred location.
    /// </summary>
    public void ResetPessimization()
    {
        _rwLock.EnterWriteLock();
        try
        {
            foreach (var endpoint in _sortedByPriorityEndpoints)
            {
                if (string.IsNullOrEmpty(_preferredLocationDc) ||
                    string.Equals(endpoint.LocationDc, _preferredLocationDc, StringComparison.Ordinal))
                {
                    endpoint.ResetPriority();
                }
            }

            _sortedByPriorityEndpoints =
            [
                .._sortedByPriorityEndpoints.OrderBy(priorityEndpoint => priorityEndpoint.Priority)
            ];

            _preferredEndpointCount =
                _sortedByPriorityEndpoints.Count(endpoint =>
                    endpoint.Priority == _sortedByPriorityEndpoints[0].Priority);
        }
        finally
        {
            _rwLock.ExitWriteLock();
        }
    }

    /// <summary>
    /// Pessimizes the endpoint registered for <paramref name="nodeId"/> if it exists in the pool.
    /// </summary>
    /// <returns><c>true</c> when rediscovery should be triggered (same semantics as <see cref="PessimizeEndpoint"/>).</returns>
    public bool PessimizeByNodeId(long nodeId)
    {
        if (nodeId <= 0) // guard for serverless mode
        {
            return false;
        }

        EndpointInfo endpointInfo;
        _rwLock.EnterReadLock();
        try
        {
            if (!_nodeIdToEndpoint.TryGetValue(nodeId, out endpointInfo!))
            {
                return false;
            }
        }
        finally
        {
            _rwLock.ExitReadLock();
        }

        _logger.LogInformation("Deprioritizing endpoint for node {NodeId} (explicit signal ShutdownNode)",
            nodeId);

        return PessimizeEndpoint(endpointInfo);
    }

    // return needDiscovery 
    public bool PessimizeEndpoint(EndpointInfo endpointInfo)
    {
        var knownEndpoint = _sortedByPriorityEndpoints.FirstOrDefault(pe => endpointInfo.Endpoint.Equals(pe.Endpoint));

        if (knownEndpoint == null)
        {
            return false;
        }

        if (knownEndpoint.IsPessimized)
        {
            _logger.LogTrace("Endpoint {Endpoint} is already pessimized", endpointInfo.Endpoint);

            return false; // if we got a twice pessimized node, that is, the first time with an accurate need discovery 
        }

        _rwLock.EnterWriteLock();
        try
        {
            knownEndpoint.Pessimize();

            _sortedByPriorityEndpoints =
            [
                .._sortedByPriorityEndpoints
                    .OrderBy(priorityEndpoint => priorityEndpoint.Priority)
                    .ThenBy(priorityEndpoint => priorityEndpoint.Endpoint)
            ];

            var bestPriority = _sortedByPriorityEndpoints[0].Priority;
            var preferredEndpointCount = 0;
            var pessimizedCount = 0;

            foreach (var priorityEndpoint in _sortedByPriorityEndpoints)
            {
                if (priorityEndpoint.Priority == bestPriority)
                {
                    preferredEndpointCount++;
                }

                if (priorityEndpoint.IsPessimized)
                {
                    pessimizedCount++;
                }
            }

            _preferredEndpointCount = preferredEndpointCount;

            _logger.LogWarning(
                "Endpoint {Endpoint} was pessimized. New pessimization ratio: {PessimizedCount} / {EndpointsCount}",
                endpointInfo.Endpoint, pessimizedCount, _sortedByPriorityEndpoints.Count);

            return 100 * pessimizedCount > _sortedByPriorityEndpoints.Count * DiscoveryDegradationLimit;
        }
        finally
        {
            _rwLock.ExitWriteLock();
        }
    }
}

public record EndpointInfo(long NodeId, bool Ssl, string Host, uint Port, string LocationDc)
{
    internal string Endpoint { get; } = $"{(Ssl ? "https" : "http")}://{Host}:{Port}";

    internal int Priority { get; private set; }

    internal void Pessimize() => Priority = int.MaxValue;

    internal void ResetPriority() => Priority = 0;

    internal bool IsPessimized => Priority == int.MaxValue;
}
