using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.Extensions.Logging;
using Ydb.Sdk.Ado;
using Ydb.Sdk.Pool;

namespace Ydb.Sdk.Transport;

internal class DirectGrpcChannelDriver(YdbConnectionStringBuilder settings)
    : BaseDriver<GrpcChannel>(settings, new GrpcChannelFactory(settings),
        settings.LoggerFactory.CreateLogger<DirectGrpcChannelDriver>())
{
    protected override EndpointInfo GetEndpoint(long nodeId) => EndpointInfo;

    protected override void OnRpcError(EndpointInfo endpointInfo, RpcException e)
    {
        var status = e.Status;

        Logger.LogWarning("gRPC error {StatusCode}[{Detail}] on fixed channel {Endpoint}",
            status.StatusCode, status.Detail, endpointInfo.Endpoint);
    }
}
