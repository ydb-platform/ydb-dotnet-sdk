using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Threading.Channels;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Grpc.Net.Client;
using Moq;
using Xunit;
using Ydb.Discovery;
using Ydb.Sdk.Pool;
using EndpointInfo = Ydb.Discovery.EndpointInfo;
using GrpcStatusCode = Grpc.Core.StatusCode;

namespace Ydb.Sdk.Ado.Tests;

public class DriverDiscoveryTests
{
    private static readonly TimeSpan WaitTimeout = TimeSpan.FromSeconds(5);
    private static readonly ByteString H1 = ByteString.CopyFromUtf8("h1");
    private static readonly ByteString H2 = ByteString.CopyFromUtf8("h2");

    private static readonly Method<ListEndpointsRequest, ListEndpointsResponse> ListEndpoints = new(
        MethodType.Unary,
        "Ydb.Discovery.V1.DiscoveryService",
        "ListEndpoints",
        Marshallers.Create(request => request.ToByteArray(), ListEndpointsRequest.Parser.ParseFrom),
        Marshallers.Create(response => response.ToByteArray(), ListEndpointsResponse.Parser.ParseFrom)
    );

    private readonly DiscoveryServer _server = new();
    private readonly Mock<IChannelFactory<GrpcChannel>> _channelFactory = new();

    public DriverDiscoveryTests()
    {
        _channelFactory.Setup(factory => factory.CreateChannel(It.IsAny<string>()))
            .Returns((string endpoint) =>
                GrpcChannel.ForAddress(endpoint, new GrpcChannelOptions { HttpHandler = _server }));
    }

    [Fact]
    public async Task CreateInitialized_RunsFullDiscovery_AndAppliesEndpoints()
    {
        var driverTask = CreateDriver();

        var discovery = await _server.NextCall();
        Assert.Equal("/local", discovery.Request.Database);
        Assert.True(discovery.Request.SnapshotHash.IsEmpty);
        Assert.True(discovery.Deadline <= TimeSpan.FromSeconds(10));
        discovery.Reply(ByteString.Empty, 1, 2);

        await using var driver = await Owned(driverTask);
        await AssertRoutedTo(driver, 2);
    }

    [Fact]
    public async Task CreateInitialized_RetriesFailedDiscovery()
    {
        var driverTask = CreateDriver();

        (await _server.NextCall()).Fail(GrpcStatusCode.Unavailable);
        var retry = await _server.NextCall();
        Assert.True(retry.Request.SnapshotHash.IsEmpty);
        retry.Reply(ByteString.Empty, 1);

        await using var driver = await Owned(driverTask);
        await AssertRoutedTo(driver, 1);
    }

    [Fact]
    public async Task LongPoll_SendsSnapshotHash_AfterFullDiscovery()
    {
        await using var driver = await StartDriver(H1, 1);

        var poll = await _server.NextCall();
        Assert.Equal("/local", poll.Request.Database);
        Assert.Equal(H1, poll.Request.SnapshotHash);
        Assert.True(poll.Deadline > TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task LongPoll_KeepsSnapshotHash_WhenDeadlineIsExceeded()
    {
        await using var driver = await StartDriver(H1, 1);

        (await _server.NextCall()).Fail(GrpcStatusCode.DeadlineExceeded);

        Assert.Equal(H1, (await _server.NextCall()).Request.SnapshotHash);
    }

    [Fact]
    public async Task LongPoll_RunsFullDiscoveryAtOnce_WhenEndpointIsPessimizedDuringPoll()
    {
        await using var driver = await StartDriver(H1, 1, 2, 3);
        var poll = await _server.NextCall();

        driver.PessimizeNode(1);
        poll.Fail(GrpcStatusCode.DeadlineExceeded);

        Assert.True((await _server.NextCall()).Request.SnapshotHash.IsEmpty);
    }

    [Fact]
    public async Task LongPoll_AppliesChangedEndpoints_AndSendsNewSnapshotHash()
    {
        await using var driver = await StartDriver(H1, 1);

        (await _server.NextCall()).Reply(H2, 1, 2);

        Assert.Equal(H2, (await _server.NextCall()).Request.SnapshotHash);
        await AssertRoutedTo(driver, 2);
    }

    [Fact]
    public async Task LongPoll_RunsFullDiscoveryAtOnce_WhenServerAborts()
    {
        await using var driver = await StartDriver(H1, 1);

        (await _server.NextCall()).Reply(new Operations.Operation
            { Ready = true, Status = StatusIds.Types.StatusCode.Aborted });

        Assert.True((await _server.NextCall()).Request.SnapshotHash.IsEmpty);
    }

    [Fact]
    public async Task LongPoll_IsInterrupted_WhenMostEndpointsArePessimized()
    {
        await using var driver = await StartDriver(H1, 1, 2);
        var poll = await _server.NextCall();

        driver.PessimizeNode(1);
        driver.PessimizeNode(2);

        await poll.Aborted.WaitAsync(WaitTimeout);
        Assert.True((await _server.NextCall()).Request.SnapshotHash.IsEmpty);
    }

    [Fact]
    public async Task PeriodicDiscovery_StartsAtOnce_WhenMostEndpointsArePessimized()
    {
        await using var driver = await StartDriver(ByteString.Empty, 1, 2);

        driver.PessimizeNode(1);
        driver.PessimizeNode(2);

        Assert.True((await _server.NextCall()).Request.SnapshotHash.IsEmpty);
    }

    [Fact]
    public async Task DisposeAsync_CancelsRunningLongPoll()
    {
        var driver = await StartDriver(H1, 1);
        var poll = await _server.NextCall();

        await driver.DisposeAsync().AsTask().WaitAsync(WaitTimeout);

        await poll.Aborted.WaitAsync(WaitTimeout);
    }

    [Fact]
    public async Task DisposeAsync_StopsWaitingForPeriodicDiscovery()
    {
        var driver = await StartDriver(ByteString.Empty, 1);

        await driver.DisposeAsync().AsTask().WaitAsync(WaitTimeout);
    }

    private Task<Driver> CreateDriver() => Driver.CreateInitialized(
        new YdbConnectionStringBuilder("Host=localhost;Port=2136;Database=/local"),
        _channelFactory.Object
    );

    private async Task<Driver> StartDriver(ByteString snapshotHash, params long[] nodeIds)
    {
        var driverTask = CreateDriver();
        (await _server.NextCall()).Reply(snapshotHash, nodeIds);
        return await Owned(driverTask);
    }

    private static async Task<Driver> Owned(Task<Driver> driverTask)
    {
        var driver = await driverTask.WaitAsync(WaitTimeout);
        Assert.True(driver.RegisterOwner());
        return driver;
    }

    private async Task AssertRoutedTo(Driver driver, long nodeId)
    {
        var response = driver.UnaryCall(ListEndpoints, new ListEndpointsRequest(),
            new GrpcRequestSettings { NodeId = nodeId });

        (await _server.NextCall($"node-{nodeId}")).Reply(ByteString.Empty);
        await response.WaitAsync(WaitTimeout);
    }

    private sealed class DiscoveryServer : HttpMessageHandler
    {
        private readonly ConcurrentDictionary<string, Channel<Call>> _calls = new();

        public Task<Call> NextCall(string host = "localhost") =>
            Calls(host).Reader.ReadAsync().AsTask().WaitAsync(WaitTimeout);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            var body = await request.Content!.ReadAsByteArrayAsync(cancellationToken);
            var call = new Call(request, ListEndpointsRequest.Parser.ParseFrom(body.AsSpan(5)), cancellationToken);
            await Calls(request.RequestUri!.Host).Writer.WriteAsync(call, cancellationToken);

            return await call.Response.Task.WaitAsync(cancellationToken);
        }

        private Channel<Call> Calls(string host) => _calls.GetOrAdd(host, _ => Channel.CreateUnbounded<Call>());
    }

    private sealed class Call
    {
        private readonly HttpRequestMessage _request;
        private readonly TaskCompletionSource _aborted = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Call(HttpRequestMessage request, ListEndpointsRequest body, CancellationToken cancellationToken)
        {
            _request = request;
            Request = body;
            cancellationToken.Register(() => _aborted.TrySetResult());
        }

        public ListEndpointsRequest Request { get; }

        public TaskCompletionSource<HttpResponseMessage> Response { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Aborted => _aborted.Task;

        public TimeSpan Deadline
        {
            get
            {
                var timeout = _request.Headers.GetValues("grpc-timeout").Single();
                var value = long.Parse(timeout[..^1]);
                return timeout[^1] switch
                {
                    'H' => TimeSpan.FromHours(value),
                    'M' => TimeSpan.FromMinutes(value),
                    'S' => TimeSpan.FromSeconds(value),
                    _ => TimeSpan.FromMilliseconds(value)
                };
            }
        }

        public void Reply(ByteString snapshotHash, params long[] nodeIds)
        {
            var result = new ListEndpointsResult { SnapshotHash = snapshotHash };
            result.Endpoints.AddRange(nodeIds.Select(nodeId =>
                new EndpointInfo { NodeId = (uint)nodeId, Address = $"node-{nodeId}", Port = 2136 }));
            Reply(new Operations.Operation
                { Ready = true, Status = StatusIds.Types.StatusCode.Success, Result = Any.Pack(result) });
        }

        public void Reply(Operations.Operation operation)
        {
            var message = new ListEndpointsResponse { Operation = operation }.ToByteArray();

            var frame = new byte[5 + message.Length];
            BinaryPrimitives.WriteInt32BigEndian(frame.AsSpan(1), message.Length);
            message.CopyTo(frame, 5);
            Response.TrySetResult(Respond(frame, GrpcStatusCode.OK));
        }

        public void Fail(GrpcStatusCode status) => Response.TrySetResult(Respond([], status));

        private static HttpResponseMessage Respond(byte[] body, GrpcStatusCode status)
        {
            var content = new ByteArrayContent(body);
            content.Headers.ContentType = new MediaTypeHeaderValue("application/grpc");
            var response = new HttpResponseMessage(HttpStatusCode.OK)
                { Version = HttpVersion.Version20, Content = content };
            response.TrailingHeaders.Add("grpc-status", ((int)status).ToString());
            return response;
        }
    }
}
