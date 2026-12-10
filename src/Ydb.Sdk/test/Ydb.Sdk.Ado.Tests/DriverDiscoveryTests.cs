using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Threading.Channels;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Xunit;
using Ydb.Discovery;

namespace Ydb.Sdk.Ado.Tests;

public class DriverDiscoveryTests
{
    [Fact]
    public async Task Discovery_WhenLongPollDeadlineExceeded_RunsFullDiscovery()
    {
        var handler = new DiscoveryHandler();
        handler.Respond("h1");
        handler.RespondDeadlineExceeded();
        handler.Respond("h2");

        var driver = await Driver.CreateInitialized(
            new DriverConfig(false, "localhost", 2136, "/local") { HttpHandler = handler });
        driver.RegisterOwner();

        Assert.Equal(["", "h1", "", "h2"], await handler.WaitRequests(4));

        await driver.DisposeAsync();
        await handler.Cancelled.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task Discovery_WhenNodePessimizedDuringLongPoll_CancelsLongPollAndRunsFullDiscovery()
    {
        var handler = new DiscoveryHandler();
        handler.Respond("h1");

        var driver = await Driver.CreateInitialized(
            new DriverConfig(false, "localhost", 2136, "/local") { HttpHandler = handler });
        driver.RegisterOwner();

        Assert.Equal(["", "h1"], await handler.WaitRequests(2));

        handler.Respond("h2");
        driver.PessimizeNode(1);

        await handler.Cancelled.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(["", "h2"], await handler.WaitRequests(2));

        await driver.DisposeAsync();
    }

    private sealed class DiscoveryHandler : HttpMessageHandler
    {
        private readonly Channel<string> _requests = Channel.CreateUnbounded<string>();
        private readonly ConcurrentQueue<string?> _responses = new();
        private readonly TaskCompletionSource _cancelled = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Cancelled => _cancelled.Task;

        public void Respond(string snapshotHash) => _responses.Enqueue(snapshotHash);

        public void RespondDeadlineExceeded() => _responses.Enqueue(null);

        public async Task<string[]> WaitRequests(int count)
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var snapshotHashes = new string[count];
            for (var i = 0; i < count; i++)
            {
                snapshotHashes[i] = await _requests.Reader.ReadAsync(cts.Token);
            }

            return snapshotHashes;
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            var body = await request.Content!.ReadAsByteArrayAsync(cancellationToken);
            var listEndpointsRequest = ListEndpointsRequest.Parser.ParseFrom(body, 5, body.Length - 5);
            _requests.Writer.TryWrite(listEndpointsRequest.SnapshotHash.ToStringUtf8());

            if (!_responses.TryDequeue(out var snapshotHash))
            {
                try
                {
                    await Task.Delay(Timeout.Infinite, cancellationToken);
                }
                catch (OperationCanceledException)
                {
                    _cancelled.TrySetResult();
                    throw;
                }
            }

            var response = new HttpResponseMessage(HttpStatusCode.OK) { Version = HttpVersion.Version20 };
            if (snapshotHash == null)
            {
                response.Content = GrpcContent([]);
                response.Headers.Add("grpc-status", ((int)Grpc.Core.StatusCode.DeadlineExceeded).ToString());
                return response;
            }

            var listEndpointsResponse = new ListEndpointsResponse
            {
                Operation = new Ydb.Operations.Operation
                {
                    Ready = true,
                    Status = StatusIds.Types.StatusCode.Success,
                    Result = Any.Pack(new ListEndpointsResult
                    {
                        Endpoints = { new Discovery.EndpointInfo { Address = "localhost", Port = 2136, NodeId = 1 } },
                        SnapshotHash = ByteString.CopyFromUtf8(snapshotHash)
                    })
                }
            }.ToByteArray();

            var frame = new byte[5 + listEndpointsResponse.Length];
            BinaryPrimitives.WriteUInt32BigEndian(frame.AsSpan(1), (uint)listEndpointsResponse.Length);
            listEndpointsResponse.CopyTo(frame, 5);

            response.Content = GrpcContent(frame);
            response.TrailingHeaders.Add("grpc-status", ((int)Grpc.Core.StatusCode.OK).ToString());
            return response;
        }

        private static ByteArrayContent GrpcContent(byte[] body)
        {
            var content = new ByteArrayContent(body);
            content.Headers.ContentType = new MediaTypeHeaderValue("application/grpc");
            return content;
        }
    }
}
