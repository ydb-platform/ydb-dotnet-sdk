using Grpc.Core;
using Moq;
using Moq.Language;
using Xunit;
using Ydb.Issue;
using Ydb.Sdk.Ado;
using Ydb.Sdk.Auth;
using Ydb.Sdk.Topic.Writer;
using Ydb.Topic;
using Range = Moq.Range;

namespace Ydb.Sdk.Topic.Tests;

using WriterStream = IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>;
using FromClient = StreamWriteMessage.Types.FromClient;

public class WriterUnitTests
{
    private readonly IDriverFactoryMock _driverFactoryMock;
    private readonly Mock<WriterStream> _mockStream = new();
    private readonly Task<bool> _lastMoveNext;

    public WriterUnitTests()
    {
        var mockIDriver = new Mock<IDriver>();
        mockIDriver.Setup(driver => driver.BidirectionalStreamCall(
            It.IsAny<Method<FromClient, StreamWriteMessage.Types.FromServer>>(),
            It.IsAny<GrpcRequestSettings>())
        ).ReturnsAsync(_mockStream.Object);
        mockIDriver.Setup(driver => driver.LoggerFactory).Returns(Utils.LoggerFactory);
        mockIDriver.Setup(driver => driver.DisposeAsync())
            .Callback(() => mockIDriver.Setup(driver => driver.IsDisposed).Returns(true));

        _driverFactoryMock = new IDriverFactoryMock(mockIDriver, "Writer_Mock");

        var tcsLastMoveNext = new TaskCompletionSource<bool>();

        _lastMoveNext = tcsLastMoveNext.Task;
        _mockStream.Setup(stream => stream.RequestStreamComplete()).Returns(() =>
        {
            tcsLastMoveNext.TrySetResult(false);

            return Task.CompletedTask;
        });
    }

    private class FailSerializer : ISerializer<int>
    {
        public byte[] Serialize(int data) => throw new Exception("Some serialize exception");
    }

    [Fact]
    public async Task DisposeAsync_WhenInitializationCompletesLater_ClosesLateSession()
    {
        var initializing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var initialized = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var streamDisposed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _mockStream.Setup(stream => stream.Write(It.IsAny<FromClient>())).Returns(Task.CompletedTask);
        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .Returns(() =>
            {
                initializing.TrySetResult();
                return initialized.Task;
            })
            .Returns(_lastMoveNext);
        _mockStream.Setup(stream => stream.Current).Returns(new StreamWriteMessage.Types.FromServer
        {
            Status = StatusIds.Types.StatusCode.Success,
            InitResponse = new StreamWriteMessage.Types.InitResponse { SessionId = "late-session" }
        });
        _mockStream.Setup(stream => stream.Dispose()).Callback(() => streamDisposed.TrySetResult());
        var writer = new WriterBuilder<int>(_driverFactoryMock, "/late-session").Build();
        try
        {
            await initializing.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await writer.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            initialized.SetResult(true);
            await streamDisposed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            _mockStream.Verify(stream => stream.RequestStreamComplete(), Times.Once);
        }
        finally
        {
            initialized.TrySetResult(true);
            await _mockStream.Object.RequestStreamComplete();
            await writer.DisposeAsync();
            _mockStream.Object.Dispose();
        }
    }

    [Fact]
    public async Task WriteAsync_WhenSerializeThrowException_ThrowWriterException()
    {
        await using var writer = new WriterBuilder<int>(_driverFactoryMock, "/topic-1")
            { ProducerId = "producerId", Serializer = new FailSerializer() }.Build();

        _mockStream.Setup(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask);
        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(true)
            .Returns(_lastMoveNext);

        Assert.Equal("Error when serializing message data",
            (await Assert.ThrowsAsync<WriterException>(() => writer.WriteAsync(123))).Message);
    }

    /*
     * Performed invocations:

       Mock<IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>:1> (stream):

          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-2", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync() <- return false
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-2", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync() <- return true
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "1", "createdAt": "2024-12-03T10:46:43.954622Z", "data": "ZAAAAA==", "uncompressedSize": "4" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
     */
    [Fact]
    public async Task Initialize_WhenStreamClosedByServer_ShouldRetryInitializeAndReturnWrittenMessageStatus()
    {
        var taskNextComplete = new TaskCompletionSource<bool>();
        _mockStream.SetupSequence(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask)
            .Returns(Task.CompletedTask)
            .Returns(() =>
            {
                taskNextComplete.SetResult(true);
                return Task.CompletedTask;
            });
        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(false)
            .ReturnsAsync(true)
            .Returns(taskNextComplete.Task)
            .Returns(_lastMoveNext);

        SetupReadOneWriteAckMessage();

        await using var writer = new WriterBuilder<int>(_driverFactoryMock, "/topic-2")
            { ProducerId = "producerId" }.Build();

        Assert.Equal(PersistenceStatus.Written, (await writer.WriteAsync(100)).Status);

        // check attempt repeated!!!
        _mockStream.Verify(stream => stream.Write(It.IsAny<FromClient>()), Times.Exactly(3));
        _mockStream.Verify(stream => stream.MoveNextAsync(), Times.AtLeast(3));
        _mockStream.Verify(stream => stream.Current, Times.Exactly(2));
    }

    /*
     * Performed invocations:

       Mock<IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>:1> (stream):

          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-3", "producerId": "producerId" } }) <- YdbException
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-3", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync() <- return true
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync() <- return await write operation ValueTask
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "1", "createdAt": "2024-12-03T10:59:47.408712Z", "data": "YWJhY2FiYQ==", "uncompressedSize": "7" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync() <- sleep
     */
    [Fact]
    public async Task Initialize_WhenFailWriteMessage_ShouldRetryInitializeAndReturnWrittenMessageStatus()
    {
        var taskNextComplete = new TaskCompletionSource<bool>();
        _mockStream.SetupSequence(stream => stream.Write(It.IsAny<FromClient>()))
            .ThrowsAsync(new YdbException(new RpcException(Status.DefaultCancelled)))
            .Returns(Task.CompletedTask)
            .Returns(() =>
            {
                taskNextComplete.SetResult(true);
                return Task.CompletedTask;
            });
        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(true)
            .Returns(taskNextComplete.Task)
            .Returns(_lastMoveNext);

        SetupReadOneWriteAckMessage();

        await using var writer = new WriterBuilder<string>(_driverFactoryMock, "/topic-3")
            { ProducerId = "producerId" }.Build();

        Assert.Equal(PersistenceStatus.Written, (await writer.WriteAsync("abacaba")).Status);

        // check attempt repeated!!!
        _mockStream.Verify(stream => stream.Write(It.IsAny<FromClient>()), Times.Exactly(3));
        _mockStream.Verify(stream => stream.MoveNextAsync(),
            Times.Between(2, 3, Range.Inclusive)); // run processing ack may not be able to start on time 
        _mockStream.Verify(stream => stream.Current, Times.Exactly(2));
    }

    /*
     * Performed invocations:

       Mock<IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>:1> (stream):

          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-4", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync() <- throw exception
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-4", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "1", "createdAt": "2024-12-03T11:07:42.201080Z", "data": "YWJhY2FiYQ==", "uncompressedSize": "7" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
     */
    [Fact]
    public async Task Initialize_WhenFailMoveNextAsync_ShouldRetryInitializeAndReturnWrittenMessageStatus()
    {
        var taskNextComplete = new TaskCompletionSource<bool>();
        _mockStream.SetupSequence(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask)
            .Returns(Task.CompletedTask)
            .Returns(() =>
            {
                taskNextComplete.SetResult(true);
                return Task.CompletedTask;
            });
        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ThrowsAsync(new YdbException(
                new RpcException(new Status(Grpc.Core.StatusCode.DeadlineExceeded, "Some message"))))
            .ReturnsAsync(true)
            .Returns(taskNextComplete.Task)
            .Returns(_lastMoveNext);

        SetupReadOneWriteAckMessage();

        await using var writer = new WriterBuilder<string>(_driverFactoryMock, "/topic-4")
            { ProducerId = "producerId" }.Build();

        Assert.Equal(PersistenceStatus.Written, (await writer.WriteAsync("abacaba")).Status);

        // check attempt repeated!!!
        _mockStream.Verify(stream => stream.Write(It.IsAny<FromClient>()), Times.Exactly(3));
        _mockStream.Verify(stream => stream.MoveNextAsync(),
            Times.Between(3, 4, Range.Inclusive)); // run processing ack may not be able to start on time 
        _mockStream.Verify(stream => stream.Current, Times.Exactly(2));
    }

    /*
     * Performed invocations:

       Mock<IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>:1> (stream):

          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-5", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-5", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "1", "createdAt": "2024-12-03T11:42:03.516900Z", "data": "ewAAAAAAAAA=", "uncompressedSize": "8" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
     */
    [Fact]
    public async Task Initialize_WhenInitResponseStatusIsRetryable_ShouldRetryInitializeAndReturnWrittenMessageStatus()
    {
        var taskNextComplete = new TaskCompletionSource<bool>();
        _mockStream.SetupSequence(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask)
            .Returns(Task.CompletedTask)
            .Returns(() =>
            {
                taskNextComplete.SetResult(true);
                return Task.CompletedTask;
            });
        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(true)
            .ReturnsAsync(true)
            .Returns(taskNextComplete.Task)
            .Returns(_lastMoveNext);

        _mockStream.SetupSequence(stream => stream.Current)
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                Status = StatusIds.Types.StatusCode.BadSession,
                Issues = { new IssueMessage { Message = "Some message" } }
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                InitResponse = new StreamWriteMessage.Types.InitResponse
                    { LastSeqNo = 0, PartitionId = 1, SessionId = "SessionId" },
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                WriteResponse = new StreamWriteMessage.Types.WriteResponse
                {
                    PartitionId = 1,
                    Acks =
                    {
                        new StreamWriteMessage.Types.WriteResponse.Types.WriteAck
                        {
                            SeqNo = 1,
                            Written = new StreamWriteMessage.Types.WriteResponse.Types.WriteAck.Types.Written
                                { Offset = 0 }
                        }
                    }
                },
                Status = StatusIds.Types.StatusCode.Success
            });

        await using var writer = new WriterBuilder<long>(_driverFactoryMock, "/topic-5")
            { ProducerId = "producerId" }.Build();

        Assert.Equal(PersistenceStatus.Written, (await writer.WriteAsync(123L)).Status);

        // check attempt repeated!!!
        _mockStream.Verify(stream => stream.Write(It.IsAny<FromClient>()), Times.Exactly(3));
        _mockStream.Verify(stream => stream.MoveNextAsync(),
            Times.Between(3, 4, Range.Inclusive)); // run processing ack may not be able to start on time 
        _mockStream.Verify(stream => stream.Current, Times.Exactly(3));
    }

    [Fact]
    public async Task
        Initialize_WhenInitResponseStatusIsNotRetryable_ThrowWriterExceptionOnWriteAsyncAndStopInitializing()
    {
        _mockStream.Setup(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask);
        _mockStream.Setup(stream => stream.MoveNextAsync())
            .ReturnsAsync(true);
        _mockStream.Setup(stream => stream.Current)
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                Status = StatusIds.Types.StatusCode.SchemeError,
                Issues = { new IssueMessage { Message = "Topic not found" } }
            });

        await using var writer = new WriterBuilder<long>(_driverFactoryMock, "/topic-6")
            { ProducerId = "producerId" }.Build();

        Assert.Equal("Initialization failed! Status: SchemeError, Issues:\n[0] Fatal: Topic not found",
            (await Assert.ThrowsAsync<WriterException>(() => writer.WriteAsync(123L))).Message);
        Assert.Equal("Initialization failed! Status: SchemeError, Issues:\n[0] Fatal: Topic not found",
            (await Assert.ThrowsAsync<WriterException>(() => writer.WriteAsync(1L))).Message);

        // check not attempt repeated!!!
        _mockStream.Verify(stream => stream.Write(It.IsAny<FromClient>()), Times.Once);
        _mockStream.Verify(stream => stream.MoveNextAsync(), Times.Once);
    }

    [Fact]
    public async Task Initialize_WhenNotSupportedCodec_ThrowWriterExceptionOnWriteAsyncAndStopInitializing()
    {
        _mockStream.Setup(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask);
        _mockStream.Setup(stream => stream.MoveNextAsync())
            .ReturnsAsync(true);
        _mockStream.Setup(stream => stream.Current)
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                InitResponse = new StreamWriteMessage.Types.InitResponse
                {
                    LastSeqNo = 1, PartitionId = 1, SessionId = "SessionId",
                    SupportedCodecs = new SupportedCodecs { Codecs = { 2 /* Gzip */, 3 /* Lzop */ } }
                },
                Status = StatusIds.Types.StatusCode.Success
            });

        await using var writer = new WriterBuilder<long>(_driverFactoryMock, "/topic-7")
            { ProducerId = "producerId", Codec = Codec.Raw }.Build();

        Assert.Equal("Topic[Path=\"/topic-7\"] is not supported codec: Raw",
            (await Assert.ThrowsAsync<WriterException>(() => writer.WriteAsync(123L))).Message);

        // check not attempt repeated!!!
        _mockStream.Verify(stream => stream.Write(It.IsAny<FromClient>()), Times.Once);
        _mockStream.Verify(stream => stream.MoveNextAsync(), Times.Once);
    }

    /*
     * Performed invocations:

       Mock<IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>:1> (stream):

          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-8", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "1", "createdAt": "2024-12-03T12:44:23.276086Z", "data": "ZAAAAAAAAAA=", "uncompressedSize": "8" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-8", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "1", "createdAt": "2024-12-03T12:44:23.276086Z", "data": "ZAAAAAAAAAA=", "uncompressedSize": "8" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync() [Maybe]
     */
    [Fact]
    public async Task WriteAsync_WhenTransportExceptionOnWriteInWriterSession_ShouldReconnectAndReturnWriteResult()
    {
        var moveTcs = new TaskCompletionSource<bool>();
        var moveTcsRetry = new TaskCompletionSource<bool>();

        _mockStream.SetupSequence(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask)
            .Throws(() =>
            {
                moveTcs.SetResult(false);
                return new YdbException(new RpcException(Status.DefaultCancelled));
            })
            .Returns(Task.CompletedTask)
            .Returns(() =>
            {
                moveTcsRetry.SetResult(true);

                return Task.CompletedTask;
            });
        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(true)
            .Returns(moveTcs.Task)
            .ReturnsAsync(true)
            .Returns(moveTcsRetry.Task)
            .Returns(_lastMoveNext);
        _mockStream.SetupSequence(stream => stream.Current)
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                InitResponse = new StreamWriteMessage.Types.InitResponse
                    { LastSeqNo = 0, PartitionId = 1, SessionId = "SessionId" },
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                InitResponse = new StreamWriteMessage.Types.InitResponse
                    { LastSeqNo = 0, PartitionId = 1, SessionId = "SessionId" },
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                WriteResponse = new StreamWriteMessage.Types.WriteResponse
                {
                    PartitionId = 1,
                    Acks =
                    {
                        new StreamWriteMessage.Types.WriteResponse.Types.WriteAck
                        {
                            SeqNo = 1,
                            Written = new StreamWriteMessage.Types.WriteResponse.Types.WriteAck.Types.Written
                                { Offset = 0 }
                        }
                    }
                },
                Status = StatusIds.Types.StatusCode.Success
            });
        await using var writer = new WriterBuilder<long>(_driverFactoryMock, "/topic-8")
            { ProducerId = "producerId" }.Build();

        Assert.Equal(PersistenceStatus.Written, (await writer.WriteAsync(100L)).Status);
        _mockStream.Verify(stream => stream.Write(It.IsAny<FromClient>()), Times.Exactly(4));
        _mockStream.Verify(stream => stream.MoveNextAsync(), Times.Between(4, 5, Range.Inclusive));
        _mockStream.Verify(stream => stream.Current, Times.Exactly(3));
    }

    /*
     * Performed invocations:

       Mock<IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>:1> (stream):

          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-9", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync() <- transport exception
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-9", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync() <- return true
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync() <- return true after write message
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "1", "createdAt": "2024-12-03T14:06:06.408114Z", "data": "ZAAAAAAAAAA=", "uncompressedSize": "8" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync() [Maybe]
     */
    [Fact]
    public async Task WriteAsync_WhenTransportExceptionOnProcessingWriteAck_ShouldReconnectThenReturnWriteResult()
    {
        var moveTcs = new TaskCompletionSource<bool>();
        _mockStream.SetupSequence(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask)
            .Returns(Task.CompletedTask)
            .Returns(() =>
            {
                moveTcs.SetResult(true);
                return Task.CompletedTask;
            });
        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(true)
            .ThrowsAsync(new YdbException(new RpcException(Status.DefaultCancelled)))
            .ReturnsAsync(true)
            .Returns(moveTcs.Task) // retry init writer session
            .Returns(_lastMoveNext);
        _mockStream.SetupSequence(stream => stream.Current)
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                InitResponse = new StreamWriteMessage.Types.InitResponse
                    { LastSeqNo = 0, PartitionId = 1, SessionId = "SessionId" },
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                InitResponse = new StreamWriteMessage.Types.InitResponse
                    { LastSeqNo = 0, PartitionId = 1, SessionId = "SessionId" },
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                WriteResponse = new StreamWriteMessage.Types.WriteResponse
                {
                    PartitionId = 1,
                    Acks =
                    {
                        new StreamWriteMessage.Types.WriteResponse.Types.WriteAck
                        {
                            SeqNo = 1,
                            Written = new StreamWriteMessage.Types.WriteResponse.Types.WriteAck.Types.Written
                                { Offset = 0 }
                        }
                    }
                },
                Status = StatusIds.Types.StatusCode.Success
            });
        await using var writer = new WriterBuilder<long>(_driverFactoryMock, "/topic-9")
            { ProducerId = "producerId" }.Build();

        Assert.Equal(PersistenceStatus.Written, (await writer.WriteAsync(100L)).Status);

        _mockStream.Verify(stream => stream.Write(It.IsAny<FromClient>()), Times.Exactly(3));
        _mockStream.Verify(stream => stream.MoveNextAsync(), Times.Between(4, 5, Range.Inclusive));
        _mockStream.Verify(stream => stream.Current, Times.Exactly(3));
    }

    /*
     * Performed invocations:

       Mock<IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>:1> (stream):

          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-10", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-10", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "1", "createdAt": "2024-12-03T14:12:59.548210Z", "data": "ZAAAAAAAAAA=", "uncompressedSize": "8" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync() [Maybe]
     */
    [Fact]
    public async Task WriteAsync_WhenStreamIsClosingOnProcessingWriteAck_ShouldReconnectThenReturnWriteResult()
    {
        var moveTcs = new TaskCompletionSource<bool>();
        _mockStream.SetupSequence(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask)
            .Returns(Task.CompletedTask)
            .Returns(() =>
            {
                moveTcs.SetResult(true);
                return Task.CompletedTask;
            });
        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(true)
            .ReturnsAsync(false)
            .ReturnsAsync(true)
            .Returns(moveTcs.Task) // retry init writer session
            .Returns(_lastMoveNext);
        _mockStream.SetupSequence(stream => stream.Current)
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                InitResponse = new StreamWriteMessage.Types.InitResponse
                    { LastSeqNo = 0, PartitionId = 1, SessionId = "SessionId" },
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                InitResponse = new StreamWriteMessage.Types.InitResponse
                    { LastSeqNo = 0, PartitionId = 1, SessionId = "SessionId" },
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                WriteResponse = new StreamWriteMessage.Types.WriteResponse
                {
                    PartitionId = 1,
                    Acks =
                    {
                        new StreamWriteMessage.Types.WriteResponse.Types.WriteAck
                        {
                            SeqNo = 1,
                            Written = new StreamWriteMessage.Types.WriteResponse.Types.WriteAck.Types.Written
                                { Offset = 0 }
                        }
                    }
                },
                Status = StatusIds.Types.StatusCode.Success
            });

        await using var writer = new WriterBuilder<long>(_driverFactoryMock, "/topic-10")
            { ProducerId = "producerId" }.Build();


        Assert.Equal(PersistenceStatus.Written, (await writer.WriteAsync(100L)).Status);

        _mockStream.Verify(stream => stream.Write(It.IsAny<FromClient>()), Times.Exactly(3));
        _mockStream.Verify(stream => stream.MoveNextAsync(), Times.Between(4, 5, Range.Inclusive));
        _mockStream.Verify(stream => stream.Current, Times.Exactly(3));
    }

    [Fact]
    public async Task WriteAsync_WhenCancellationTokenIsClosed_ThrowCancellationException()
    {
        var cancellationTokenSource = new CancellationTokenSource();
        _mockStream.Setup(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask);
        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(true)
            .Returns(_lastMoveNext);
        SetupReadOneWriteAckMessage();

        await using var writer = new WriterBuilder<long>(_driverFactoryMock, "/topic-11")
            { ProducerId = "producerId" }.Build();

        var task = writer.WriteAsync(123L, cancellationTokenSource.Token);
        await cancellationTokenSource.CancelAsync();

        await Assert.ThrowsAsync<TaskCanceledException>(() => task);
    }

    [Fact]
    public async Task WriteAsync_WhenTaskIsAcceptedBeforeCancel_ReturnWrittenStatus()
    {
        var cancellationTokenSource = new CancellationTokenSource();
        var nextCompleted = new TaskCompletionSource<bool>();
        var writeRequestSent = new TaskCompletionSource();
        _mockStream.SetupSequence(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask) // init request
            .Returns(() =>
            {
                writeRequestSent.TrySetResult(); // the message has been enqueued to in-flight and sent
                return Task.CompletedTask;
            });
        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(true)
            .Returns(nextCompleted.Task)
            .Returns(_lastMoveNext);
        SetupReadOneWriteAckMessage();

        await using var writer = new WriterBuilder<long>(_driverFactoryMock, "/topic-12")
            { ProducerId = "producerId" }.Build();

        var task = writer.WriteAsync(123L, cancellationTokenSource.Token);
        await writeRequestSent.Task; // ensure the write request is sent before delivering its ack
        nextCompleted.SetResult(true);
        Assert.Equal(PersistenceStatus.Written, (await task).Status);
        await cancellationTokenSource.CancelAsync();
    }


    /*
     * Performed invocations:

       Mock<IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>:1> (stream):

          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-13", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "1", "createdAt": "2024-12-03T15:43:34.479478Z", "data": "ZAAAAAAAAAA=", "uncompressedSize": "8" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "2", "createdAt": "2024-12-03T15:43:34.481385Z", "data": "ZAAAAAAAAAA=", "uncompressedSize": "8" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "3", "createdAt": "2024-12-03T15:43:34.481425Z", "data": "ZAAAAAAAAAA=", "uncompressedSize": "8" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-13", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "3", "createdAt": "2024-12-03T15:43:34.481425Z", "data": "ZAAAAAAAAAA=", "uncompressedSize": "8" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
     */
    [Fact]
    public async Task WriteAsync_WhenInFlightBufferSendInInitialize_ReturnCompletedTasks()
    {
        var writeTcs1 = new TaskCompletionSource();
        var writeTcs2 = new TaskCompletionSource();
        var writeTcs3 = new TaskCompletionSource();
        var moveTcs = new TaskCompletionSource<bool>();
        var moveTcsRetry = new TaskCompletionSource<bool>();

        _mockStream.SetupSequence(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask)
            .Returns(() =>
            {
                writeTcs1.SetResult();
                return Task.CompletedTask;
            })
            .Returns(() =>
            {
                writeTcs2.SetResult();
                return Task.CompletedTask;
            })
            .Returns(() =>
            {
                writeTcs3.SetResult();
                return Task.CompletedTask;
            })
            .Returns(Task.CompletedTask)
            .Returns(() =>
            {
                moveTcsRetry.SetResult(true);
                return Task.CompletedTask;
            });

        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(true)
            .Returns(moveTcs.Task)
            .ReturnsAsync(true)
            .Returns(moveTcsRetry.Task)
            .Returns(_lastMoveNext);
        _mockStream.SetupSequence(stream => stream.Current)
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                InitResponse = new StreamWriteMessage.Types.InitResponse
                    { LastSeqNo = 0, PartitionId = 1, SessionId = "SessionId" },
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                InitResponse = new StreamWriteMessage.Types.InitResponse
                    { LastSeqNo = 2, PartitionId = 1, SessionId = "SessionId" },
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                WriteResponse = new StreamWriteMessage.Types.WriteResponse
                {
                    PartitionId = 1,
                    Acks =
                    {
                        new StreamWriteMessage.Types.WriteResponse.Types.WriteAck
                        {
                            SeqNo = 3,
                            Written = new StreamWriteMessage.Types.WriteResponse.Types.WriteAck.Types.Written
                                { Offset = 0 }
                        }
                    }
                },
                Status = StatusIds.Types.StatusCode.Success
            });
        await using var writer = new WriterBuilder<long>(_driverFactoryMock, "/topic-13")
            { ProducerId = "producerId" }.Build();

        var ctx = new CancellationTokenSource();
        var runTaskWithCancel = writer.WriteAsync(100L, ctx.Token);
        await writeTcs1.Task;
        await ctx.CancelAsync(); // reconnect write invoke cancel on cancellation token

        // ReSharper disable once MethodSupportsCancellation
        var runTask1 = writer.WriteAsync(100L);
        await writeTcs2.Task;

        // ReSharper disable once MethodSupportsCancellation
        var runTask2 = writer.WriteAsync(100);
        await writeTcs3.Task;

        moveTcs.SetResult(false); // Fail write ack stream => start reconnect

        await Assert.ThrowsAsync<TaskCanceledException>(() => runTaskWithCancel);
        Assert.Equal(PersistenceStatus.AlreadyWritten, (await runTask1).Status);
        Assert.Equal(PersistenceStatus.Written, (await runTask2).Status);

        _mockStream.Verify(stream => stream.Write(It.IsAny<FromClient>()), Times.Exactly(6));
        _mockStream.Verify(stream => stream.MoveNextAsync(), Times.Between(4, 5, Range.Inclusive));
        _mockStream.Verify(stream => stream.Current, Times.Exactly(3));
    }

    [Fact]
    public async Task WriteAsync_WhenWriterIsDisposed_ThrowWriterException()
    {
        _mockStream.SetupSequence(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask);
        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(true);
        SetupReadOneWriteAckMessage();

        var writer = new WriterBuilder<string>(_driverFactoryMock, "/topic-14")
            { ProducerId = "producerId" }.Build();
        await writer.DisposeAsync();

        Assert.Equal("Writer[TopicPath: /topic-14, ProducerId: producerId, Codec: Raw] is disposed",
            (await Assert.ThrowsAsync<WriterException>(() => writer.WriteAsync("abacaba"))).Message);
    }

    /*
     * Performed invocations:

       Mock<IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>:1> (stream):

          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "initRequest": { "path": "/topic-14", "producerId": "producerId" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.AuthToken
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.AuthToken
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "1", "createdAt": "2025-03-03T11:07:14.079309Z", "data": "ZAAAAAAAAAA=", "uncompressedSize": "8" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.AuthToken
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "updateTokenRequest": { "token": "Token2" } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "2", "createdAt": "2025-03-03T11:07:14.084021Z", "data": "ZAAAAAAAAAA=", "uncompressedSize": "8" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.AuthToken
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Write({ "writeRequest": { "messages": [ { "seqNo": "3", "createdAt": "2025-03-03T11:07:14.084187Z", "data": "ZAAAAAAAAAA=", "uncompressedSize": "8" } ], "codec": 1 } })
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.Current
          IBidirectionalStream<StreamWriteMessage.Types.FromClient, StreamWriteMessage.Types.FromServer>.MoveNextAsync()
     */
    [Fact]
    public async Task WriteAsync_WhenTokenIsUpdatedOneTime_SuccessUpdateToken()
    {
        var writeTcs1 = new TaskCompletionSource<bool>();
        var writeTcs2 = new TaskCompletionSource<bool>();
        var writeTcs3 = new TaskCompletionSource<bool>();

        _mockStream.SetupSequence(stream => stream.AuthToken())
            .ReturnsAsync("Token1")
            .ReturnsAsync("Token1")
            .ReturnsAsync("Token2")
            .ReturnsAsync("Token2");

        _mockStream.SetupSequence(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask)
            .Returns(() =>
            {
                writeTcs1.SetResult(true);
                return Task.CompletedTask;
            })
            .Returns(Task.CompletedTask) // send token update
            .Returns(() =>
            {
                writeTcs2.SetResult(true);
                return Task.CompletedTask;
            })
            .Returns(() =>
            {
                writeTcs3.SetResult(true);
                return Task.CompletedTask;
            });

        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(true)
            .Returns(writeTcs1.Task)
            .Returns(writeTcs2.Task)
            .Returns(writeTcs3.Task)
            .Returns(_lastMoveNext);

        SetupReadOneWriteAckMessage()
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                WriteResponse = new StreamWriteMessage.Types.WriteResponse
                {
                    PartitionId = 1,
                    Acks =
                    {
                        new StreamWriteMessage.Types.WriteResponse.Types.WriteAck
                        {
                            SeqNo = 2,
                            Written = new StreamWriteMessage.Types.WriteResponse.Types.WriteAck.Types.Written
                                { Offset = 2 }
                        }
                    }
                },
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                WriteResponse = new StreamWriteMessage.Types.WriteResponse
                {
                    PartitionId = 1,
                    Acks =
                    {
                        new StreamWriteMessage.Types.WriteResponse.Types.WriteAck
                        {
                            SeqNo = 3,
                            Written = new StreamWriteMessage.Types.WriteResponse.Types.WriteAck.Types.Written
                                { Offset = 3 }
                        }
                    }
                },
                Status = StatusIds.Types.StatusCode.Success
            });

        await using var writer = new WriterBuilder<long>(_driverFactoryMock, "/topic-15")
            { ProducerId = "producerId" }.Build();

        var writeTask1 = await writer.WriteAsync(100L);
        Assert.Equal(PersistenceStatus.Written, writeTask1.Status);

        var writeTask2 = await writer.WriteAsync(100);
        Assert.Equal(PersistenceStatus.Written, writeTask2.Status);

        var writeTask3 = await writer.WriteAsync(100);
        Assert.Equal(PersistenceStatus.Written, writeTask3.Status);

        _mockStream.Verify(stream => stream.MoveNextAsync(), Times.Between(4, 5, Range.Inclusive));
        _mockStream.Verify(stream => stream.Write(It.IsAny<FromClient>()), Times.Exactly(5));
        _mockStream.Verify(stream => stream.Write(It.Is<FromClient>(msg =>
            msg.UpdateTokenRequest != null &&
            msg.UpdateTokenRequest.Token == "Token2")));
    }

    [Fact]
    public async Task WriteAsync_WhenUpdateTokenResponseReceived_DoNotFailAndReturnWriteResult()
    {
        var writeTcs = new TaskCompletionSource<bool>();

        _mockStream.SetupSequence(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask)
            .Returns(() =>
            {
                writeTcs.SetResult(true);
                return Task.CompletedTask;
            });

        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(true)
            .Returns(writeTcs.Task)
            .ReturnsAsync(true)
            .Returns(_lastMoveNext);

        _mockStream.SetupSequence(stream => stream.Current)
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                InitResponse = new StreamWriteMessage.Types.InitResponse
                    { LastSeqNo = 0, PartitionId = 1, SessionId = "SessionId" },
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                UpdateTokenResponse = new UpdateTokenResponse(),
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                WriteResponse = new StreamWriteMessage.Types.WriteResponse
                {
                    PartitionId = 1,
                    Acks =
                    {
                        new StreamWriteMessage.Types.WriteResponse.Types.WriteAck
                        {
                            SeqNo = 1,
                            Written = new StreamWriteMessage.Types.WriteResponse.Types.WriteAck.Types.Written
                                { Offset = 0 }
                        }
                    }
                },
                Status = StatusIds.Types.StatusCode.Success
            });

        await using var writer = new WriterBuilder<long>(_driverFactoryMock, "/topic-17")
            { ProducerId = "producerId" }.Build();

        Assert.Equal(PersistenceStatus.Written, (await writer.WriteAsync(100L)).Status);

        _mockStream.Verify(stream => stream.Write(It.IsAny<FromClient>()), Times.Exactly(2));
        _mockStream.Verify(stream => stream.MoveNextAsync(), Times.Between(3, 4, Range.Inclusive));
        _mockStream.Verify(stream => stream.Current, Times.Exactly(3));
    }

    [Fact]
    public async Task DisposeAsync_WhenInFlightMessages_WaitingInFlightMessages()
    {
        var tcsDetectedWrite = new TaskCompletionSource();
        var writeTcs1 = new TaskCompletionSource<bool>();
        var moveTcsRetry = new TaskCompletionSource<bool>();

        _mockStream.SetupSequence(stream => stream.Write(It.IsAny<FromClient>()))
            .Returns(Task.CompletedTask)
            .Returns(() =>
            {
                tcsDetectedWrite.TrySetResult();
                return Task.CompletedTask;
            })
            .Returns(Task.CompletedTask)
            .Returns(() =>
            {
                moveTcsRetry.SetResult(true);
                return Task.CompletedTask;
            });
        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(true)
            .Returns(writeTcs1.Task)
            .ReturnsAsync(true)
            .Returns(moveTcsRetry.Task)
            .Returns(_lastMoveNext);

        _mockStream.SetupSequence(stream => stream.Current)
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                InitResponse = new StreamWriteMessage.Types.InitResponse
                    { LastSeqNo = 0, PartitionId = 1, SessionId = "SessionId" },
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                InitResponse = new StreamWriteMessage.Types.InitResponse
                    { LastSeqNo = 0, PartitionId = 1, SessionId = "SessionId" },
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                WriteResponse = new StreamWriteMessage.Types.WriteResponse
                {
                    PartitionId = 1,
                    Acks =
                    {
                        new StreamWriteMessage.Types.WriteResponse.Types.WriteAck
                        {
                            SeqNo = 1,
                            Written = new StreamWriteMessage.Types.WriteResponse.Types.WriteAck.Types.Written
                                { Offset = 0 }
                        }
                    }
                },
                Status = StatusIds.Types.StatusCode.Success
            });

        var writer = new WriterBuilder<long>(_driverFactoryMock, "/topic-16")
            { ProducerId = "producerId" }.Build();

        var writeTask1 = writer.WriteAsync(100L);

        await tcsDetectedWrite.Task;
        var disposedTask = writer.DisposeAsync();

        Assert.False(writeTask1.IsCompleted);
        Assert.False(disposedTask.IsCompleted);
        writeTcs1.TrySetException(new YdbException(
            new RpcException(new Status(Grpc.Core.StatusCode.DeadlineExceeded, "Some message"))));
        Assert.Equal("Writer[TopicPath: /topic-16, ProducerId: producerId, Codec: Raw] is disposed",
            (await Assert.ThrowsAsync<WriterException>(() => writer.WriteAsync(12))).Message);

        Assert.Equal(PersistenceStatus.Written, (await writeTask1).Status);

        Assert.Equal("Writer[TopicPath: /topic-16, ProducerId: producerId, Codec: Raw] is disposed",
            (await Assert.ThrowsAsync<WriterException>(() => writer.WriteAsync(12))).Message);

        await disposedTask;

        // idempotent
        await writer.DisposeAsync();
    }

    [Fact]
    public async Task WriteAsync_WhenCredentialsProviderFailsOnce_ReconnectsAndDeliversMessages()
    {
        var credentialsProvider = new Mock<ICredentialsProvider>();
        credentialsProvider.SetupSequence(provider => provider.GetAuthInfoAsync())
            .ReturnsAsync("token")
            .ThrowsAsync(new HttpRequestException("IAM is unavailable"))
            .ReturnsAsync("token")
            .ReturnsAsync("token")
            .ReturnsAsync("token");
        var authStream = new BidirectionalStream<FromClient, StreamWriteMessage.Types.FromServer>(
            null!, _ => { }, credentialsProvider.Object);
        _mockStream.Setup(stream => stream.AuthToken()).Returns(() => authStream.AuthToken());

        var firstSent = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondSent = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        _mockStream.Setup(stream => stream.Write(It.IsAny<FromClient>())).Returns((FromClient message) =>
        {
            if (message.WriteRequest != null)
            {
                (message.WriteRequest.Messages[0].SeqNo == 1 ? firstSent : secondSent).SetResult(true);
            }

            return Task.CompletedTask;
        });
        _mockStream.SetupSequence(stream => stream.MoveNextAsync())
            .ReturnsAsync(true)
            .Returns(_lastMoveNext)
            .ReturnsAsync(true)
            .Returns(firstSent.Task)
            .Returns(secondSent.Task)
            .Returns(_lastMoveNext);
        var initResponse = new StreamWriteMessage.Types.FromServer
        {
            InitResponse = new StreamWriteMessage.Types.InitResponse { SessionId = "SessionId" },
            Status = StatusIds.Types.StatusCode.Success
        };
        _mockStream.SetupSequence(stream => stream.Current)
            .Returns(initResponse)
            .Returns(initResponse)
            .Returns(Ack(1))
            .Returns(Ack(2));

        await using var writer = new WriterBuilder<int>(_driverFactoryMock, "/topic-credentials").Build();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        Assert.Equal(1, (await writer.WriteAsync(100, timeout.Token)).SeqNo);
        Assert.Equal(2, (await writer.WriteAsync(200, timeout.Token)).SeqNo);
        return;

        static StreamWriteMessage.Types.FromServer Ack(long seqNo)
        {
            return new StreamWriteMessage.Types.FromServer
            {
                WriteResponse = new StreamWriteMessage.Types.WriteResponse
                {
                    Acks =
                    {
                        new StreamWriteMessage.Types.WriteResponse.Types.WriteAck
                        {
                            SeqNo = seqNo,
                            Written = new StreamWriteMessage.Types.WriteResponse.Types.WriteAck.Types.Written()
                        }
                    }
                },
                Status = StatusIds.Types.StatusCode.Success
            };
        }
    }

    private ISetupSequentialResult<StreamWriteMessage.Types.FromServer> SetupReadOneWriteAckMessage() =>
        _mockStream.SetupSequence(stream => stream.Current)
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                InitResponse = new StreamWriteMessage.Types.InitResponse
                    { LastSeqNo = 0, PartitionId = 1, SessionId = "SessionId" },
                Status = StatusIds.Types.StatusCode.Success
            })
            .Returns(new StreamWriteMessage.Types.FromServer
            {
                WriteResponse = new StreamWriteMessage.Types.WriteResponse
                {
                    PartitionId = 1,
                    Acks =
                    {
                        new StreamWriteMessage.Types.WriteResponse.Types.WriteAck
                        {
                            SeqNo = 1,
                            Written = new StreamWriteMessage.Types.WriteResponse.Types.WriteAck.Types.Written
                                { Offset = 0 }
                        }
                    }
                },
                Status = StatusIds.Types.StatusCode.Success
            });
}
