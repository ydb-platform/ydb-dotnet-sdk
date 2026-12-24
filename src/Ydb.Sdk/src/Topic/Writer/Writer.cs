using System.Collections.Concurrent;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.Logging;
using Ydb.Sdk.Ado;
using Ydb.Sdk.Ado.Internal;
using Ydb.Sdk.Ado.RetryPolicy;
using Ydb.Topic;
using Ydb.Topic.V1;

namespace Ydb.Sdk.Topic.Writer;

using MessageData = StreamWriteMessage.Types.WriteRequest.Types.MessageData;
using MessageFromClient = StreamWriteMessage.Types.FromClient;
using MessageFromServer = StreamWriteMessage.Types.FromServer;
using WriterStream = IBidirectionalStream<
    StreamWriteMessage.Types.FromClient,
    StreamWriteMessage.Types.FromServer
>;

internal class Writer<TValue> : IWriter<TValue>, IWriterMetricsSource
{
    private readonly IDriverFactory _driverFactory;
    private readonly WriterConfig _config;
    private readonly ILogger<Writer<TValue>> _logger;
    private readonly ISerializer<TValue> _serializer;
    private readonly WriterMetricsReporter _metrics;
    private readonly GrpcRequestSettings _writerGrpcRequestSettings = new();
    private readonly ConcurrentQueue<MessageSending> _toSendBuffer = new();
    private readonly ConcurrentQueue<MessageSending> _inFlightMessages = new();
    private readonly CancellationTokenSource _disposeCts = new();
    private readonly SemaphoreSlim _sendInFlightMessagesSemaphoreSlim = new(1);
    private volatile TaskCompletionSource _tcsWakeUp = new();
    private volatile TaskCompletionSource _tcsBufferAvailableEvent = new();
    private volatile IWriteSession _session = DummyWriterSession.Instance;
    private volatile int _limitBufferMaxSize;
    private volatile bool _isStopped;

    private IDriver? _driver;

    internal Writer(IDriverFactory driverFactory, WriterConfig config, ISerializer<TValue> serializer)
    {
        _driverFactory = driverFactory;
        _config = config;
        _serializer = serializer;
        _limitBufferMaxSize = config.BufferMaxSize;
        _logger = _driverFactory.LoggerFactory.CreateLogger<Writer<TValue>>();
        _metrics = new WriterMetricsReporter(
            _driverFactory.Endpoint,
            _driverFactory.Database,
            _config.TopicPath,
            _config.WriterName,
            this);

        StartWriteWorker();
    }

    long IWriterMetricsSource.BufferUsed => (long)_config.BufferMaxSize - _limitBufferMaxSize;

    long IWriterMetricsSource.BufferLimit => _config.BufferMaxSize;

    long IWriterMetricsSource.OldestMessageTimestamp =>
        _inFlightMessages.TryPeek(out var message) ? message.SendTimestamp : 0;

    public Task<WriteResult> WriteAsync(TValue data, CancellationToken cancellationToken) =>
        WriteAsync(new Message<TValue>(data), cancellationToken);

    public async Task<WriteResult> WriteAsync(Message<TValue> message, CancellationToken cancellationToken)
    {
        TaskCompletionSource<WriteResult> tcs = new();
        await using var registrationUserCancellationTokenRegistration = cancellationToken.Register(
            () => tcs.TrySetCanceled(), useSynchronizationContext: false
        ).ConfigureAwait(false);
        var writerDisposedCancellationTokenRegistration = _disposeCts.Token.Register(
            () => tcs.TrySetException(new WriterException($"Writer[{_config}] is disposed")),
            useSynchronizationContext: false
        );
        await using var _ = writerDisposedCancellationTokenRegistration.ConfigureAwait(false);

        byte[] data;
        try
        {
            data = _serializer.Serialize(message.Data);
        }
        catch (Exception e)
        {
            throw new WriterException("Error when serializing message data", e);
        }

        var messageData = new MessageData
        {
            Data = ByteString.CopyFrom(data),
            CreatedAt = Timestamp.FromDateTime(message.Timestamp.ToUniversalTime()),
            UncompressedSize = data.Length
        };
        foreach (var metadata in message.Metadata)
        {
            messageData.MetadataItems.Add(new MetadataItem
                { Key = metadata.Key, Value = ByteString.CopyFrom(metadata.Value) });
        }

        long bufferWaitTimestamp = 0;
        while (true)
        {
            var curLimitBufferSize = _limitBufferMaxSize;

            if ( // sending one biggest message anyway
                (curLimitBufferSize == _config.BufferMaxSize && data.Length > curLimitBufferSize)
                || curLimitBufferSize >= data.Length)
            {
                if (Interlocked.CompareExchange(ref _limitBufferMaxSize,
                        curLimitBufferSize - data.Length, curLimitBufferSize) == curLimitBufferSize)
                {
                    _toSendBuffer.Enqueue(
                        new MessageSending(messageData, tcs, writerDisposedCancellationTokenRegistration)
                    );
                    _metrics.ReportSending();
                    _metrics.ReportSendingBytes(data.Length);
                    _metrics.ReportBufferWaitDuration(bufferWaitTimestamp);
                    WakeUpWorker();

                    break;
                }

                // Next try on race condition
                continue;
            }

            _logger.LogWarning(
                "Buffer overflow: the data size [{DataLength}] exceeds the current buffer limit ({CurLimitBufferSize}) [BufferMaxSize = {BufferMaxSize}]",
                data.Length, curLimitBufferSize, _config.BufferMaxSize);

            try
            {
                if (bufferWaitTimestamp == 0)
                {
                    bufferWaitTimestamp = WriterMetricsReporter.ReportBufferWaitStart();
                }

                await WaitBufferAvailable(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                throw new WriterException("Buffer overflow");
            }
        }

        try
        {
            var writeResult = await tcs.Task.ConfigureAwait(false);

            return writeResult;
        }
        finally
        {
            Interlocked.Add(ref _limitBufferMaxSize, data.Length);

            _tcsBufferAvailableEvent.TrySetResult();
        }
    }

    private async Task WaitBufferAvailable(CancellationToken cancellationToken)
    {
        var tcsBufferAvailableEvent = _tcsBufferAvailableEvent;

        await tcsBufferAvailableEvent.Task.WaitAsync(cancellationToken).ConfigureAwait(false);

        Interlocked.CompareExchange(
            ref _tcsBufferAvailableEvent,
            new TaskCompletionSource(),
            tcsBufferAvailableEvent
        );
    }

    private async void StartWriteWorker()
    {
        try
        {
            while (!_disposeCts.IsCancellationRequested)
            {
                try
                {
                    _driver = await PoolManager.GetDriver(_driverFactory).ConfigureAwait(false);
                    break;
                }
                catch (Exception e)
                {
                    _session = new NotStartedWriterSession("Driver initialization failed.", e);

                    _logger.LogError(e, "Driver initialization failed, retrying...");
                }
            }

            await Initialize().ConfigureAwait(false);

            try
            {
                while (!_disposeCts.IsCancellationRequested)
                {
                    await _tcsWakeUp.Task.WaitAsync(_disposeCts.Token).ConfigureAwait(false);
                    _tcsWakeUp = new TaskCompletionSource();

                    if (_toSendBuffer.IsEmpty)
                    {
                        continue;
                    }

                    await _sendInFlightMessagesSemaphoreSlim.WaitAsync(_disposeCts.Token).ConfigureAwait(false);
                    try
                    {
                        if (_session.IsActive)
                        {
                            await _session.Write(_toSendBuffer).ConfigureAwait(false);
                        }
                    }
                    finally
                    {
                        _sendInFlightMessagesSemaphoreSlim.Release();
                    }
                }
            }
            catch (OperationCanceledException)
            {
                _logger.LogInformation("WriteWorker[{WriterConfig}] is disposed", _config);
            }
        }
        catch (Exception e)
        {
            _logger.LogCritical(e, "WriteWorker[{WriterConfig}] has unhandled exception! Bug report!", _config);
        }
    }

    private void WakeUpWorker() => _tcsWakeUp.TrySetResult();

    private void Reconnect(StatusCode statusCode)
    {
        if (_isStopped)
        {
            _logger.LogDebug("Reconnect Writer[{WriterConfig}] is stopped because it has been disposed", _config);

            return;
        }

        _metrics.ReportSessionError(statusCode);
        _ = Task.Run(Initialize);
    }

    private async Task Initialize()
    {
        _session = DummyWriterSession.Instance;

        try
        {
            _logger.LogInformation("Writer session initialization started. WriterConfig: {WriterConfig}", _config);

            var stream =
                await _driver!.BidirectionalStreamCall(TopicService.StreamWriteMethod, _writerGrpcRequestSettings)
                    .ConfigureAwait(false);

            var initRequest = new StreamWriteMessage.Types.InitRequest { Path = _config.TopicPath };
            if (_config.ProducerId != null)
            {
                initRequest.ProducerId = _config.ProducerId;
            }

            if (_config.PartitionId != null)
            {
                initRequest.PartitionId = _config.PartitionId.Value;
            }

            _logger.LogDebug("Sending initialization request for the write stream: {InitRequest}", initRequest);

            await stream.Write(new MessageFromClient { InitRequest = initRequest }).ConfigureAwait(false);
            if (!await stream.MoveNextAsync().ConfigureAwait(false))
            {
                _logger.LogError("Stream unexpectedly closed by YDB server. Current InitRequest: {initRequest}",
                    initRequest);

                Reconnect(StatusCode.Unspecified);

                return;
            }

            var receivedInitMessage = stream.Current;

            if (receivedInitMessage.Status.IsNotSuccess())
            {
                var initException = YdbException.FromServer(receivedInitMessage.Status, receivedInitMessage.Issues);
                var statusMessage = initException.Message;

                if (YdbRetryPolicy.IdempotenceDefault.GetNextDelay(initException, attempt: 1) is not null)
                {
                    _logger.LogError("Writer initialization failed to start. {StatusMessage}", statusMessage);

                    Reconnect(initException.Code);
                }
                else
                {
                    _logger.LogCritical("Writer initialization failed to start. {StatusMessage}", statusMessage);

                    _metrics.ReportSessionError(initException.Code, retry: false);
                    _session = new NotStartedWriterSession($"Initialization failed! {statusMessage}");
                }

                return;
            }

            var initResponse = receivedInitMessage.InitResponse;

            _logger.LogDebug("Received a response for the initialization request on the writer stream: {InitResponse}",
                initResponse);

            if (initResponse.SupportedCodecs != null &&
                !initResponse.SupportedCodecs.Codecs.Contains((int)_config.Codec))
            {
                _logger.LogCritical(
                    "Writer initialization failed to start. Reason: topic[Path=\"{TopicPath}\"] is not supported codec {Codec}",
                    _config.TopicPath, _config.Codec);

                _session = new NotStartedWriterSession(
                    $"Topic[Path=\"{_config.TopicPath}\"] is not supported codec: {_config.Codec}");
                return;
            }

            await _sendInFlightMessagesSemaphoreSlim.WaitAsync().ConfigureAwait(false);
            try
            {
                var copyInFlightMessages = new ConcurrentQueue<MessageSending>();
                var lastSeqNo = initResponse.LastSeqNo;

                while (_inFlightMessages.TryDequeue(out var sendData))
                {
                    if (lastSeqNo >= sendData.MessageData.SeqNo)
                    {
                        _logger.LogWarning(
                            "Message[SeqNo={SeqNo}] has been skipped because its sequence number " +
                            "is less than or equal to the last processed server's SeqNo[{LastSeqNo}]",
                            sendData.MessageData.SeqNo, lastSeqNo);

                        _metrics.ReportWritten();
                        _metrics.ReportMessageAckDuration(sendData.SendTimestamp);
                        sendData.Tcs.TrySetResult(WriteResult.Skipped);

                        continue;
                    }


                    // Calculate the next sequence number from the calculated previous messages.
                    lastSeqNo = Math.Max(lastSeqNo, sendData.MessageData.SeqNo);

                    copyInFlightMessages.Enqueue(sendData);
                }

                var newSession = new WriterSession(
                    config: _config,
                    stream: stream,
                    lastSeqNo: lastSeqNo,
                    sessionId: initResponse.SessionId,
                    reconnect: Reconnect,
                    await stream.AuthToken().ConfigureAwait(false),
                    logger: _logger,
                    inFlightMessages: _inFlightMessages,
                    metrics: _metrics
                );

                if (!copyInFlightMessages.IsEmpty)
                {
                    await newSession.Write(copyInFlightMessages)
                        .ConfigureAwait(false); // retry prev in flight messages    
                }

                Interlocked.Exchange(ref _session, newSession);
                if (_disposeCts.IsCancellationRequested)
                {
                    await Interlocked.Exchange(ref _session, DummyWriterSession.Instance)
                        .DisposeAsync().ConfigureAwait(false);
                    return;
                }

                WakeUpWorker(); // attempt send buffer     
            }
            finally
            {
                _sendInFlightMessagesSemaphoreSlim.Release();
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("Initialize writer is canceled because it has been disposed");
        }
        catch (Exception e)
        {
            _logger.LogError(e, "Error on creating WriterSession");

            Reconnect(e is YdbException ydbException ? ydbException.Code : StatusCode.Unspecified);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposeCts.IsCancellationRequested)
        {
            return;
        }

        await _sendInFlightMessagesSemaphoreSlim.WaitAsync().ConfigureAwait(false);
        try
        {
            _logger.LogDebug("Signaling cancellation token to stop writing new messages");

            _disposeCts.Cancel();
        }
        finally
        {
            _sendInFlightMessagesSemaphoreSlim.Release();
        }

        _logger.LogDebug("Writer[{WriterConfig}] is waiting for all in-flight messages to complete...", _config);

        foreach (var inFlightMessage in _inFlightMessages)
        {
            try
            {
                await inFlightMessage.Tcs.Task.ConfigureAwait(false);
            }
            catch (Exception e)
            {
                _logger.LogError(e, "Error occurred while waiting for in-flight message SeqNo: {SeqNo}",
                    inFlightMessage.MessageData.SeqNo);
            }
        }

        _isStopped = true;

        try
        {
            await Interlocked.Exchange(ref _session, DummyWriterSession.Instance)
                .DisposeAsync().ConfigureAwait(false);
            if (_driver != null)
            {
                await _driver.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _metrics.Dispose();
        }

        _logger.LogInformation("Writer[{WriterConfig}] is disposed", _config);
    }
}

internal record MessageSending(
    MessageData MessageData,
    TaskCompletionSource<WriteResult> Tcs,
    CancellationTokenRegistration DisposedCtr
)
{
    internal long SendTimestamp { get; } = WriterMetricsReporter.ReportMessageSendStart();
}

internal interface IWriteSession : IAsyncDisposable
{
    Task Write(ConcurrentQueue<MessageSending> toSendBuffer);

    bool IsActive { get; }
}

internal class NotStartedWriterSession : IWriteSession
{
    private readonly WriterException _reasonException;

    public NotStartedWriterSession(string reasonExceptionMessage)
    {
        _reasonException = new WriterException(reasonExceptionMessage);
    }

    public NotStartedWriterSession(string reasonExceptionMessage, Exception innerException)
    {
        _reasonException = new WriterException(reasonExceptionMessage, innerException);
    }

    public Task Write(ConcurrentQueue<MessageSending> toSendBuffer)
    {
        while (toSendBuffer.TryDequeue(out var messageSending))
        {
            messageSending.Tcs.TrySetException(_reasonException);
        }

        return Task.CompletedTask;
    }

    public bool IsActive => true;

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}

internal class DummyWriterSession : IWriteSession
{
    internal static readonly DummyWriterSession Instance = new();

    private DummyWriterSession()
    {
    }

    public Task Write(ConcurrentQueue<MessageSending> toSendBuffer) => Task.CompletedTask;

    public bool IsActive => false;

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}

internal class WriterSession : TopicSession<MessageFromClient, MessageFromServer>, IWriteSession
{
    private readonly WriterConfig _config;
    private readonly ConcurrentQueue<MessageSending> _inFlightMessages;
    private readonly Task _processingResponseStream;
    private readonly WriterMetricsReporter _metrics;

    private long _seqNum;

    public WriterSession(
        WriterConfig config,
        WriterStream stream,
        long lastSeqNo,
        string sessionId,
        Action<StatusCode> reconnect,
        string? lastToken,
        ILogger logger,
        ConcurrentQueue<MessageSending> inFlightMessages,
        WriterMetricsReporter metrics
    ) : base(
        stream,
        logger,
        sessionId,
        reconnect,
        lastToken
    )
    {
        _config = config;
        _inFlightMessages = inFlightMessages;
        _metrics = metrics;
        Volatile.Write(ref _seqNum, lastSeqNo); // happens-before for Volatile.Read

        _processingResponseStream = RunProcessingWriteAck();
    }

    public async Task Write(ConcurrentQueue<MessageSending> toSendBuffer)
    {
        try
        {
            var writeMessage = new StreamWriteMessage.Types.WriteRequest
            {
                Codec = (int)_config.Codec
            };

            var currentSeqNum = Volatile.Read(ref _seqNum);

            while (toSendBuffer.TryDequeue(out var sendData))
            {
                if (sendData.Tcs.Task.IsFaulted)
                {
                    Logger.LogWarning("Message[SeqNo={SeqNo}] is cancelled", sendData.MessageData.SeqNo);

                    continue;
                }

                sendData.DisposedCtr.Unregister();

                var messageData = sendData.MessageData;

                if (messageData.SeqNo == 0)
                {
                    messageData.SeqNo = ++currentSeqNum;
                }

                writeMessage.Messages.Add(messageData);
                _inFlightMessages.Enqueue(sendData);
            }

            Volatile.Write(ref _seqNum, currentSeqNum);
            await SendMessage(new MessageFromClient { WriteRequest = writeMessage }).ConfigureAwait(false);
        }
        catch (YdbException e)
        {
            Logger.LogError(e, "WriterSession[{SessionId}] have error on Write, last SeqNo={SeqNo}",
                SessionId, Volatile.Read(ref _seqNum));

            ReconnectSession(e.Code);
        }
    }

    private async Task RunProcessingWriteAck()
    {
        try
        {
            Logger.LogInformation("WriterSession[{SessionId}] is running processing writeAck", SessionId);

            while (await Stream.MoveNextAsync().ConfigureAwait(false))
            {
                var messageFromServer = Stream.Current;

                if (messageFromServer.Status.IsNotSuccess())
                {
                    Logger.LogError(
                        "WriterSession[{SessionId}] received unsuccessful status while processing writeAck: {Status}",
                        SessionId, messageFromServer.Status.Code().ToMessage(messageFromServer.Issues));
                    ReconnectSession(messageFromServer.Status.Code());
                    return;
                }

                switch (messageFromServer.ServerMessageCase)
                {
                    case MessageFromServer.ServerMessageOneofCase.UpdateTokenResponse:
                        Logger.LogDebug("Successfully processed update token response");
                        break;
                    case MessageFromServer.ServerMessageOneofCase.WriteResponse:
                        foreach (var ack in messageFromServer.WriteResponse.Acks)
                        {
                            if (!_inFlightMessages.TryPeek(out var messageFromClient))
                            {
                                Logger.LogCritical(
                                    "No client message was found upon receipt of an acknowledgement: {WriteAck}",
                                    ack);

                                break;
                            }

                            if (messageFromClient.MessageData.SeqNo > ack.SeqNo)
                            {
                                Logger.LogCritical(
                                    """
                                    The sequence number of the client's message in the queue is greater than the server's write acknowledgment number. 
                                    Skipping the WriteAck... 
                                    Client SeqNo: {SeqNo}, WriteAck: {WriteAck}
                                    """,
                                    messageFromClient.MessageData.SeqNo, ack);

                                continue;
                            }

                            if (messageFromClient.MessageData.SeqNo < ack.SeqNo)
                            {
                                Logger.LogCritical(
                                    """
                                    The sequence number of the client's message in the queue is less than the server's write acknowledgment number. 
                                    Completing task on exception...
                                    Client SeqNo: {SeqNo}, WriteAck: {WriteAck}
                                    """,
                                    messageFromClient.MessageData.SeqNo, ack);

                                messageFromClient.Tcs.TrySetException(new WriterException(
                                    $"Client SeqNo[{messageFromClient.MessageData.SeqNo}] is less then server's WriteAck[{ack}]"));
                            }
                            else
                            {
                                var writeResult = new WriteResult(ack);
                                _metrics.ReportWritten();
                                _metrics.ReportMessageAckDuration(messageFromClient.SendTimestamp);
                                messageFromClient.Tcs.TrySetResult(writeResult);
                            }

                            _inFlightMessages.TryDequeue(out _); // Dequeue 
                        }

                        break;
                    case MessageFromServer.ServerMessageOneofCase.None:
                        Logger.LogWarning("WriterSession[{SessionId}] received response without payload", SessionId);
                        break;
                    case MessageFromServer.ServerMessageOneofCase.InitResponse:
                    default:
                        Logger.LogWarning(
                            "WriterSession[{SessionId}] received unexpected message type while processing writeAck: {ServerMessageCase}",
                            SessionId, messageFromServer.ServerMessageCase);
                        break;
                }
            }

            Logger.LogInformation("WriterSession[{SessionId}]: ResponseStream is closed", SessionId);
        }
        catch (YdbException e)
        {
            Logger.LogError(e, "WriterSession[{SessionId}] have error on processing writeAck", SessionId);

            ReconnectSession(e.Code);
        }
        catch (Exception e)
        {
            Logger.LogError(e, "WriterSession[{SessionId}] have error on processing writeAck", SessionId);
        }
        finally
        {
            ReconnectSession();
        }
    }

    protected override MessageFromClient GetSendUpdateTokenRequest(string token) =>
        new()
        {
            UpdateTokenRequest = new UpdateTokenRequest
            {
                Token = token
            }
        };

    public override async ValueTask DisposeAsync()
    {
        try
        {
            Logger.LogDebug("WriterSession[{SessionId}]: start dispose process", SessionId);

            await Stream.RequestStreamComplete().ConfigureAwait(false);
            await _processingResponseStream.ConfigureAwait(false);
        }
        catch (Exception e)
        {
            Logger.LogError(e, "WriterSession[{SessionId}]: error on disposing", SessionId);
        }
        finally
        {
            Stream.Dispose();
        }
    }
}
