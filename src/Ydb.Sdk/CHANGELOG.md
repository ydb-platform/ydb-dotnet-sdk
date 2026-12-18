## v0.38.2

- Feat ADO.NET: `YdbDataReader` supports `GetColumnSchema()` and `GetSchemaTable()`.
- Feat Discovery: endpoint discovery uses long polling when the server supports it, so topology changes are applied without
  waiting for the next periodic discovery.
- Dev: updated Ydb.Protos to 1.4.2.
- **Breaking Change** ADO.NET: caller-cancelled mid-stream `ReadAsync` and `NextResultAsync` operations now throw
  `OperationCanceledException` instead of `YdbException` with `StatusCode.ClientTransportCancelled`.

## v0.38.1

- Fix ADO.NET: the default `ydb.query.session.pool.name` metric attribute no longer contains the password from the
  connection string.
- Fix Topic Reader: return the read budget of buffered messages dropped after their partition session stops, so the
  reader no longer stalls forever after repeated partition rebalances.
- Fix Topic Reader: `CommitAsync` called at the moment the server stops the partition session no longer hangs forever;
  it fails with `ReaderException` like any commit to a stopped partition session.

## v0.38.0

- Feat ADO.NET: `YdbDataReader.RecordsAffected` returns the server's affected-row count for `ExecuteNonQuery`
  and for readers from `YdbCommand.CollectAffectedRows`; it used to always return `-1`. The count is the sum of
  logical base-table rows the server reports; it is `-1` when the server reports none.
- Fix ADO.NET: connection validation rejects only explicitly closed connections and lets operations
  on broken sessions follow normal execution without reopening them.
- Feat Topic Reader metrics: add the `topic` attribute to `ydb.topic.reader.commit_offset.lag.max`, reporting the maximum
  commit offset gap per topic.
- Feat Topic Reader metrics: add the `topic` attribute to `ydb.topic.reader.partition_session.count`.
- Fix ADO.NET: `YdbTransaction.Release` and `ReleaseAsync` throw `NotSupportedException`, like `Save` and
  `Rollback(string)`, since `SupportsSavepoints` is false; they used to report success.
- **Breaking Change** ADO.NET: `YdbParameter.ParameterName` returns the name as it was set (`name`, `@name` or `$name`)
  instead of rewriting it to `$name`; the parameter is still bound as `$name`, and `YdbParameterCollection.IndexOf` and
  `Contains` find it by any of the three forms.
- Fix ADO.NET: `YdbDataReader.GetOrdinal` falls back to a case-insensitive match when no column name matches exactly,
  as `IDataRecord.GetOrdinal` specifies; it used to throw `IndexOutOfRangeException`.
- Fix ADO.NET: `CommandBehavior.CloseConnection` closes the connection when the `YdbDataReader` is closed; the
  behavior used to be ignored.
- **Breaking Change** ADO.NET: renamed `StatusCode.ClientCancelled` to `StatusCode.StreamCancelled` for closing an
  unfinished query stream; this status is never retried. Renamed the corresponding `ydb.query.session.closed` reason
  from `client_cancelled` to `stream_cancelled`.
- Fix ADO.NET/EF Core retries: gRPC `CANCELLED` now maps to `StatusCode.ClientTransportCancelled` and is retried only
  for idempotent operations within the configured attempt and backoff limits. It retires the session with reason
  `transport_error`.
- Fix ADO.NET: a non-throwing close of an unfinished query reader no longer reports `ydb.client.operation.failed`.
  Closing an unfinished stream in an active transaction throws `YdbException` with `StatusCode.StreamCancelled`.
- Feat ADO.NET: support `TransactionMode.StrictSerializableRw` and optional virtual
  commit timestamps through `YdbTransaction`, including successful `CommitAsync`.
- Feat ADO.NET: configure query statistics with the ADO `StatsMode` enum and read
  `YdbDataReader.QueryStats`. The reader also exposes an optional `SnapshotTimestamp`.

## v0.37.0

- Fix ADO.NET: `GetSchema("Columns")` and `GetSchema("TablesWithStats")` no longer fail with `SchemeError` when a listed table is dropped concurrently; such a table is left out of the result ([#687](https://github.com/ydb-platform/ydb-dotnet-sdk/issues/687)).
- Fix Topic Reader: merge batches from different producers into one batch per partition.
- **Breaking Change**: removed `BatchMessages.ProducerId`; use `Message.ProducerId`.
- Dev: bumped the metrics observability-chain minor version in `x-ydb-sdk-build-info` from
  `ydb-sdk-metrics/0.2.0` to `ydb-sdk-metrics/0.3.0`.

## v0.36.0

- Fix Topic Reader: do not send redundant commit requests for already committed offsets or closed partition sessions.
- Fix Topic Reader: close a session that finishes initialization after the reader has been disposed.
- Fix Topic Writer: close a session that finishes initialization after the writer has been disposed.
- Dev: bumped the metrics observability-chain minor version in `x-ydb-sdk-build-info` from
  `ydb-sdk-metrics/0.1.0` to `ydb-sdk-metrics/0.2.0`.
- Feat Topic Reader metrics: added the following instruments to the `Ydb.Sdk.Topic` meter. Metric names below omit the
  common `ydb.topic.reader.` prefix.

  | Metric                         | Instrument      | Unit        | Additional attributes                         | Description                                       |
  |--------------------------------|-----------------|-------------|-----------------------------------------------|---------------------------------------------------|
  | `received.messages`            | Counter         | `{message}` | `topic`                                       | Messages accepted into the local buffer           |
  | `received.bytes`               | Counter         | `By`        | —                                             | `ReadResponse.BytesSize`, once per response       |
  | `session.errors`               | Counter         | `{error}`   | `retry_decision`, `status_code`, `error.type` | Stream errors grouped by retry decision           |
  | `credit_balance_bytes`         | ObservableGauge | `By`        | —                                             | Tracked read-stream credit balance                |
  | `delivered.messages`           | Counter         | `{message}` | `topic`                                       | Messages returned to application code             |
  | `local_buffer.messages`        | ObservableGauge | `{message}` | —                                             | Messages buffered by the active Reader session    |
  | `commit.queued`                | Counter         | `{message}` | `topic`                                       | Messages in commit ranges sent to the SDK queue   |
  | `commit.acknowledged`          | Counter         | `{message}` | `topic`                                       | Messages in queued ranges completed by an ACK     |
  | `partition_session.count`      | ObservableGauge | `{session}` | —                                             | Partition sessions in the current Reader session  |
  | `local_buffer.message_age.max` | ObservableGauge | `s`         | —                                             | Age of the first buffered batch, when timestamped |
  | `commit_offset.lag.max`        | ObservableGauge | `{message}` | —                                             | Largest requested-to-acknowledged offset gap      |

  Every metric has `endpoint`, `database`, and `reader.name`; non-null `consumer` is also included.

- Feat Topic Writer metrics: added the following instruments to the `Ydb.Sdk.Topic` meter. The metric names below omit
  the common `ydb.topic.writer.` prefix.

  | Metric               | Instrument      | Unit        | Additional attributes | Description                                         |
  |----------------------|-----------------|-------------|-----------------------|-----------------------------------------------------|
  | `sending.messages`   | Counter         | `{message}` | —                     | Messages accepted into the Writer's send buffer    |
  | `sending.bytes`      | Counter         | `By`        | —                     | Uncompressed body bytes accepted into the buffer   |
  | `sending.oldest_age` | ObservableGauge | `s`         | —                     | Age of the oldest message in the in-flight buffer   |
  | `written.messages`   | Counter         | `{message}` | —                     | Messages confirmed by an ACK or recovered sequence |
  | `buffer.used.bytes`  | ObservableGauge | `By`        | —                     | Occupied budget of the Writer buffer limiter       |
  | `buffer.limit.bytes` | ObservableGauge | `By`        | —                     | Configured limit of the Writer buffer limiter      |
  | `buffer.wait.duration` | Histogram     | `s`         | —                     | Capacity wait ending in successful buffer acceptance |
  | `message.ack.duration` | Histogram     | `s`         | —                     | Time from entering SDK send buffer to server ACK   |

  These metrics have `endpoint`, `database`, `topic`, and `writer.name`. `WriterBuilder.WriterName` supplies a stable
  name; when it is null, the SDK generates a process-local `writer-N` name.
  `sending.messages` increments once after a message enters the send buffer; waiting for buffer space and reconnect
  retries do not increment it.
  `sending.bytes` counts the uncompressed message body without metadata at the same acceptance point; retries do not
  increment it again.
  `sending.oldest_age` reports the age of the first message in the in-flight buffer using its original creation
  timestamp. Messages still waiting in the send queue are not included.
  An empty in-flight buffer reports zero; a disposed writer no longer contributes a series.
  Send timestamps are captured only when `message.ack.duration` or `sending.oldest_age` is enabled at message creation.
  `buffer.wait.duration` records one measurement from the first timestamped capacity wait through successful buffer
  acceptance, including repeated wakeups. Immediate acceptance and canceled or unfinished waits do not record a
  measurement. Wait timestamps are captured only when this histogram is enabled.
  Its bucket boundaries are `0.001`, `0.005`, `0.01`, `0.05`, `0.1`, `0.5`, `1`, `5`, and `10` seconds.
  `message.ack.duration` measures from message creation at send-buffer acceptance to acknowledgement, including
  waiting for the first send, retries and reconnect
  confirmation through a recovered sequence number. Histogram bucket boundaries are
  `0.001`, `0.005`, `0.01`, `0.05`, `0.1`, `0.5`, `1`, `5`, and `10` seconds.

- Added `StatusCode.ClientCancelled` to represent a client closing an unfinished query stream.
- Supported `ydb.query.session.closed` reasons:

  - `pool_idle_timeout` — the idle-session cleaner removes a session.
  - `pool_graceful_shutdown` — pool disposal removes a session.
  - `client_timeout` — a query stream exceeds its client-side transport timeout.
  - `client_cancelled` — the client closes an unfinished query stream.
  - `attach_closed` — the server closes the active attach stream.
  - `transport_error` — a transport failure, including query `Unavailable` or an attach stream failure, retires the session.
  - `node_shutdown` — the server sends a node shutdown hint.
  - `session_shutdown` — the server sends a session shutdown hint.
  - `bad_session` — the server returns `BadSession` or `SessionExpired`.
  - `session_busy` — the server returns `SessionBusy`.

  Only pooled query sessions publish this metric. Failure of the initial attach handshake does not count as closing an
  active session, and implicit sessions do not publish pool metrics.

## v0.35.0

- Feat ADO.NET: HTTP proxy support via code-only `YdbConnectionStringBuilder.Proxy` (`IWebProxy` / `WebProxy`).
- **Breaking Change**: `DriverConfig`, `BaseDriver`, `Driver`, `DirectGrpcChannelDriver`, and `ServerStream<>` are now `internal`.

## v0.34.0

- Feat ADO.NET: `YdbConnection.EnableAutoCommit()` enables `commit_tx` on the next command in the active interactive transaction, so YDB commits together with that execute. Call it before the last statement (including inside `ExecuteInTransaction` / Dapper). After a successful auto-commit execute, `Commit` is a no-op; `Rollback` still goes to the server and fails if the transaction is already committed.

## v0.33.3

- Fix: `x-ydb-sdk-build-info` is now reported on every call (not only on Discovery). The observability adoption chain (`ydb-sdk-tracing`/`ydb-sdk-metrics`) is still merged only on the Discovery call.

## v0.33.2

- Feat ADO.NET schema/defaults: `GetSchema("Columns")` now includes `column_default`.
- Feat ADO.NET schema API: `YdbColumnDescription` now supports column default values through the `DefaultValue` property (for example `YdbDataSource.CreateTable`).
- Feat ADO.NET schema API: `YdbColumnDescription` now supports sequence-based column definitions via `SequenceDescription` (for example `YdbDataSource.CreateTable`).
- Dev: `x-ydb-sdk-build-info` now reports observability adoption via optional chain tokens `ydb-sdk-tracing/0.1.0` and `ydb-sdk-metrics/0.1.0`.

## v0.33.1

- Dev: Topic Reader/Writer no longer register their own `topic-{reader,writer}/{V}` component in the `x-ydb-sdk-build-info` chain.

## v0.33.0

- Fix: add ConfigureAwait(false) to avoid sync-over-async deadlocks ([#647](https://github.com/ydb-platform/ydb-dotnet-sdk/issues/647)).
- Feat tracing: added `ydb.Login` span emitted by the static-credentials auth client.
- **Breaking Change**: Removed legacy `Retry.cs` (`BackoffSettings`, `RetryPolicy` enum, `RetryRule`, `RetrySettings`).
- **Breaking Change**: Removed legacy `Pool/SessionPool.cs` (`SessionPool<T>`, `SessionBase<T>`, `SessionPoolConfig`, `SessionPoolDefaultSettings`); the ADO.NET `PoolingSessionSource<T>` is now the only session pool implementation.

## v0.32.0

- **Breaking Change**: Removed legacy TableClient.
- **Breaking Change**: Removed legacy SchemeClient.
- Feat ADO.NET retry policy: added `YdbRetryPolicyConfig.OperationName`. When set, it overrides the default `ydb.RunWithRetry` activity name and is reported as the `operation.name` attribute on the new retry metrics. When `null`, the default activity name is kept and the metric attribute is omitted.
- Feat ADO.NET metrics: added two histograms on the `Ydb.Sdk` meter for the retry policy:
  - `ydb.client.retry.duration` (unit `s`, attribute `operation.name`) — total user-visible duration of a logical operation executed through the retry policy, including all attempts and back-off delays.
  - `ydb.client.retry.attempts` (unit `{attempt}`, attribute `operation.name`) — total number of attempts performed for one logical operation; a value of 1 means the operation succeeded on the first try.
- Feat: add nearest DC detection with TCP race ([#622](https://github.com/ydb-platform/ydb-dotnet-sdk/pull/622)).
- Feat: client component chain in the `x-ydb-sdk-build-info` header (`sdk-name/version;component/version` format). Active components are tracked in a process-wide `SdkClientInfoRegistry` with refcounted register/unregister — ADO.NET registers `ado-net/{V}` (and the optional framework component from the new internal `YdbConnectionStringBuilder.ClientInfo` init-only property, e.g. EFCore) in `PoolManager.Get` before driver creation and unregisters in the session source's `DisposeAsync`; Topic readers/writers register `topic-{reader,writer}/{V}` in their constructors and unregister in `DisposeAsync`. The header is emitted only by the Driver Discovery (`ListEndpoints`) RPC, which merges the full registry chain into its metadata; the bootstrap static-credentials `Login` still sends the bare `ydb-dotnet-sdk/{V}`.

## v0.31.0

- Fixed bug Topic Writer: ignore `UpdateTokenResponse` while processing write acknowledgements to avoid `NullReferenceException`.
- **Breaking Change** ADO.NET tracing: Renamed span `ydb.ExecuteWithRetry` → `ydb.RunWithRetry` and `ydb.Retry` → `ydb.Try`. The first attempt is now always wrapped in `ydb.Try` (previously the first attempt's child spans attached directly to `ydb.RunWithRetry`).
- Feat ADO.NET tracing: Finalized span set. ActivitySource name: `Ydb.Sdk`. Enable via `TracerProviderBuilder.AddYdb()` from `Ydb.Sdk.OpenTelemetry`.

  | Span                    | Kind     | Description                                                            |
  |-------------------------|----------|------------------------------------------------------------------------|
  | `ydb.Driver.Initialize` | Internal | Driver first initialization (discovery + auth handshake)               |
  | `ydb.CreateSession`     | Client   | Session creation (gRPC CreateSession + AttachStream)                   |
  | `ydb.RunWithRetry`      | Internal | Wraps the entire retry loop for a single ADO.NET operation             |
  | `ydb.Try`               | Internal | One span per attempt, including the first; child RPC spans attach here |
  | `ydb.ExecuteQuery`      | Client   | Individual YQL query execution                                         |
  | `ydb.Commit`            | Client   | Transaction commit                                                     |
  | `ydb.Rollback`          | Client   | Transaction rollback                                                   |

  `ydb.RunWithRetry` / `ydb.Try` lifecycle: `ydb.RunWithRetry` is the outer span for the whole operation; `ydb.Try` wraps each attempt including the first. Retry spans carry `ydb.retry.backoff_ms`. On non-retryable error or retries exhausted both `ydb.Try` and `ydb.RunWithRetry` receive error status. On cancellation `error.type` is set to the exception type full name.

  Tags propagated on RPC spans:

  | Tag                                          | Description                                                                                                                             |
  |----------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------|
  | `db.system.name`                             | Always `"ydb"`                                                                                                                          |
  | `db.namespace`                               | YDB database path                                                                                                                       |
  | `server.address` / `server.port`             | Primary endpoint from connection string                                                                                                 |
  | `network.peer.address` / `network.peer.port` | Actual gRPC endpoint used for the call                                                                                                  |
  | `ydb.node.id` / `ydb.node.dc`                | YDB node identity                                                                                                                       |
  | `db.response.status_code`                    | YDB status code (on `YdbException`)                                                                                                     |
  | `error.type`                                 | `"transport_error"` for client transport codes, `"ydb_error"` for database errors, or the full exception type name for other exceptions |

  W3C trace context (`traceparent`) is automatically propagated to YDB server so server-side traces link to client spans.

 Feat ADO.NET metrics (beta): Added OpenTelemetry metrics. Meter name: `Ydb.Sdk`. Enable via `MeterProviderBuilder.AddYdb()` from `Ydb.Sdk.OpenTelemetry`.

  | Metric                               | Kind             | Unit            | Tags                                                     | Description                                                           |
  |--------------------------------------|------------------|-----------------|----------------------------------------------------------|-----------------------------------------------------------------------|
  | `ydb.client.operation.duration`      | Histogram        | `s`             | `database`, `endpoint`, `operation.name`                 | Latency of each actual `ExecuteQuery` / `Commit` / `Rollback` attempt |
  | `ydb.client.operation.failed`        | Counter          | `{operation}`   | `database`, `endpoint`, `operation.name`, `status_code`  | Unsuccessful operation attempts                                       |
  | `ydb.query.session.count`            | ObservableGauge  | `{session}`     | `ydb.query.session.pool.name`, `ydb.query.session.state` | Current pool session counts                                           |
  | `ydb.query.session.create_time`      | Histogram        | `s`             | `ydb.query.session.pool.name`                            | Session creation cost (CreateSession + first AttachStream message)    |
  | `ydb.query.session.pending_requests` | Counter          | `{request}`     | `ydb.query.session.pool.name`                            | Increments when a caller starts waiting; use rate for wait pressure   |
  | `ydb.query.session.timeouts`         | Counter          | `{timeout}`     | `ydb.query.session.pool.name`                            | Session acquisition timeouts                                          |
  | `ydb.query.session.max`              | ObservableGauge  | `{session}`     | `ydb.query.session.pool.name`                            | Configured `MaxPoolSize`                                              |
  | `ydb.query.session.min`              | ObservableGauge  | `{session}`     | `ydb.query.session.pool.name`                            | Configured `MinPoolSize`                                              |

- Feat ADO.NET metrics: Added `PoolName` connection string option. When set, reported as the `ydb.query.session.pool.name` metric attribute; defaults to the full connection string.
- Fixed bug: `EndpointPool.PessimizeEndpoint` / routing used node id only; in serverless mode (`nodeId == 0`) pessimization and sticky session routing did not work correctly — pessimization and pool lookup are now keyed by gRPC endpoint (`http(s)://host:port`).
- Feat: Session attach stream handles `NodeShutdown` and `SessionShutdown` hints (deprioritizes endpoint on node shutdown, marks session broken on shutdown hints).

## v0.30.0

- Upgraded target framework from .NET 6/7 to .NET 8.

## v0.29.0

- Feat ADO.NET: Added support for reading and writing JSON values as `System.Text.Json.JsonDocument` and `System.Text.Json.JsonElement` (for YdbDbType.Json/JsonDocument).
- Fixed bug: NPE in Writer.DisposeAsync().
- Fixed bug: Driver ownership lifecycle is now synchronized to prevent race conditions.
- **Breaking Change**: `IDriver` no longer implements `IDisposable` (interface slated to mark internal).
- Feat ADO.NET tracing: Added spans for `QueryService` operations:
  - `ydb.CreateSession`
  - `ydb.ExecuteQuery`
  - `ydb.Commit`
  - `ydb.Rollback`
- Feat ADO.NET tracing: Added/propagated tags on spans:
  - `db.system.name`
  - `db.namespace`
  - `server.address`
  - `server.port`
  - `network.peer.address`
  - `network.peer.port`
  - `db.response.status_code` (for `YdbException`)
  - `error.type`
  - `ydb.node.id`
  - `ydb.node.dc`
- Feat ADO.NET tracing: Added retry attempt span `ydb.ExecuteWithRetry`: 
  - `ydb.retry.attempt`
  - `ydb.retry.backoff_ms`

## v0.28.0

- Feat Reader/Writer: Added ConnectionString-based initialization.
- Feat ADO.NET: Added support for `SnapshotRW` level isolation.
- Feat: Added support for Yandex.Cloud metadata credentials (`EnableMetadataCredentials`) in `YdbConnectionStringBuilder` / connection string.
- Feat: Added support for Yandex.Cloud service account key file (`ServiceAccountKeyFilePath`) in `YdbConnectionStringBuilder` / connection string.
- Feat: Added validation for mutually exclusive authentication properties (`User`, `CredentialsProvider`, `ServiceAccountKeyFilePath`, `EnableMetadataCredentials`).

## v0.27.0

- Feat ADO.NET: Support control plane methods in YdbDataSource:
  - `DescribeTable`: Returns information about the specified table (metadata).
  - `CreateTable`: Creates new table.
  - `CopyTable`: Creates a copy of the specified table.
  - `CopyTables`: Creates a consistent copy of the specified tables.
  - `RenameTables`: Renames multiple tables in a single operation.
  - `DropTable`: Drops (deletes) a table.
- Dev: Discovery endpoints use `System.Threading.Timer`.

## v0.26.0

- Feat ADO.NET: Added raw integer / long value support for extended-range `DateTime` types.
- Feat ADO.NET: Support `YdbStruct` support.

## v0.25.2

- Fixed bug ADO.NET: Missing support for the YDB `Interval64` type in `YdbDataReader.GetFieldType / GetValue` ([#561](https://github.com/ydb-platform/ydb-dotnet-sdk/issues/561)).
- Feat ADO.NET: Added overflow-checked int-to-uint cast for YDB `Date`, `Datetime`, and `Timestamp`. `DateTime` before epoch now throws `OverflowException`.
- Feat ADO.NET: Added support for the `DateOnly` type in `YdbDataReader.GetFieldValue<T>`.

## v0.25.1

- Fixed bug ADO.NET: `ArgumentOutOfRangeException` when using `YdbParameter` with `YdbDbType = YdbDbType.List | YdbDbType.Unspecified`;

## v0.25.0

- **Breaking Change**: Renamed `YdbDbType` enum members to match the [ydb.tech](https://ydb.tech/docs/en/yql/reference/types/primitive) naming:
    - `UInt8` -> `Uint8`.
    - `UInt16` -> `Uint16`.
    - `UInt32` -> `Uint32`.
    - `Uint64` -> `Uint64`.
    - `DateTime` -> `Datetime`.
- **Breaking Change**: Removed unused methods `GetJson`, `GetJsonDocument`, and `GetYson` from YdbDataReader.
- Feat ADO.NET: Add support for reading `Yson` from `YdbDataReader.GetBytes`.
- Feat ADO.NET: Add support for reading `Json` and `JsonDocument` from `YdbDataReader.GetString`.
- Feat ADO.NET: Added type checking in the parameter list in sql statement `IN (@id1, @id2)`.
- **Breaking Change**: `Ydb.Sdk.Services.Topic` moved to `Ydb.Sdk.Topic`.

## v0.24.0

- **Breaking Change**: Renamed properties in `YdbConnectionStringBuilder`:
  - `MaxSessionPool` -> `MaxPoolSize`.
  - `MinSessionPool` -> `MinPoolSize`.
- Added XML documentation for all public APIs in `Ydb.Sdk`.
- Feat ADO.NET: Added dispose timeout (10 seconds) to `PoolingSessionSource`.
- Feat ADO.NET: Added `EnableImplicitSession` to support implicit sessions.

## v0.23.1

- Fixed bug Topic Reader: NullReferenceException when handling StopPartitionSessionRequest ([#528](https://github.com/ydb-platform/ydb-dotnet-sdk/issues/528)).
- Feat ADO.NET: Added YSON type support (YdbDbType.Yson) with byte[] values.

## v0.23.0

- Feat ADO.NET: `YdbDataSource.OpenRetryableConnectionAsync` opens a retryable connection with automatic retries for transient failures.
- Fixed bug ADO.NET/PoolManager: `SemaphoreSlim.WaitAsync` over-release on cancellation.
- Feat ADO.NET: Mark `YdbConnection.State` as `Broken` when the underlying session is broken, including background deactivation.
- Feat ADO.NET: Added  YdbDataSource `ExecuteAsync` and `ExecuteInTransaction` convenience methods.
- **Breaking Change**: `Ydb.Sdk.Services.Query.TxMode` moved to `Ydb.Sdk.Ado.TransactionMode`.
- Feat ADO.NET: Cache gRPC transport by `gRPCConnectionString` to reuse channels.
- Fixed bug wrap-around ADO.NET: Big parameterized Decimal — `((ulong)bits[1] << 32)` -> `((ulong)(uint)bits[1] << 32)`.
- Feat ADO.NET: Parameterized Decimal overflow check: `Precision` and `Scale`.
- Feat ADO.NET: Deleted support for `DateTimeOffset` was a mistake.
- Feat ADO.NET: Added support for `Date32`, `Datetime64`, `Timestamp64` and `Interval64` types in YDB.
- Feat: Implement `YdbRetryPolicy` with AWS-inspired Exponential Backoff and Jitter.
- Dev: LogLevel `Warning` -> `Debug` on DeleteSession has been `RpcException`.

## v0.22.0

- Added `YdbDbType` property to `YdbParameter`, allowing to explicitly specify YDB-specific data types for parameter mapping.
- ADO.NET: Now `YdbConnection.OpenAsync` and `YdbCommand.Execute*` throw `OperationCanceledException`,
  if the CancellationToken has already been cancelled before the method is called.
- Feat ADO.NET: decimal type with arbitrary precision/scale ([#498](https://github.com/ydb-platform/ydb-dotnet-sdk/issues/498)).
- Fixed bug: interval value parsing in microseconds and double instead of ticks ([#497](https://github.com/ydb-platform/ydb-dotnet-sdk/issues/497)).
- ADO.NET: Changed `IBulkUpsertImporter.AddRowAsync` signature: `object?[] row` → `params object[]`.

## v0.21.0

- ADO.NET: Added `MinPoolSize` setting to keep a minimum number of sessions ready in the PoolingSessionSource.
- ADO.NET: Added `SessionIdleTimeout` to remove idle sessions from the PoolingSessionSource automatically.
- ADO.NET: Made `PoolingSessionSource` faster and more reliable by using a lock-free LIFO stack.
- ADO.NET: Added `BeginBulkUpsertImport` for batch upsert operations with transaction checks.
- Optimization: On BadSession, do not invoke the `DeleteSession()` method.
- Canceling AttachStream after calling the `DeleteSession` method.
- Fixed bug: fixed issue where session was not deleted (`ClientTransportTimeout`).
- Fixed bug: Grpc.Core.StatusCode.Cancelled was mapped to server's Canceled status.
- Feat ADO.NET: PoolingSessionSource 2.0 based on lock-free FIFO pooling algorithm.
- Added new ADO.NET options:
  - `MinPoolSize`: The minimum session pool size.
  - `SessionIdleTimeout`: The time (in seconds) to wait before closing idle session in the pool if the count of all sessions exceeds `MinPoolSize`.
- Fixed bug `Reader`: unhandled exception in `TryReadRequestBytes(long bytes)`.
- Handle `YdbException` on `DeleteSession`.
- Do not invoke `DeleteSession` if the session is not active.
- `YdbException`: Added cancellation token propagation support in `CommitAsync` and `RollbackAsync`.
- Deleted legacy exceptions: Driver.TransportException, StatusUnsuccessfulException and InitializationFailureException.
- Fixed bug: Unhandled exception System.Net.Http.HttpIOException has now been converted to YdbException ([grpc-dotnet issue](https://github.com/grpc/grpc-dotnet/issues/2638)).
- Added 'x-ydb-client-pid' header to any RPC calls.
- Added DisableServerBalancer option to ADO.NET session creation; default false.

## v0.20.1

- Fixed bug ADO.NET: `YdbSchema.SchemaObjects` and `Ydb.DescribeTable`methods are public for `EntityFrameworkCore.Ydb`.

## v0.20.0

- Fixed bug: SQL parser skips token after param. 
- ADO.NET: Added support for conversion from IN (?, ?, ?) to IN $list ([#447](https://github.com/ydb-platform/ydb-dotnet-sdk/issues/447)).

## v0.19.0

- ADO.NET: session is now deactivated when cancelled.
- Fixed bug ADO.NET: throws an `InvalidOperationException` if the connection is broken during the next invocation.
- Fixed bug `YdbCommand`: `Execute*` methods now propagate the cancellation token only for initializing YdbDataReader; the token is not passed to the server stream.
- `YdbCommand`: Improved cancellation token propagation in `Execute*` methods.
- `YdbConnection`: Added cancellation token propagation support in `OpenAsync`.
- `YdbDataReader`: Added cancellation token propagation support in `ReadAsync` and `NextResultAsync`.
- Added `CreateSessionTimeout` option to ADO.NET session creation; default is 5 seconds.

## v0.18.3

- Added `ConnectTimeout`: time to wait (in seconds) while trying to establish a connection.

## v0.18.2

- Fixed YdbException: propagate inner exception.

## v0.18.1

- Fixed bug: 'System.DateOnly' is not supported by YdbParameter ([#449](https://github.com/ydb-platform/ydb-dotnet-sdk/issues/449)).
- Fixed bug: Unhandled exception.
  System.Net.Http.HttpIOException ([#452](https://github.com/ydb-platform/ydb-dotnet-sdk/issues/451)).
- dev: LogLevel `Warning` -> `Debug` on AttachStream has been cancelled.

## v0.18.0

- Disable Discovery mode: skip discovery step and client balancing and use connection to start
  endpoint ([#420](https://github.com/ydb-platform/ydb-dotnet-sdk/issues/420)).

## v0.17.0

- Shutdown channels which are removed from the EndpointPool after discovery calls.
- Fixed bug: Received message exceeds the maximum configured message
  size ([#421](https://github.com/ydb-platform/ydb-dotnet-sdk/issues/421)).
- Added `MaxSendMessageSize` \ `MaxReceiveMessageSize` grpc message size settings.
- Added `EnableMultipleHttp2Connections` setting to grpc channel.
- `Connection.State` is set to `Broken` when the session is deactivated.

## v0.16.2

- Fixed bug in method GetSchema(): collection columns return Unspecified when decimal type about column.

## v0.16.1

- Added `x-ydb-sdk-build-info` header to any RPC call.

## v0.16.0

- **Breaking Change**: `Ydb.Sdk.Yc.Auth` version <= 0.1.0 is not compatible with newer versions.
- Added `IAuthClient` to fetch auth token.
- Added the `CachedCredentialsProvider` class, which streamlines token lifecycle management.
- **Breaking Change**: Deleted `AnonymousProvider`. Now users don't need to do anything for anonymous authentication.
  Migration guide:
  ```c#
  var config = new DriverConfig(...); // Using AnonymousProvider if Credentials property is null
  ```
- **Breaking Change**: Deleted `StaticCredentialsProvider`. Users are now recommended to use the `User` and `Password`
  properties in `DriverConfig` for configuring authentication. Migration guide:
  ```c#
  var config = new DriverConfig(...)
  {
      User = "your_username",
      Password = "your_password"
  };
  ```

## v0.15.4

- Added `KeepAlivePingTimeout`, with a default value of 10 seconds.
- Added `KeepAlivePingDelay`, with a default value of 10 seconds.

## v0.15.3

- Added SeqNo to `Ydb.Sdk.Services.Topic.Reader.Message`.

## v0.15.2

- Added SeqNo to `WriteResult`.
- Changed signature of the `TopicClient.DropTopic` method.

## v0.15.1

- Fixed Writer: possible creation of a session after `DisposeAsync()`, which this could happen when there are canceled
  tasks in `InFlightMessages`.
- Dev: `Writer.MoveNext()` changed exception on cancelToken from `WriterException` to `TaskCanceledException`.
- Dev: changed log level from `Warning` to `Information` in `(Reader / Writer).Initialize()` when it is disposed.

## v0.15.0

- Dev: added `ValueTask<string?> GetAuthInfoAsync()` in ICredentialProvider.
- Feat: `Writer.DisposeAsync()` waits for all in-flight messages to complete.
- Feat: `Reader.DisposeAsync()` waits for all pending commits to be completed.
- **Breaking Change**: `IReader` now implements `IAsyncDisposable` instead of `IDisposable`.  
  This change requires updates to code that disposes `IReader` instances. Use `await using` instead of `using`.
- **Breaking Change**: `IWriter` now implements `IAsyncDisposable` instead of `IDisposable`.  
  This change requires updates to code that disposes `IWriter` instances. Use `await using` instead of `using`.
- Topic `Reader` & `Writer`: update auth token in bidirectional stream.

## v0.14.1

- Fixed bug: public key presented not for certificate signature.
- Fixed: YdbDataReader does not throw YdbException when CloseAsync is called for UPDATE/INSERT statements with no
  result.

## v0.14.0

- Reader client for YDB topics
- Fixed: send PartitionIds in InitRequest.
- Do a committed offset on StopPartitionSessionRequest event anyway.
- Added log info on StopPartitionSessionRequest event.
- PartitioningSettings were changed to change the PartitionCountLimit to MaxActivePartitions.
- Dev: updated System.IdentityModel.Tokens.Jwt from version 0.7.0 to version 8.5.0.
- PartitionSession.Stop uses committedOffset to complete commit tasks.
- Changed batch type: IReadOnlyCollection<Message<TValue>> -> IReadOnlyList<Message<TValue>>.
- Invoking TryReadRequestBytes before deserializing message.
- Updated Ydb.Protos 1.0.6 -> 1.1.1: Updated version of the Grpc.Net.Client library to 2.67.0 and proto messages.
- Fixed: YdbDataReader.GetDataTypeName for optional values.
- Added support for "Columns" collectionName in YdbConnection.GetSchema(Async).

## v0.12.0

- GetUint64(int ordinal) returns a ulong for Uint8, Uint16, Uint32, Uint64 YDB types.
- GetInt64(int ordinal) returns a int for Int8, Int16, Int32, Int64, Uint8, Uint16, Uint32 YDB types.
- GetUint32(int ordinal) returns a uint for Uint8, Uint16, Uint32 YDB types.
- GetInt32(int ordinal) returns a int for Int8, Int16, Int32, Uint8, Uint16 YDB types.
- GetUint16(int ordinal) returns a ushort for Uint8, Uint16 YDB types.
- GetInt16(int ordinal) returns a short for Int8, Int16, Uint8 YDB types.
- GetDouble(int ordinal) returns a double for Float and Double YDB types.
- Throw InvalidCastException on string.Empty in `GetChar(int ordinal)`.
- Changed Ydb.Sdk.Value.InvalidTypeException to InvalidCastException in YdbValueParser.
- Changed InvalidCastException to InvalidOperationException in YdbParameter.
- Added specification tests: YdbCommandTests and YdbParameterTests.
- YdbConnection.Database returns string.Empty if ConnectionStringBuilder is null.
- Propagated cancellationToken in Execute[.*]Async methods.
- When YdbCommand has an open data reader, it throws InvalidOperationException on the setters: CommandText,
  DbConnection.
- Added checkers to YdbCommand.Prepare().
- CommandText getter doesn't throw an exception if the CommandText property has not been initialized.

## v0.11.0

- Fix bug: GetValue(int ordinal) return DBNull.Value if fetched NULL value.
- Fix: NextResult() moves to the next result and skip the first ResultSet.
- Added specification DbDataReaderTests.
- If dataOffset is larger than the length of data, GetChars and GetBytes methods will return 0.
- If YdbDataReader is closed: `throw new InvalidOperationException("The reader is closed")`.
- InvalidOperationException on ConnectionString property has not been initialized.
- One YdbTransaction per YdbConnection. Otherwise, throw an exception: InvalidOperationException("A transaction is
  already in progress; nested/concurrent transactions aren't supported.").
- ConnectionString returns an empty.String when it is not set.
- When a YdbDataReader is closed, if stream is not empty, a YdbTransaction fails if it is not null. A session also fails
  due to a possible error SessionBusy race condition with the server.
- Fixed bug: Fetch txId from the last result set.
- YdbTransaction CheckDisposed() (invoke rollback if transaction hasn't been committed).
- Dev: Added specification tests for YdbTransaction.

## v0.10.0

- Fixed bug in Topic Writer: race condition when session fails, then write operation starts on previous session and new
  session is created. Messages may be lost.
- Supported in ADO.NET GetSchema(Async). CollectionNames:
    * Tables
    * TablesWithCollections
    * DataSourceInformation
    * MetaDataCollections
    * Restrictions
- Rename field _onStatus -> _onNotSuccessStatus in YdbDataReader
- If session is not active, do not invoke DeleteNotActiveSession(session)
- AttachStream: connect stream using NodeId
- PoolManager: change pool properties on field
- Delete *Settings.DefaultInstance because it's a singleton object that's changed by tasks when NodeId is set
- DbConnection.Session.OnStatus(status) in YdbTransaction

## v0.9.4

- Do not pessimize the node on Grpc.Core.StatusCode.Cancelled and Grpc.Core.StatusCode.DeadlineExceeded.
- Dispose of WriterSession using dispose CancellationToken.
- BidirectionalStream is internal class.
- Move Metadata class to Ydb.Sdk.Services.Topic.
- Fixed memory leak CancellationTokenRegistration.
- Cancel writing tasks after disposing of Writer.

## v0.9.3

- Fixed bug in Topic Writer: worker is stopped by disposeCts
- Fixed bug in sql parser ADO.NET: deduplication declare param in YQL query
- Deleted property BufferOverflowRetryTimeoutMs

## v0.9.2

- Fixed bug: delete deadline grpc timeout on AttachStream

## v0.9.1

- Update log level on AttachStream

## v0.9.0

- Writer client for YDB topics
- Fixed bug: delete default timeout grpc.deadline

## v0.9.0-rc1

- Topic Writer updated release candidate:
    * Do not send messages that have a timeout by cancelToken.
    * If your value serializer throws an exception, this will be wrapped in a WriterException with unspecified status.
    * Added BufferOverflowRetryTimeoutMs to the next try write.
    * Rename _disposeTokenSource -> _disposeCts.
    * Optimize write worker: if (_toSendBuffer.IsEmpty) continue.
    * On RPC errors create DummyWriterSession.
    * Message has been skipped because its sequence number is less than or equal to the last processed server's SeqNo.
    * Calculate the next sequence number from the calculated previous messages.

## v0.9.0-rc0

- Topic Writer release candidate:
    * Updated CAS semantics for enqueuing in the buffer.
    * Processed buffer overflow on WriteAsync.
    * Setting NotStartedWriterSession with a fail reason on RPC and more errors.
    * New initialization strategy for WriterSession (background task).
    * Supported cancellation token for sending tasks.
    * Fixed setting the SeqNo field in the message (in-flight buffer already has a seqNo) and added a check on canceled
      TCS.
    * Using BitConverter for Serializer / Deserializer.
- Fixed: grpc requests go via proxy on Grpc.NET.Client >= 2.44

## v0.8.0

- Fixed bug on commit with fail, no set failed flag for rollback invocation
- Supported UUID (Guid)

## v0.7.3

- Fixed YdbDataReader: extract Json / Yson types

## v0.7.2

- Fixed YdbDataReader: `GetValue()` returns `DbNull.Value` if field is null
- YdbOperationInProgressException extends YdbException

## v0.7.1

- If an error happened in the transaction, allow one empty rollback

## v0.7.0

- Parsed @param then prepared for use with $ prefix (@p -> $p)
- Fully integrated with Dapper

## v0.6.3

- Fixed bug: parameter type mismatch, when setting optional with null

## v0.6.2

- Fixed bug: adding correct placeholders to all logging calls with parameters

## v0.6.1

- Check status of the transport or server for an invalidated session
- Fixed NPE in DescribeTable

## v0.6.0

- ADO.NET over query-service
- Add EndpointPool
- Add SessionPool 2.0

## v0.4.0

- Fix bug: rounding down when inserting a Timestamp YDB type
- ChannelCache has been implemented using ChannelPool and EndpointPool

## v0.3.2

- Make KeepAlive method public for TableClient

## v0.3.1

- Fix error: Access denied without user token

## v0.3.0

- Add rollback transaction API

## v0.2.2

- Passed logger to TxControl.ToProto

## v0.2.1

- Retry discovery on driver initialize

## v0.2.0

- Added MakeTablePath, CopyTable, CopyTables, DescribeTable methods for TableClient
- Add logging for transactions

## v0.1.5

- Fix timeout error on create session
- Fix transport error on delete session

## v0.1.4

- Add exception throwing when results truncated
- lint: add line feed at file end

## v0.1.3

- Add static auth

## v0.1.1

- Add static code analysis
- Add CodeQL analysis
- Add linter
- Apply uniform code style and fix all warnings

## v0.1.0

- Add support of decimal type

## v0.0.9

- Remove support for .NET Core 3.1
- Add support for .NET 7.0
-

## v0.0.8

- Fixed version number

## v0.0.6

- Add methods for castion to c# nullable to YQL Optional
- Add explicit cast operator for some types
- Tests refactoring
- Add Bool type support
