using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Ydb.Sdk.Auth;
using Ydb.Sdk.Internal;
using Ydb.Sdk.Pool;
using Ydb.Sdk.Transport;
using Metadata = Grpc.Core.Metadata;
using YdbMetadata = Ydb.Sdk.Internal.Metadata;

namespace Ydb.Sdk.Ado;

/// <summary>
/// Provides a simple way to create and manage the contents of connection strings used by
/// the <see cref="YdbConnection"/> class.
/// </summary>
/// <remarks>
/// YdbConnectionStringBuilder provides strongly-typed properties for building YDB connection strings.
/// It supports all standard ADO.NET connection string parameters plus YDB-specific options.
///
/// <para>
/// For more information about YDB, see:
/// <see href="https://ydb.tech/docs">YDB Documentation</see>.
/// </para>
/// </remarks>
public sealed class YdbConnectionStringBuilder : DbConnectionStringBuilder, IDriverFactory
{
    /// <summary>
    /// Initializes a new instance of the <see cref="YdbConnectionStringBuilder"/> class.
    /// </summary>
    public YdbConnectionStringBuilder()
    {
        InitDefaultValues();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="YdbConnectionStringBuilder"/> class
    /// with the specified connection string.
    /// </summary>
    /// <param name="connectionString">
    /// The connection string to parse and use as the basis for the internal connection string.
    /// </param>
    public YdbConnectionStringBuilder(string connectionString)
    {
        InitDefaultValues();
        ConnectionString = connectionString;
    }

    // Init default connection string
    private void InitDefaultValues()
    {
        _host = "localhost";
        _port = 2136;
        _database = "/local";
        _minPoolSize = 0;
        _maxPoolSize = 100;
        _createSessionTimeout = 5;
        _sessionIdleTimeout = 300;
        _useTls = false;
        _connectTimeout = GrpcDefaultSettings.ConnectTimeoutSeconds;
        _keepAlivePingDelay = GrpcDefaultSettings.KeepAlivePingSeconds;
        _keepAlivePingTimeout = GrpcDefaultSettings.KeepAlivePingTimeoutSeconds;
        _enableMultipleHttp2Connections = GrpcDefaultSettings.EnableMultipleHttp2Connections;
        _maxSendMessageSize = GrpcDefaultSettings.MaxSendMessageSize;
        _maxReceiveMessageSize = GrpcDefaultSettings.MaxReceiveMessageSize;
        _disableDiscovery = GrpcDefaultSettings.DisableDiscovery;
        _disableServerBalancer = false;
        _enableImplicitSession = false;
        _enablePreferNearestDcBalancing = false;
        _enlist = true;
    }

    /// <summary>
    /// Gets or sets the host name or IP address of the YDB server.
    /// </summary>
    /// <remarks>
    /// Specifies the hostname or IP address where the YDB server is running.
    /// <para>Default value: localhost.</para>
    /// </remarks>
    public string Host
    {
        get => _host;
        set
        {
            _host = value;
            SaveValue(nameof(Host), value);
        }
    }

    private string _host = null!;

    /// <summary>
    /// Gets or sets the port number of the YDB server.
    /// </summary>
    /// <remarks>
    /// Specifies the port number where the YDB server is listening.
    /// Must be between 1 and 65535.
    /// <para>Default value: 2136.</para>
    /// </remarks>
    public int Port
    {
        get => _port;
        set
        {
            if (value is <= 0 or > 65535)
            {
                throw new ArgumentOutOfRangeException(nameof(value), value, "Invalid port: " + value);
            }

            _port = value;
            SaveValue(nameof(Port), value);
        }
    }

    private int _port;

    /// <summary>
    /// Gets or sets the database path.
    /// </summary>
    /// <remarks>
    /// Specifies the path to the YDB database to connect to.
    /// <para>Default value: /local.</para>
    /// </remarks>
    public string Database
    {
        get => _database;
        set
        {
            _database = value;
            SaveValue(nameof(Database), value);
        }
    }

    private string _database = null!;

    /// <summary>
    /// Gets or sets the username for authentication.
    /// </summary>
    /// <remarks>
    /// Specifies the username used for authenticating with the YDB server using
    /// a username/password pair.
    ///
    /// This property enables basic authentication and is mutually exclusive with:
    /// <list type="bullet">
    ///   <item><description><see cref="CredentialsProvider"/></description></item>
    ///   <item><description><see cref="ServiceAccountKeyFilePath"/></description></item>
    ///   <item><description><see cref="EnableMetadataCredentials"/></description></item>
    /// </list>
    ///
    /// If any of these properties is already set, assigning <see cref="User"/>
    /// will throw an <see cref="ArgumentException"/>.
    ///
    /// <para>Default value: <see langword="null"/> (username/password authentication disabled).</para>
    /// </remarks>
    public string? User
    {
        get => _user;
        set
        {
            if (CredentialsProvider != null || ServiceAccountKeyFilePath != null || EnableMetadataCredentials)
            {
                throw new ArgumentException("'User' cannot be set. " +
                                            "You have properties that are mutually exclusive.",
                    nameof(User));
            }

            _user = value;
            SaveValue(nameof(User), value);
        }
    }

    private string? _user;

    /// <summary>
    /// Gets or sets the password for authentication.
    /// </summary>
    /// <remarks>
    /// Specifies the password used for authentication with the YDB server.
    /// If not specified, a password is not used.
    /// <para>Default value: null.</para>
    /// </remarks>
    public string? Password
    {
        get => _password;
        set
        {
            _password = value;
            SaveValue(nameof(Password), value);
        }
    }

    private string? _password;

    /// <summary>
    /// Gets or sets the maximum number of sessions in the pool.
    /// </summary>
    /// <remarks>
    /// Specifies the maximum number of sessions that can be created and maintained
    /// in the session pool. Must be greater than 0.
    /// <para>Default value: 100.</para>
    /// </remarks>
    public int MaxPoolSize
    {
        get => _maxPoolSize;
        set
        {
            if (value <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(value), value, "Invalid max session pool: " + value);
            }

            _maxPoolSize = value;
            SaveValue(nameof(MaxPoolSize), value);
        }
    }

    private int _maxPoolSize;

    /// <summary>
    /// Gets or sets the minimum number of sessions in the pool.
    /// </summary>
    /// <remarks>
    /// Specifies the minimum number of sessions to maintain in the session pool.
    /// Must be greater than or equal to 0.
    /// <para>Default value: 0.</para>
    /// </remarks>
    public int MinPoolSize
    {
        get => _minPoolSize;
        set
        {
            if (value < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(value), value, "Invalid min session pool: " + value);
            }

            _minPoolSize = value;
            SaveValue(nameof(MinPoolSize), value);
        }
    }

    private int _minPoolSize;

    /// <summary>
    /// Gets or sets the session idle timeout in seconds.
    /// </summary>
    /// <remarks>
    /// Specifies how long a session can remain idle before being closed.
    /// Must be greater than or equal to 0.
    /// <para>Default value: 300 seconds (5 minutes).</para>
    /// </remarks>
    public int SessionIdleTimeout
    {
        get => _sessionIdleTimeout;
        set
        {
            if (value < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(value), value, "Invalid session idle timeout: " + value);
            }

            _sessionIdleTimeout = value;
            SaveValue(nameof(SessionIdleTimeout), value);
        }
    }

    private int _sessionIdleTimeout;

    /// <summary>
    /// Gets or sets a value indicating whether to use TLS encryption.
    /// </summary>
    /// <remarks>
    /// When true, the connection uses TLS encryption (grpcs://).
    /// When false, the connection uses plain text (grpc://).
    /// <para>Default value: false.</para>
    /// </remarks>
    public bool UseTls
    {
        get => _useTls;
        set
        {
            _useTls = value;
            SaveValue(nameof(UseTls), value);
        }
    }

    private bool _useTls;

    /// <summary>
    /// Gets or sets the path to the root certificate file.
    /// </summary>
    /// <remarks>
    /// Specifies the path to a PEM-encoded root certificate file for TLS verification.
    /// Setting this property automatically enables TLS (UseTls = true).
    /// <para>Default value: null.</para>
    /// </remarks>
    public string? RootCertificate
    {
        get => _rootCertificate;
        set
        {
            _rootCertificate = value;
            SaveValue(nameof(RootCertificate), value);

            UseTls = true;
        }
    }

    private string? _rootCertificate;

    /// <summary>
    /// Gets or sets the connection timeout in seconds.
    /// </summary>
    /// <remarks>
    /// Specifies the maximum time to wait when establishing a connection to the server.
    /// Must be greater than or equal to 0. Set to 0 for infinite timeout.
    /// <para>Default value: 10 seconds.</para>
    /// </remarks>
    public int ConnectTimeout
    {
        get => _connectTimeout;
        set
        {
            if (value < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(value), value, "Invalid connect timeout: " + value);
            }

            _connectTimeout = value;
            SaveValue(nameof(ConnectTimeout), value);
        }
    }

    private int _connectTimeout;

    /// <summary>
    /// Gets or sets the keep-alive ping delay in seconds.
    /// </summary>
    /// <remarks>
    /// Specifies the interval between keep-alive ping messages to detect broken connections.
    /// Must be greater than or equal to 0. Set to 0 to disable keep-alive pings.
    /// <para>Default value: 10 seconds.</para>
    /// </remarks>
    public int KeepAlivePingDelay
    {
        get => _keepAlivePingDelay;
        set
        {
            if (value < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(value), value, "Invalid keep alive ping delay: " + value);
            }

            _keepAlivePingDelay = value;
            SaveValue(nameof(KeepAlivePingDelay), value);
        }
    }

    private int _keepAlivePingDelay;

    /// <summary>
    /// Gets or sets the keep-alive ping timeout in seconds.
    /// </summary>
    /// <remarks>
    /// Specifies the maximum time to wait for a keep-alive ping response before
    /// considering the connection broken. Must be greater than or equal to 0.
    /// Set to 0 for infinite timeout.
    /// <para>Default value: 5 seconds.</para>
    /// </remarks>
    public int KeepAlivePingTimeout
    {
        get => _keepAlivePingTimeout;
        set
        {
            if (value < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(value), value,
                    "Invalid keep alive ping timeout: " + value);
            }

            _keepAlivePingTimeout = value;
            SaveValue(nameof(KeepAlivePingTimeout), value);
        }
    }

    private int _keepAlivePingTimeout;

    /// <summary>
    /// Gets or sets a value indicating whether to enable multiple HTTP/2 connections.
    /// </summary>
    /// <remarks>
    /// When true, enables automatic scaling of HTTP/2 connections within a single gRPC channel
    /// to one node of the cluster. This is rarely needed but can improve performance for
    /// high-load scenarios with a single node.
    /// When false, uses a single HTTP/2 connection per node.
    /// <para>Default value: false.</para>
    /// </remarks>
    public bool EnableMultipleHttp2Connections
    {
        get => _enableMultipleHttp2Connections;
        set
        {
            _enableMultipleHttp2Connections = value;
            SaveValue(nameof(EnableMultipleHttp2Connections), value);
        }
    }

    private bool _enableMultipleHttp2Connections;

    /// <summary>
    /// Gets or sets the maximum size for outgoing messages in bytes.
    /// </summary>
    /// <remarks>
    /// Specifies the maximum size of messages that can be sent to the server.
    /// Note: server-side limit is 64 MB. Exceeding this limit may result in
    /// "resource exhausted" errors or unpredictable behavior.
    /// <para>Default value: 67108864 bytes (64 MB).</para>
    /// </remarks>
    public int MaxSendMessageSize
    {
        get => _maxSendMessageSize;
        set
        {
            _maxSendMessageSize = value;
            SaveValue(nameof(MaxSendMessageSize), value);
        }
    }

    private int _maxSendMessageSize;

    /// <summary>
    /// Gets or sets the maximum size for incoming messages in bytes.
    /// </summary>
    /// <remarks>
    /// Specifies the maximum size of messages that can be received from the server.
    /// <para>Default value: 67108864 bytes (64 MB).</para>
    /// </remarks>
    public int MaxReceiveMessageSize
    {
        get => _maxReceiveMessageSize;
        set
        {
            _maxReceiveMessageSize = value;
            SaveValue(nameof(MaxReceiveMessageSize), value);
        }
    }

    private int _maxReceiveMessageSize;

    /// <summary>
    /// Gets or sets a value indicating whether to disable server load balancing.
    /// </summary>
    /// <remarks>
    /// When true, disables server load balancing and uses direct connections.
    /// When false, enables server load balancing for better performance.
    /// <para>Default value: false.</para>
    /// </remarks>
    public bool DisableServerBalancer
    {
        get => _disableServerBalancer;
        set
        {
            _disableServerBalancer = value;
            SaveValue(nameof(DisableServerBalancer), value);
        }
    }

    private bool _disableServerBalancer;

    /// <summary>
    /// Gets or sets a value indicating whether to disable service discovery.
    /// </summary>
    /// <remarks>
    /// When true, disables automatic service discovery and uses direct gRPC connections.
    /// When false, enables service discovery for automatic endpoint resolution.
    /// <para>Default value: false.</para>
    /// </remarks>
    public bool DisableDiscovery
    {
        get => _disableDiscovery;
        set
        {
            _disableDiscovery = value;
            SaveValue(nameof(DisableDiscovery), value);
        }
    }

    private bool _disableDiscovery;

    /// <summary>
    /// Gets or sets the session creation timeout in seconds.
    /// </summary>
    /// <remarks>
    /// Specifies the maximum time to wait when creating a new session.
    /// Must be greater than or equal to 0. Set to 0 for infinite timeout.
    /// <para>Default value: 5 seconds.</para>
    /// </remarks>
    public int CreateSessionTimeout
    {
        get => _createSessionTimeout;
        set
        {
            if (value < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(value), value,
                    "Invalid create session timeout: " + value);
            }

            _createSessionTimeout = value;
            SaveValue(nameof(CreateSessionTimeout), value);
        }
    }

    private int _createSessionTimeout;

    /// <summary>
    /// Gets or sets a value indicating whether to enable implicit session management.
    /// </summary>
    /// <remarks>
    /// When true, implicit session management is enabled: the server creates and destroys
    /// sessions automatically for each operation. In this mode, the Session Pool is not created,
    /// and sessions are not stored on the client side. Interactive client transactions are
    /// not supported in this mode.
    /// When false, the standard YDB sessions for tables (YDB has topics, coordination service, etc.) are used.
    /// <para>Default value: false.</para>
    /// </remarks>
    public bool EnableImplicitSession
    {
        get => _enableImplicitSession;
        set
        {
            _enableImplicitSession = value;
            SaveValue(nameof(EnableImplicitSession), value);
        }
    }

    private bool _enableImplicitSession;

    /// <summary>
    /// Gets or sets a value indicating whether the connection enlists in the ambient
    /// <see cref="System.Transactions.TransactionScope"/> on open.
    /// </summary>
    /// <remarks>
    /// YDB has no distributed transactions, so only one connection may be enlisted in a transaction scope
    /// at a time. A connection closed inside the scope keeps its transaction until the scope completes,
    /// and the next connection opened in the same scope continues that transaction.
    /// Scheme operations (DDL) cannot be executed inside a YDB transaction: run them in a scope created with
    /// <see cref="System.Transactions.TransactionScopeOption.Suppress"/> or on a connection with Enlist disabled.
    /// <para>Default value: true.</para>
    /// </remarks>
    public bool Enlist
    {
        get => _enlist;
        set
        {
            _enlist = value;
            SaveValue(nameof(Enlist), value);
        }
    }

    private bool _enlist;

    /// <summary>
    /// Gets or sets a value indicating whether nearest-datacenter balancing should be enabled.
    /// </summary>
    /// <remarks>
    /// When enabled, the driver performs a TCP race across discovered endpoints and prefers
    /// endpoints from the fastest datacenter. Default value: false.
    /// </remarks>
    public bool EnablePreferNearestDcBalancing
    {
        get => _enablePreferNearestDcBalancing;
        set
        {
            _enablePreferNearestDcBalancing = value;
            SaveValue(nameof(EnablePreferNearestDcBalancing), value);
        }
    }

    private bool _enablePreferNearestDcBalancing;

    /// <summary>
    /// Path to a Yandex.Cloud service account key file (JSON).
    /// </summary>
    /// <remarks>
    /// When this property is set, the driver will use
    /// <c>Ydb.Sdk.Yc.ServiceAccountProvider</c> to authenticate using
    /// a service account key.
    ///
    /// This property is mutually exclusive with:
    /// <list type="bullet">
    ///   <item><description><see cref="User"/></description></item>
    ///   <item><description><see cref="CredentialsProvider"/></description></item>
    ///   <item><description><see cref="EnableMetadataCredentials"/></description></item>
    /// </list>
    ///
    /// If any of these properties is already set, assigning
    /// <see cref="ServiceAccountKeyFilePath"/> will throw an
    /// <see cref="ArgumentException"/>.
    /// </remarks>
    public string? ServiceAccountKeyFilePath
    {
        get => _serviceAccountKeyFilePath;
        set
        {
            if (User != null || CredentialsProvider != null || EnableMetadataCredentials)
            {
                throw new ArgumentException("'ServiceAccountKeyFilePath' cannot be set. " +
                                            "You have properties that are mutually exclusive.",
                    nameof(ServiceAccountKeyFilePath));
            }

            _serviceAccountKeyFilePath = value;
            SaveValue(nameof(ServiceAccountKeyFilePath), value);
        }
    }

    private string? _serviceAccountKeyFilePath;

    /// <summary>
    /// Enables Yandex.Cloud metadata service authentication.
    /// </summary>
    /// <remarks>
    /// When set to <c>true</c>, the driver will use
    /// <c>Ydb.Sdk.Yc.MetadataProvider</c> to obtain credentials from the
    /// Yandex.Cloud metadata service. This authentication method works
    /// only inside Yandex.Cloud virtual machines and Cloud Functions.
    ///
    /// This property is mutually exclusive with:
    /// <list type="bullet">
    ///   <item><description><see cref="User"/></description></item>
    ///   <item><description><see cref="CredentialsProvider"/></description></item>
    ///   <item><description><see cref="ServiceAccountKeyFilePath"/></description></item>
    /// </list>
    ///
    /// If any of these properties is already set, assigning
    /// <see cref="EnableMetadataCredentials"/> will throw an
    /// <see cref="ArgumentException"/>.
    /// </remarks>
    public bool EnableMetadataCredentials
    {
        get => _enableMetadataCredentials;
        set
        {
            if (User != null || CredentialsProvider != null || ServiceAccountKeyFilePath != null)
            {
                throw new ArgumentException("'EnableMetadataCredentials' cannot be set. " +
                                            "You have properties that are mutually exclusive.",
                    nameof(EnableMetadataCredentials));
            }

            _enableMetadataCredentials = value;
            SaveValue(nameof(EnableMetadataCredentials), value);
        }
    }

    private bool _enableMetadataCredentials;

    /// <summary>
    /// Gets or sets an optional name for this connection pool, used as a metric tag.
    /// </summary>
    /// <remarks>
    /// When set, this value is reported as the <c>ydb.query.session.pool.name</c> attribute on
    /// connection-pool metrics. Useful when multiple pools connect to the same database and you need
    /// to distinguish them in dashboards.
    /// <para>Default value: null (the connection string without the password is used instead).</para>
    /// </remarks>
    public string? PoolName
    {
        get => _poolName;
        set
        {
            _poolName = value;
            SaveValue(nameof(PoolName), value);
        }
    }

    private string? _poolName;

    /// <summary>
    /// Gets or sets the logger factory for logging operations.
    /// </summary>
    /// <remarks>
    /// Specifies the logger factory used for creating loggers throughout the SDK.
    /// <para>Default value: NullLoggerFactory.Instance (no logging).</para>
    /// </remarks>
    public ILoggerFactory LoggerFactory { get; init; } = NullLoggerFactory.Instance;

    /// <summary>
    /// Gets or sets the credentials provider for authentication.
    /// </summary>
    /// <remarks>
    /// Specifies an <see cref="ICredentialsProvider"/> used for authenticating with
    /// the YDB server. This allows you to plug in external/custom authentication
    /// mechanisms, including providers from optional packages (for example,
    /// <c>Ydb.Sdk.Yc.ServiceAccountProvider</c>, <c>Ydb.Sdk.Yc.MetadataProvider</c>)
    /// or your own implementations of <see cref="ICredentialsProvider"/>.
    ///
    /// This property is mutually exclusive with:
    /// <list type="bullet">
    ///   <item><description><see cref="User"/></description></item>
    ///   <item><description><see cref="ServiceAccountKeyFilePath"/></description></item>
    ///   <item><description><see cref="EnableMetadataCredentials"/></description></item>
    /// </list>
    ///
    /// If any of these properties is already set, assigning
    /// <see cref="CredentialsProvider"/> will throw an
    /// <see cref="ArgumentException"/>.
    ///
    /// <para>Default value: <see langword="null"/> (no external credentials provider is used).</para>
    /// </remarks>
    public ICredentialsProvider? CredentialsProvider
    {
        get => _credentialsProvider;
        init
        {
            if (value != null && (User != null || ServiceAccountKeyFilePath != null || EnableMetadataCredentials))
            {
                throw new ArgumentException("'CredentialsProvider' cannot be set. " +
                                            "You have properties that are mutually exclusive.",
                    nameof(CredentialsProvider));
            }

            _credentialsProvider = value;
        }
    }

    private readonly ICredentialsProvider? _credentialsProvider;

    /// <summary>
    /// Gets or sets the collection of server certificates for TLS verification.
    /// </summary>
    /// <remarks>
    /// Specifies additional server certificates to trust for TLS verification.
    /// If not provided, the system certificate store is used.
    /// <para>Default value: null.</para>
    /// </remarks>
    public X509Certificate2Collection? ServerCertificates { get; init; }

    /// <summary>
    /// Gets or sets an HTTP proxy used for gRPC connections.
    /// </summary>
    /// <remarks>
    /// When set, all gRPC channels (discovery, session, and auth) are created through this proxy.
    /// Proxy credentials should be supplied via <see cref="IWebProxy.Credentials"/>
    /// (for example on <see cref="WebProxy"/>); they are not part of the connection string.
    /// <para>Default value: <see langword="null"/> (system proxy settings / direct connection).</para>
    /// </remarks>
    public IWebProxy? Proxy { get; init; }

    /// <summary>
    /// Optional client component identifier appended to the <c>x-ydb-sdk-build-info</c> chain
    /// on every call. Intended for frameworks layered on top of the ADO.NET provider
    /// (e.g. EntityFrameworkCore.Ydb). When set, it is part of the driver/session pool key.
    /// </summary>
    /// <remarks>
    /// Expected format: <c>component-name/SemVer</c>, where <c>component-name</c> is a
    /// stable lowercase identifier (e.g. <c>entity-framework-core-ydb</c>) and
    /// <c>SemVer</c> is the framework's own version (e.g. <c>1.2.3</c>).
    /// Example: <c>ef-core/1.2.3</c>.
    /// </remarks>
    internal string? ClientInfo { get; init; }

    private void SaveValue(string propertyName, object? value)
    {
        if (value == null)
        {
            Remove(propertyName);
        }
        else
        {
            base[propertyName] = value;
        }
    }

    public override object this[string keyword]
    {
        get => base[keyword];
#pragma warning disable CS8765 // Nullability of type of parameter doesn't match overridden member (possibly because of nullability attributes).
        [param: AllowNull]
        set
#pragma warning restore CS8765 // Nullability of type of parameter doesn't match overridden member (possibly because of nullability attributes).
        {
            if (!YdbConnectionOption.KeyToOption.TryGetValue(keyword, out var option))
            {
                throw new ArgumentException("Key doesn't support: " + keyword);
            }

            // ReSharper disable once ConditionIsAlwaysTrueOrFalseAccordingToNullableAPIContract
            if (value == null)
            {
                Remove(keyword);
                return;
            }

            option.UpdateConnectionBuilder(this, keyword, value);
        }
    }

    /// <summary>
    /// Session-pool key. Includes <see cref="ClientInfo"/> and <see cref="Proxy"/> identity when set
    /// so builders that differ only by code-only options do not share a pool.
    /// </summary>
    internal string PoolKey => ConnectionString + ClientInfoKeyFragment + ProxyKeyFragment;

    internal string ConnectionStringWithoutPassword =>
        new YdbConnectionStringBuilder(ConnectionString) { Password = null }.ConnectionString;

    internal string Endpoint => $"{Host}:{Port}";

    string IDriverFactory.Endpoint => Endpoint;

    string IDriverFactory.Database => Database;

    string IDriverFactory.GrpcConnectionString =>
        $"UseTls={UseTls};Host={Host};Port={Port};Database={Database};User={User};Password={Password};" +
        $"ConnectTimeout={ConnectTimeout};KeepAlivePingDelay={KeepAlivePingDelay};KeepAlivePingTimeout={KeepAlivePingTimeout};" +
        $"EnableMultipleHttp2Connections={EnableMultipleHttp2Connections};MaxSendMessageSize={MaxSendMessageSize};" +
        $"MaxReceiveMessageSize={MaxReceiveMessageSize};DisableDiscovery={DisableDiscovery};" +
        $"ServiceAccountKeyFilePath={ServiceAccountKeyFilePath};EnableMetadataCredentials={EnableMetadataCredentials};" +
        $"EnablePreferNearestDcBalancing={EnablePreferNearestDcBalancing}" + ClientInfoKeyFragment + ProxyKeyFragment;

    private string ClientInfoKeyFragment => ClientInfo is null ? string.Empty : $";ClientInfo={ClientInfo}";

    /// <summary>
    /// Stable cache-key fragment for <see cref="Proxy"/> (address + username, never password).
    /// </summary>
    private string ProxyKeyFragment
    {
        get
        {
            if (Proxy is null)
            {
                return string.Empty;
            }

            var address = Proxy is WebProxy webProxy
                ? webProxy.Address
                : Proxy.GetProxy(new Uri($"{(UseTls ? "https" : "http")}://{Endpoint}/"));

            var fragment = $";Proxy={address}";
            if (address is null || Proxy.Credentials is null)
            {
                return fragment;
            }

            var userName = Proxy.Credentials.GetCredential(address, string.Empty)?.UserName;
            return string.IsNullOrEmpty(userName) ? fragment : $"{fragment};ProxyUser={userName}";
        }
    }

    internal EndpointInfo EndpointInfo => new(0, UseTls, Host, (uint)Port, "Unknown");

    /// <summary>
    /// <c>x-ydb-sdk-build-info</c> value for every call (base SDK token plus the client chain).
    /// Observability adoption tokens are appended only on Discovery via <c>AppendObservabilityChain</c>.
    /// </summary>
    internal Metadata CallMetadata => new()
    {
        { YdbMetadata.RpcDatabaseHeader, Database },
        { YdbMetadata.RpcClientPid, ProcessId },
        {
            YdbMetadata.RpcSdkInfoHeader, ClientInfo is null
                ? $"ydb-dotnet-sdk/{YdbSdkVersion.Value};{YdbMetadata.AdoNetClientInfo}"
                : $"ydb-dotnet-sdk/{YdbSdkVersion.Value};{YdbMetadata.AdoNetClientInfo};{ClientInfo}"
        }
    };

    private static readonly string ProcessId = Environment.ProcessId.ToString();

    // The driver works with a snapshot of the settings, as NpgsqlDataSource does
    internal YdbConnectionStringBuilder Clone() => new(ConnectionString)
    {
        LoggerFactory = LoggerFactory,
        CredentialsProvider = CredentialsProvider,
        ServerCertificates = ServerCertificates,
        Proxy = Proxy,
        ClientInfo = ClientInfo
    };

    async Task<IDriver> IDriverFactory.CreateAsync()
    {
        var settings = Clone();

        return DisableDiscovery
            ? new DirectGrpcChannelDriver(settings)
            : await Driver.CreateInitialized(settings, new GrpcChannelFactory(settings))
                .ConfigureAwait(false);
    }

    public override void Clear()
    {
        base.Clear();
        InitDefaultValues();
    }

    private abstract class YdbConnectionOption
    {
        private static readonly Func<string, object, int> IntExtractor = (key, value) =>
        {
            return value switch
            {
                int intValue => intValue,
                string strValue => int.TryParse(strValue.Trim(), out var result)
                    ? result
                    : throw new ArgumentException("Invalid value for integer conversion"),
                _ => UnexpectedArgumentException<int>(key, value)
            };
        };

        private static readonly Func<string, object, string> StringExtractor = (key, value) =>
        {
            return value switch
            {
                string strValue => strValue,
                _ => UnexpectedArgumentException<string>(key, value)
            };
        };

        private static readonly Func<string, object, bool> BoolExtractor = (key, value) =>
        {
            return value switch
            {
                bool boolValue => boolValue,
                string strValue => strValue.ToLowerInvariant() switch
                {
                    "on" or "true" or "1" => true,
                    "off" or "false" or "0" => false,
                    _ => throw new ArgumentException("Invalid value for boolean conversion")
                },
                _ => UnexpectedArgumentException<bool>(key, value)
            };
        };

        [DoesNotReturn]
        private static T UnexpectedArgumentException<T>(string key, object value) =>
            throw new ArgumentException($"Expected type {typeof(T)} for key {key}, but actual {value.GetType()}");

        public static readonly Dictionary<string, YdbConnectionOption> KeyToOption = new();

        static YdbConnectionOption()
        {
            AddOption(new YdbConnectionOption<int>(IntExtractor, (builder, port) => builder.Port = port), "Port");
            AddOption(new YdbConnectionOption<string>(StringExtractor, (builder, host) => builder.Host = host), "Host");
            AddOption(new YdbConnectionOption<string>(StringExtractor,
                (builder, database) => builder.Database = database), "Database");
            AddOption(new YdbConnectionOption<string>(StringExtractor,
                (builder, user) => builder.User = user), "User", "Username", "UserId", "User Id");
            AddOption(new YdbConnectionOption<string>(StringExtractor,
                (builder, password) => builder.Password = password), "Password", "PWD", "PSW");
            AddOption(new YdbConnectionOption<int>(IntExtractor,
                    (builder, maxPoolSize) => builder.MaxPoolSize = maxPoolSize),
                "Maximum Pool Size", "MaximumPoolSize", "Max Pool Size", "MaxPoolSize");
            AddOption(new YdbConnectionOption<int>(IntExtractor,
                    (builder, minPoolSize) => builder.MinPoolSize = minPoolSize),
                "Minimum Pool Size", "MinimumPoolSize", "Min Pool Size", "MinPoolSize");
            AddOption(new YdbConnectionOption<bool>(BoolExtractor, (builder, useTls) => builder.UseTls = useTls),
                "UseTls", "Use Tls");
            AddOption(new YdbConnectionOption<string>(StringExtractor,
                    (builder, rootCertificate) => builder.RootCertificate = rootCertificate),
                "RootCertificate", "Root Certificate");
            AddOption(new YdbConnectionOption<int>(IntExtractor,
                    (builder, connectTimeout) => builder.ConnectTimeout = connectTimeout),
                "ConnectTimeout", "Connect Timeout");
            AddOption(new YdbConnectionOption<int>(IntExtractor,
                    (builder, keepAlivePingDelay) => builder.KeepAlivePingDelay = keepAlivePingDelay),
                "KeepAlivePingDelay", "Keep Alive Ping Delay");
            AddOption(new YdbConnectionOption<int>(IntExtractor,
                    (builder, keepAlivePingTimeout) => builder.KeepAlivePingTimeout = keepAlivePingTimeout),
                "KeepAlivePingTimeout", "Keep Alive Ping Timeout");
            AddOption(new YdbConnectionOption<bool>(BoolExtractor, (builder, enableMultipleHttp2Connections) =>
                    builder.EnableMultipleHttp2Connections = enableMultipleHttp2Connections),
                "EnableMultipleHttp2Connections", "Enable Multiple Http2 Connections");
            AddOption(new YdbConnectionOption<int>(IntExtractor, (builder, maxSendMessageSize) =>
                builder.MaxSendMessageSize = maxSendMessageSize), "MaxSendMessageSize", "Max Send Message Size");
            AddOption(new YdbConnectionOption<int>(IntExtractor, (builder, maxReceiveMessageSize) =>
                    builder.MaxReceiveMessageSize = maxReceiveMessageSize),
                "MaxReceiveMessageSize", "Max Receive Message Size");
            AddOption(new YdbConnectionOption<bool>(BoolExtractor, (builder, disableDiscovery) =>
                builder.DisableDiscovery = disableDiscovery), "DisableDiscovery", "Disable Discovery");
            AddOption(new YdbConnectionOption<int>(IntExtractor,
                    (builder, createSessionTimeout) => builder.CreateSessionTimeout = createSessionTimeout),
                "CreateSessionTimeout", "Create Session Timeout");
            AddOption(new YdbConnectionOption<int>(IntExtractor,
                    (builder, sessionIdleTimeout) => builder.SessionIdleTimeout = sessionIdleTimeout),
                "SessionIdleTimeout", "Session Idle Timeout");
            AddOption(new YdbConnectionOption<bool>(BoolExtractor,
                    (builder, disableServerBalancer) => builder.DisableServerBalancer = disableServerBalancer),
                "DisableServerBalancer", "Disable Server Balancer");
            AddOption(new YdbConnectionOption<bool>(BoolExtractor,
                    (builder, enableImplicitSession) => builder.EnableImplicitSession = enableImplicitSession),
                "EnableImplicitSession", "Enable Implicit Session");
            AddOption(new YdbConnectionOption<bool>(BoolExtractor, (builder, enlist) => builder.Enlist = enlist),
                "Enlist");
            AddOption(new YdbConnectionOption<string>(StringExtractor, (builder, serviceAccountKeyFilePath) =>
                    builder.ServiceAccountKeyFilePath = serviceAccountKeyFilePath),
                "ServiceAccountKeyFilePath", "Service Account Key File Path");
            AddOption(new YdbConnectionOption<bool>(BoolExtractor, (builder, enableMetadataCredentials) =>
                    builder.EnableMetadataCredentials = enableMetadataCredentials),
                "EnableMetadataCredentials", "Enable Metadata Credentials");
            AddOption(new YdbConnectionOption<bool>(BoolExtractor,
                    (builder, enablePreferNearestDcBalancing) =>
                        builder.EnablePreferNearestDcBalancing = enablePreferNearestDcBalancing),
                "EnablePreferNearestDcBalancing", "Enable Prefer Nearest Dc Balancing");
            AddOption(new YdbConnectionOption<string>(StringExtractor,
                    (builder, poolName) => builder.PoolName = poolName),
                "PoolName", "Pool Name");
        }

        private static void AddOption(YdbConnectionOption option, params string[] keys)
        {
            foreach (var key in keys)
            {
                KeyToOption.Add(key.Trim(), option);
                KeyToOption.Add(key.ToLower(), option);
            }
        }

        public abstract void UpdateConnectionBuilder(YdbConnectionStringBuilder builder, string key, object value);
    }

    private class YdbConnectionOption<T> : YdbConnectionOption
    {
        private Func<string, object, T> Extract { get; }
        private Action<YdbConnectionStringBuilder, T> ConnectionBuilderSetter { get; }

        internal YdbConnectionOption(Func<string, object, T> extract,
            Action<YdbConnectionStringBuilder, T> connectionBuilderSetter)
        {
            Extract = extract;
            ConnectionBuilderSetter = connectionBuilderSetter;
        }

        public override void UpdateConnectionBuilder(YdbConnectionStringBuilder builder, string key, object value)
        {
            var extractedValue = Extract(key, value);
            ConnectionBuilderSetter(builder, extractedValue);
        }
    }
}
