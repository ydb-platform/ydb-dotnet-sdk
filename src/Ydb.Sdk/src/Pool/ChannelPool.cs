using System.Collections.Concurrent;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.Extensions.Logging;
using Ydb.Sdk.Ado;

namespace Ydb.Sdk.Pool;

internal class ChannelPool<T>(ILoggerFactory loggerFactory, IChannelFactory<T> channelFactory) : IAsyncDisposable
    where T : ChannelBase, IDisposable
{
    private readonly ConcurrentDictionary<string, Lazy<T>> _channels = new();

    private readonly ILogger<ChannelPool<T>> _logger = loggerFactory.CreateLogger<ChannelPool<T>>();

    public T GetChannel(EndpointInfo endpointInfo) => _channels.GetOrAdd(endpointInfo.Endpoint,
        new Lazy<T>(() => channelFactory.CreateChannel(endpointInfo.Endpoint))).Value;

    public async ValueTask RemoveChannels(IReadOnlyList<EndpointInfo> removedEndpoints)
    {
        var shutdownGrpcChannels = new List<T>();

        foreach (var endpoint in removedEndpoints)
        {
            if (_channels.TryRemove(endpoint.Endpoint, out var lazyGrpcChannel) && lazyGrpcChannel.IsValueCreated)
            {
                shutdownGrpcChannels.Add(lazyGrpcChannel.Value);
            }
        }

        await ShutdownChannels(shutdownGrpcChannels).ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);

        await ShutdownChannels([
                .._channels.Values
                    .Where(lazyChannel => lazyChannel.IsValueCreated)
                    .Select(lazyChannel => lazyChannel.Value)
            ]
        ).ConfigureAwait(false);
    }

    private async ValueTask ShutdownChannels(ICollection<T> channels)
    {
        foreach (var channel in channels)
        {
            try
            {
                await channel.ShutdownAsync().ConfigureAwait(false);
            }
            catch (Exception e)
            {
                _logger.LogError(e, "Error occurred while shutting down the channel!");
            }

            channel.Dispose();
        }
    }
}

public interface IChannelFactory<out T> where T : ChannelBase, IDisposable
{
    T CreateChannel(string endpoint);
}

internal class GrpcChannelFactory : IChannelFactory<GrpcChannel>
{
    private readonly YdbConnectionStringBuilder _settings;
    private readonly ILogger<GrpcChannelFactory> _logger;
    private readonly X509Certificate2Collection _serverCertificates = [];

    internal GrpcChannelFactory(YdbConnectionStringBuilder settings)
    {
        _settings = settings;
        _logger = settings.LoggerFactory.CreateLogger<GrpcChannelFactory>();

        if (settings.RootCertificate != null)
        {
            _serverCertificates.Add(new X509Certificate2(X509Certificate.CreateFromCertFile(settings.RootCertificate)));
        }

        if (settings.ServerCertificates != null)
        {
            _serverCertificates.AddRange(settings.ServerCertificates);
        }
    }

    public GrpcChannel CreateChannel(string endpoint)
    {
        _logger.LogDebug("Initializing new gRPC channel for endpoint {Endpoint}", endpoint);

        var channelOptions = new GrpcChannelOptions
        {
            LoggerFactory = _settings.LoggerFactory,
            DisposeHttpClient = true,
            MaxSendMessageSize = _settings.MaxSendMessageSize,
            MaxReceiveMessageSize = _settings.MaxReceiveMessageSize
        };

        var httpHandler = new SocketsHttpHandler
        {
            ConnectTimeout = Seconds(_settings.ConnectTimeout),
            // https://github.com/grpc/proposal/blob/master/A8-client-side-keepalive.md
            KeepAlivePingDelay = Seconds(_settings.KeepAlivePingDelay),
            KeepAlivePingTimeout = Seconds(_settings.KeepAlivePingTimeout),
            KeepAlivePingPolicy = HttpKeepAlivePingPolicy.Always,
            EnableMultipleHttp2Connections = _settings.EnableMultipleHttp2Connections
        };

        if (_settings.Proxy is not null)
        {
            httpHandler.Proxy = _settings.Proxy;
            httpHandler.UseProxy = true;
        }

        // https://github.com/grpc/grpc-dotnet/issues/2312#issuecomment-1790661801
        httpHandler.Properties["__GrpcLoadBalancingDisabled"] = true;

        channelOptions.HttpHandler = httpHandler;

        if (_serverCertificates.Count == 0)
        {
            return GrpcChannel.ForAddress(endpoint, channelOptions);
        }

        httpHandler.SslOptions.RemoteCertificateValidationCallback +=
            (_, certificate, chain, sslPolicyErrors) =>
            {
                if (sslPolicyErrors == SslPolicyErrors.None)
                {
                    return true;
                }

                if (certificate is null || chain is null)
                {
                    return false;
                }

                try
                {
                    chain.ChainPolicy.VerificationFlags = X509VerificationFlags.AllowUnknownCertificateAuthority;
                    chain.ChainPolicy.ExtraStore.AddRange(_serverCertificates);

                    return chain.Build(new X509Certificate2(certificate)) &&
                           chain.ChainElements.Any(chainElement => _serverCertificates.Any(trustedCert =>
                               chainElement.Certificate.Thumbprint == trustedCert.Thumbprint));
                }
                catch (Exception e)
                {
                    _logger.LogError(e, "Failed to verify remote certificate!");

                    return false;
                }
            };

        return GrpcChannel.ForAddress(endpoint, channelOptions);
    }

    internal static TimeSpan Seconds(int seconds) =>
        seconds == 0 ? Timeout.InfiniteTimeSpan : TimeSpan.FromSeconds(seconds);
}
