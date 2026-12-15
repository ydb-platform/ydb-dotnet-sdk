using System.IdentityModel.Tokens.Jwt;
using Grpc.Core;
using Ydb.Auth;
using Ydb.Auth.V1;
using Ydb.Sdk.Ado;
using Ydb.Sdk.Ado.Internal;
using Ydb.Sdk.Ado.RetryPolicy;
using Ydb.Sdk.Pool;

namespace Ydb.Sdk.Auth;

internal class StaticCredentialsAuthClient<T> : IAuthClient where T : ChannelBase, IDisposable
{
    private static readonly YdbRetryPolicyExecutor RetryPolicyExecutor =
        new(YdbRetryPolicy.IdempotenceDefault, "ydb.Login");

    private readonly YdbConnectionStringBuilder _settings;
    private readonly IChannelFactory<T> _channelFactory;

    internal StaticCredentialsAuthClient(YdbConnectionStringBuilder settings, IChannelFactory<T> channelFactory)
    {
        _settings = settings;
        _channelFactory = channelFactory;
    }

    public Task<TokenResponse> FetchToken() => RetryPolicyExecutor.ExecuteAsync(async _ =>
    {
        var token = await Login().ConfigureAwait(false);

        return new TokenResponse(token, new JwtSecurityToken(token).ValidTo);
    });

    private async Task<string> Login()
    {
        var request = new LoginRequest { User = _settings.User };

        if (_settings.Password is not null)
        {
            request.Password = _settings.Password;
        }

        using var channel = _channelFactory.CreateChannel(_settings.EndpointInfo.Endpoint);

        var response = await new AuthService.AuthServiceClient(channel)
            .LoginAsync(request, _settings.CallMetadata).ResponseAsync.ConfigureAwait(false);

        var operation = response.Operation;

        return operation.Status.IsNotSuccess()
            ? throw YdbException.FromServer(operation.Status, operation.Issues)
            : operation.Result.Unpack<LoginResult>().Token;
    }
}
