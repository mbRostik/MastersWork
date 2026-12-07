using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Filters;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace MessageBus.Security;

public static class InternalServiceAccess
{
    public const string Header = "X-Internal-Api-Key";

    public static string Key(IConfiguration configuration)
    {
        var value = configuration["TRUST_INTERNAL_API_KEY"];
        if (string.IsNullOrWhiteSpace(value))
        {
            // Manual .NET launch uses the same private configuration as launch.bat.
            for (var directory = new DirectoryInfo(Directory.GetCurrentDirectory()); directory != null; directory = directory.Parent)
            {
                var file = Path.Combine(directory.FullName, "trust-system.json");
                if (!File.Exists(file)) continue;
                using var json = JsonDocument.Parse(File.ReadAllText(file));
                if (json.RootElement.TryGetProperty("TRUST_INTERNAL_API_KEY", out var key)) value = key.GetString();
                break;
            }
        }
        if (value == null || value.Length < 32) throw new InvalidOperationException("Configure TRUST_INTERNAL_API_KEY with at least 32 characters.");
        return value;
    }

    public static bool Matches(string expected, string supplied) => CryptographicOperations.FixedTimeEquals(
        SHA256.HashData(Encoding.UTF8.GetBytes(expected)), SHA256.HashData(Encoding.UTF8.GetBytes(supplied)));
}

[AttributeUsage(AttributeTargets.Method)]
public sealed class InternalServiceOnlyAttribute : Attribute, IAuthorizationFilter
{
    public void OnAuthorization(AuthorizationFilterContext context)
    {
        var configuration = context.HttpContext.RequestServices.GetRequiredService<IConfiguration>();
        string expected;
        try { expected = InternalServiceAccess.Key(configuration); }
        catch (InvalidOperationException) { context.Result = new StatusCodeResult(503); return; }
        var supplied = context.HttpContext.Request.Headers[InternalServiceAccess.Header].ToString();
        if (string.IsNullOrEmpty(supplied) || !InternalServiceAccess.Matches(expected, supplied)) context.Result = new UnauthorizedResult();
    }
}
