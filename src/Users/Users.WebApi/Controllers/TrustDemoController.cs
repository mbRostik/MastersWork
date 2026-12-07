using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using Users.Domain.Entities;
using Users.Domain.Enums;
using Users.Infrastructure.Data;

namespace Users.WebApi.Controllers;

[ApiController]
[AllowAnonymous]
[Route("user/demo")]
public class TrustDemoController(UserDbContext database,
    ILogger<TrustDemoController> logger) : ControllerBase
{
    private const string DemoUserId = "00000000-0000-4000-8000-000000000544";

    [HttpPost("prepare")]
    public async Task<IActionResult> Prepare(CancellationToken cancellationToken)
    {
        await database.Database.MigrateAsync(cancellationToken);
        var user = await database.Users.SingleOrDefaultAsync(user => user.Id == DemoUserId, cancellationToken);
        if (user == null)
        {
            var sex = await database.Sexes.FirstOrDefaultAsync(sex => sex.SexType == SexType.UnIdentify, cancellationToken);
            if (sex == null)
            {
                sex = new Sex { SexType = SexType.UnIdentify };
                database.Sexes.Add(sex);
                await database.SaveChangesAsync(cancellationToken);
            }
            user = new User
            {
                Id = DemoUserId, Name = "Trust System Demo", NickName = "trust_demo_544",
                Email = "demo@trust-system.local", Phone = "", Bio = "Local demonstration account",
                Photo = Array.Empty<byte>(), DateOfBirth = new DateTime(2000, 1, 1), SexId = sex.Id,
                ReputationScore = 0,
            };
            database.Users.Add(user);
            await database.SaveChangesAsync(cancellationToken);
            logger.LogInformation("DEMO: created the local demonstration account");
        }
        return Ok(new { userId = user.Id, reputation = user.ReputationScore ?? 0 });
    }

    [HttpGet("status")]
    public async Task<IActionResult> Status(CancellationToken cancellationToken)
    {
        var user = await database.Users.AsNoTracking().Where(user => user.Id == DemoUserId)
            .Select(user => new { userId = user.Id, reputation = user.ReputationScore ?? 0 })
            .SingleOrDefaultAsync(cancellationToken);
        return user == null ? NotFound() : Ok(user);
    }
}
