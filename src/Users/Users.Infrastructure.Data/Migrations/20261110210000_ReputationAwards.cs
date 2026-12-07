using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Users.Infrastructure.Data.Migrations;

[DbContext(typeof(UserDbContext))]
[Migration("20261110210000_ReputationAwards")]
public class ReputationAwards : Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            IF OBJECT_ID(N'ReputationAwards', N'U') IS NULL
                CREATE TABLE [ReputationAwards]
                (
                    [PostId] int NOT NULL,
                    CONSTRAINT [PK_ReputationAwards] PRIMARY KEY ([PostId])
                );
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) => migrationBuilder.DropTable("ReputationAwards");
}
