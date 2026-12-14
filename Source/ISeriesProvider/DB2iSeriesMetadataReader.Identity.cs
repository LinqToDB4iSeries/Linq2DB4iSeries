using System;
using System.Reflection;

using LinqToDB.Mapping;

namespace LinqToDB.DataProvider.DB2iSeries
{
	internal partial class DB2iSeriesMetadataReader
	{
		// Match the Identity entities without requiring ASP.NET Core in the provider's target frameworks.
		private MappingAttribute[] GetIdentityMappingAttributes(Type _, MemberInfo memberInfo)
		{
			var declaringType = memberInfo.DeclaringType;
			if (memberInfo is not PropertyInfo || declaringType?.IsGenericType != true
				|| declaringType.Assembly.GetName().Name != "Microsoft.Extensions.Identity.Stores")
				return [];

			return (declaringType.GetGenericTypeDefinition().FullName, memberInfo.Name) switch
			{
				// Identity uses equality predicates on ClaimValue, which requires a comparable type.
				("Microsoft.AspNetCore.Identity.IdentityUserClaim`1" or "Microsoft.AspNetCore.Identity.IdentityRoleClaim`1", "ClaimValue")
					=> [new ColumnAttribute { Configuration = providerName, DataType = DataType.NVarChar, Length = 2000 }],
				("Microsoft.AspNetCore.Identity.IdentityUserToken`1", "Value") or
				("Microsoft.AspNetCore.Identity.IdentityUserPasskey`1", "Data")
					=> [new ColumnAttribute { Configuration = providerName, DataType = DataType.NText }],
				("Microsoft.AspNetCore.Identity.IdentityUser`1", "LockoutEnd")
					=> [new DataTypeAttribute(DataType.DateTime2) { Configuration = providerName }, LockoutEndAsUtc()],
				_ => []
			};
		}

		// Mirrors linq2db.Identity's Mapping/DefaultMappings.cs (LockoutEndAsUtc for DB2 LUW).
		// Truncate to whole seconds so rounding cannot overflow a permanent lockout (DateTimeOffset.MaxValue).
		private ValueConverterAttribute LockoutEndAsUtc() => new()
		{
			Configuration = providerName,
			ValueConverter = new ValueConverter<DateTimeOffset?, DateTime?>(
				v => v == null ? null : new DateTime(v.Value.UtcTicks - v.Value.UtcTicks % TimeSpan.TicksPerSecond, DateTimeKind.Utc),
				v => v == null ? null : new DateTimeOffset(DateTime.SpecifyKind(v.Value, DateTimeKind.Utc)),
				handlesNulls: true),
		};
	}
}
