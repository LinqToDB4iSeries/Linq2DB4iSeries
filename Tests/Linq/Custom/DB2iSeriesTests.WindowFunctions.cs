using System;
using System.Linq;

using LinqToDB;

using NUnit.Framework;
using Shouldly;
using Tests.Model;

namespace Tests.DataProvider
{
	public partial class DB2iSeriesTests
	{
		[Sql.Expression("FIRST_VALUE({0}) OVER (ORDER BY {1} ROWS BETWEEN CURRENT ROW AND CURRENT ROW)",
			IsWindowFunction = true, ServerSideOnly = true)]
		static bool CustomFirstValue(bool value, int orderBy) => throw new InvalidOperationException();

		[Test]
		public void CustomWindowFunctionConvertsPredicateArgument([DataSources] string context)
		{
			using var db = new TestDataConnection(context);
			var query = db.Person
				.Where(person => person.ID == 1 || person.ID == 2)
				.OrderBy(person => person.ID)
				.Select(person => CustomFirstValue(person.ID > 1, person.ID));

			query.ToArray().ShouldBe(new[] { false, true });
		}
	}
}
