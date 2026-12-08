using System.Linq;

using LinqToDB;

using NUnit.Framework;
using Shouldly;

namespace Tests.DataProvider
{
	public partial class DB2iSeriesTests
	{
		[Test]
		public void IntegerMembershipWithOnlyParameters([DataSources] string context)
		{
			using var db = GetDataContext(context);
			var value = 2;
			var first = 2;
			var second = 10;
			var source = db.SelectQuery(() => 1);
			var query = source.Where(_ => new[] { Sql.AsSql(first), Sql.AsSql(second) }.Contains(Sql.AsSql(value)));
			var negated = source.Where(_ => !new[] { Sql.AsSql(first), Sql.AsSql(second) }.Contains(Sql.AsSql(value)));

			query.ToArray().ShouldBe([1]);
			negated.ToArray().ShouldBeEmpty();
			value = 1;
			query.ToArray().ShouldBeEmpty();
			negated.ToArray().ShouldBe([1]);
			first = second = int.MinValue;
			value = int.MinValue;
			query.ToArray().ShouldBe([1]);
			second = value = int.MaxValue;
			query.ToArray().ShouldBe([1]);

			var third = -10;
			var fourth = -1;
			var fifth = 0;
			var sixth = 1;
			var seventh = 2;
			var eighth = 7;
			var ninth = 10;
			var tenth = 11;
			var longList = source.Where(_ => new[]
			{
				Sql.AsSql(first), Sql.AsSql(second), Sql.AsSql(third), Sql.AsSql(fourth), Sql.AsSql(fifth),
				Sql.AsSql(sixth), Sql.AsSql(seventh), Sql.AsSql(eighth), Sql.AsSql(ninth), Sql.AsSql(tenth),
			}.Contains(Sql.AsSql(value)));

			value = -10;
			longList.ToArray().ShouldBe([1]);
			third = -11;
			longList.ToArray().ShouldBeEmpty();
			value = int.MaxValue;
			longList.ToArray().ShouldBe([1]);
		}

		[Test]
		public void IntegerRangeWithOnlyParameters([DataSources] string context)
		{
			using var db = GetDataContext(context);
			var value = 0;
			var lower = 1;
			var upper = 10;
			var source = db.SelectQuery(() => 1);
			var query = source.Where(_ => Sql.AsSql(value).Between(Sql.AsSql(lower), Sql.AsSql(upper)));
			var negated = source.Where(_ => !Sql.AsSql(value).Between(Sql.AsSql(lower), Sql.AsSql(upper)));

			query.ToArray().ShouldBeEmpty();
			value = 1;
			query.ToArray().ShouldBe([1]);
			value = 2;
			query.ToArray().ShouldBe([1]);
			value = 10;
			query.ToArray().ShouldBe([1]);
			value = 11;
			query.ToArray().ShouldBeEmpty();
			negated.ToArray().ShouldBe([1]);

			lower = -10;
			upper = -1;
			value = -2;
			query.ToArray().ShouldBe([1]);
			negated.ToArray().ShouldBeEmpty();
			(lower, upper) = (upper, lower);
			query.ToArray().ShouldBeEmpty();
			negated.ToArray().ShouldBe([1]);

			var fraction = 1.125m;
			var decimalLower = 1.12m;
			var decimalUpper = 1.13m;
			var decimalRange = source.Where(_ =>
				Sql.AsSql(fraction).Between(Sql.AsSql(decimalLower), Sql.AsSql(decimalUpper)));
			decimalRange.ToArray().ShouldBe([1]);
			fraction = 1.131m;
			decimalRange.ToArray().ShouldBeEmpty();
		}

		[Test]
		public void IntegerComparisonWithOnlyParameters([DataSources] string context)
		{
			using var db = GetDataContext(context);
			var left = 2;
			var right = 10;
			var source = db.SelectQuery(() => 1);
			var ordered = source.Where(_ => Sql.AsSql(left) < Sql.AsSql(right)).Select(_ => Sql.AsSql(right));
			var reversed = source.Where(_ => Sql.AsSql(right) > Sql.AsSql(left)).Select(_ => Sql.AsSql(left));
			var equal = source.Where(_ => Sql.AsSql(left) == Sql.AsSql(right));

			ordered.ToArray().ShouldBe([10]);
			reversed.ToArray().ShouldBe([2]);
			equal.ToArray().ShouldBeEmpty();
			right = 2;
			equal.ToArray().ShouldBe([1]);
			ordered.ToArray().ShouldBeEmpty();
			left = int.MinValue;
			right = int.MaxValue;
			ordered.ToArray().ShouldBe([int.MaxValue]);
			reversed.ToArray().ShouldBe([int.MinValue]);
			(left, right) = (right, left);
			ordered.ToArray().ShouldBeEmpty();
			reversed.ToArray().ShouldBeEmpty();
		}

		[Test]
		public void IntegerComparisonThroughDerivedTable([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(IntegerComparisonThroughDerivedTable),
				[new ParameterCastRow { Id = 2 }, new ParameterCastRow { Id = 10 }]);
			var derived = table.Select(row => row.Id).AsSubQuery();
			var value = 2;
			var query = from id in derived
				join row in table on id equals row.Id
				where id == Sql.AsSql(value)
				select Sql.AsSql(value) + row.Id;

			query.ToArray().ShouldBe([4]);
			value = 10;
			query.ToArray().ShouldBe([20]);
			value = 7;
			query.ToArray().ShouldBeEmpty();

			var widened = table.Select(row => (long)row.Id + int.MaxValue).AsSubQuery();
			widened.Where(id => id > Sql.AsSql(value)).Count().ShouldBe(2);
		}

		[Test]
		public void IntegerComparisonWithExplicitlyTypedLiteral([DataSources] string context)
		{
			using var db = GetDataContext(context);
			var value = int.MinValue;
			var source = db.SelectQuery(() => 1);
			var equal = source.Where(_ => Sql.AsSql(value) == Sql.ConvertTo<int>.From(Sql.ToSql((long)int.MinValue)));
			var ordered = source.Where(_ => Sql.ConvertTo<int>.From(Sql.ToSql((long)int.MaxValue)) > Sql.AsSql(value));
			var wideLiteral = source.Where(_ => Sql.AsSql(value) < Sql.ConvertTo<long>.From(Sql.ToSql(2147483648m)));

			equal.ToArray().ShouldBe([1]);
			ordered.ToArray().ShouldBe([1]);
			value = int.MaxValue;
			equal.ToArray().ShouldBeEmpty();
			ordered.ToArray().ShouldBeEmpty();
			wideLiteral.ToArray().ShouldBe([1]);
		}
	}
}
