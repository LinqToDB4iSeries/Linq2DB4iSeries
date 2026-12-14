using System;
using System.Linq;

using LinqToDB;
using LinqToDB.Mapping;

using NUnit.Framework;
using Shouldly;

namespace Tests.DataProvider
{
	public partial class DB2iSeriesTests
	{
		enum PredicateNullStatus
		{
			[MapValue("OPEN")] Open,
			[MapValue("CLOSED")] Closed,
		}

		sealed class PredicateNullRow
		{
			[Column] public int Id { get; set; }
			[Column(DataType = DataType.VarChar, Length = 6)] public PredicateNullStatus? Status { get; set; }
		}

		[Test]
		public void CapturedInCollectionPreservesSqlNulls([DataSources] string context)
		{
			using var db = GetDataContext(context, options => options.UseCompareNulls(CompareNulls.LikeSql));
			using var table = db.CreateLocalTable(nameof(PredicateNullRow),
			[
				new PredicateNullRow { Id = 1, Status = PredicateNullStatus.Open },
				new PredicateNullRow { Id = 2, Status = PredicateNullStatus.Closed },
				new PredicateNullRow { Id = 3 },
			]);

			PredicateNullStatus?[] statuses = [null, null];
			var included = table.Where(row => row.Status.In(statuses)).Select(row => row.Id);
			var excluded = table.Where(row => row.Status.NotIn(statuses));

			included.ToArray().ShouldBeEmpty();
			excluded.Count().ShouldBe(0);

			statuses = [PredicateNullStatus.Open, null];
			included.ToArray().ShouldBe(new[] { 1 });
			excluded.Count().ShouldBe(0);

			statuses = Array.Empty<PredicateNullStatus?>();
			included.ToArray().ShouldBeEmpty();
			excluded.Count().ShouldBe(3);
		}

		[Test]
		public void InlineNullConversionsPreserveValues([DataSources] string context)
		{
			using var db = GetDataContext(context);
			db.InlineParameters = true;

			string? input = "42";
			var query = db.SelectQuery(() => new
			{
				Integer = Sql.AsSql(Sql.ConvertTo<int?>.From(Sql.AsSql(input))),
				PaddedLength = Sql.AsSql(Sql.Length(Sql.Convert(Sql.Types.Char(6), Sql.AsSql(input)))),
				Bare = Sql.AsSql(input),
			});

			var result = query.Single();
			result.Integer.ShouldBe(42);
			result.PaddedLength.ShouldBe(6);
			result.Bare.ShouldBe("42");

			input = null;
			result = query.Single();
			result.Integer.ShouldBeNull();
			result.PaddedLength.ShouldBeNull();
			result.Bare.ShouldBeNull();
		}

		sealed class PredicateNullMergeRow
		{
			[PrimaryKey] public int Id { get; set; }
			[Column(DataType = DataType.VarChar, Length = 6)] public string? Text { get; set; }
			[Column(DataType = DataType.Decimal, Precision = 8, Scale = 2)] public decimal? Amount { get; set; }
		}

		[Test]
		public void MergeValuesPreserveMixedAndAllNullColumns([MergeDataContextSource] string context)
		{
			using var db = GetDataContext(context);
			db.InlineParameters = true;
			using var table = db.CreateLocalTable<PredicateNullMergeRow>(nameof(PredicateNullMergeRow));

			table.Merge()
				.Using(new[]
				{
					new PredicateNullMergeRow { Id = 1 },
					new PredicateNullMergeRow { Id = 2, Text = "OPEN" },
				})
				.OnTargetKey()
				.InsertWhenNotMatched()
				.Merge();

			var rows = table.OrderBy(row => row.Id).ToArray();
			rows.Select(row => row.Id).ShouldBe(new[] { 1, 2 });
			rows[0].Text.ShouldBeNull();
			rows[1].Text.ShouldBe("OPEN");
			rows[0].Amount.ShouldBeNull();
			rows[1].Amount.ShouldBeNull();
		}
	}
}
