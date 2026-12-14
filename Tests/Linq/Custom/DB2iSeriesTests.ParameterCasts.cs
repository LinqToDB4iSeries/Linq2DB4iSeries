using System;
using System.Collections.Generic;
using System.Linq;

using LinqToDB;
using LinqToDB.Data;
using LinqToDB.Mapping;

using NUnit.Framework;
using Shouldly;

namespace Tests.DataProvider
{
	// Db2 for i PREPARE documents where parameter markers need an explicit type.
	// https://www.ibm.com/docs/en/i/7.4.0?topic=statements-prepare
	public partial class DB2iSeriesTests
	{
		sealed class ParameterCastRow
		{
			[Column] public int Id { get; set; }
		}

		sealed class EnumerableParameterCastRow
		{
			[Column] public int Id { get; set; }
			[Column(DataType = DataType.VarChar)] public string? Text { get; set; }
			[Column(DataType = DataType.Decimal)] public decimal Amount { get; set; }
			[Column(DataType = DataType.VarChar)] public string? NullText { get; set; }
		}

		sealed class ParameterCastAssignmentRow
		{
			[PrimaryKey] public int Id { get; set; }
			[Column(DataType = DataType.VarChar, Length = 320)] public string? TextValue { get; set; }
			[Column(DataType = DataType.Decimal, Precision = 18, Scale = 12)] public decimal Amount { get; set; }
		}

		sealed class ParameterCastTimestampRow
		{
			[Column] public int Id { get; set; }
			[Column(DataType = DataType.DateTime2)] public DateTime OccurredAt { get; set; }
		}

		sealed class ParameterCastBinaryTimestampRow
		{
			[PrimaryKey] public int Id { get; set; }
			[Column(DataType = DataType.DateTime2, Precision = 6)] public DateTime? OccurredAt { get; set; }
			[Column(DataType = DataType.VarBinary, Length = 16)] public byte[]? Payload { get; set; }
		}

		[Sql.Function("TRANSLATE", ServerSideOnly = true)]
		static string? TranslateParameterCastInput(string input) => throw new ServerSideOnlyException(nameof(TranslateParameterCastInput));

		[Sql.Function("DECFLOAT_FORMAT", ServerSideOnly = true)]
		static decimal ParseFormattedParameterCastInput(string input, string format) => throw new ServerSideOnlyException(nameof(ParseFormattedParameterCastInput));

		[Test]
		public void SharedParameterInProjectionAndPredicate([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(SharedParameterInProjectionAndPredicate),
				[new ParameterCastRow { Id = 7 }, new ParameterCastRow { Id = 42 }]);
			var value = 42;
			var query = table
				.Where(row => row.Id == value)
				.Select(row => new { row.Id, Value = Sql.AsSql(value) });

			var result = query.Single();
			result.Id.ShouldBe(42);
			result.Value.ShouldBe(42);

			value = 7;
			result = query.Single();
			result.Id.ShouldBe(7);
			result.Value.ShouldBe(7);
		}

		[Test]
		public void ExistsOverSetDifferenceWithParameterProjections([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(ExistsOverSetDifferenceWithParameterProjections),
				[new ParameterCastRow { Id = 1 }]);
			var left = 17;
			var right = 23;
			// The first column matches. EXCEPT must also compare the second column.
			var query = from outer in table
				let difference = table.Where(row => row.Id == outer.Id)
					.Select(row => new { row.Id, Value = Sql.AsSql(left) })
					.Except(table.Select(row => new { row.Id, Value = Sql.AsSql(right) }))
				select new { Exists = difference.Any(), NotExists = !difference.Any() };

			var result = query.Single();
			result.Exists.ShouldBeTrue();
			result.NotExists.ShouldBeFalse();
			right = 17;
			result = query.Single();
			result.Exists.ShouldBeFalse();
			result.NotExists.ShouldBeTrue();
		}

		[Test]
		public void ExistsInCaseInsideWhere([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(ExistsInCaseInsideWhere),
				[new ParameterCastRow { Id = 1 }, new ParameterCastRow { Id = 2 }]);
			var query = table.Where(outer => (table.Any(row => row.Id < outer.Id) ? outer.Id : -outer.Id) > 0);

			query.Single().Id.ShouldBe(2);
		}

		[Test]
		public void ExistsOverParameterizedTake([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(ExistsOverParameterizedTake),
				[new ParameterCastRow { Id = 1 }]);
			var limit = 0;
			var query = table.Select(_ => table.Take(limit).Any());

			query.Single().ShouldBeFalse();
			limit = 1;
			query.Single().ShouldBeTrue();
		}

		[Test]
		public void CaseResultParameters([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(CaseResultParameters),
				[new ParameterCastRow { Id = 1 }, new ParameterCastRow { Id = 2 }]);
			var first = "first";
			var second = new string('x', 300);

			var result = table.OrderBy(row => row.Id)
				.Select(row => row.Id == 1 ? Sql.AsSql(first) : Sql.AsSql(second))
				.ToArray();

			result.ShouldBe([first, second]);
		}

		[Test]
		public void CaseParameterOrNull([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(CaseParameterOrNull),
				[new ParameterCastRow { Id = 1 }, new ParameterCastRow { Id = 2 }]);
			int? value = 27;

			var result = table.OrderBy(row => row.Id)
				.Select(row => row.Id == 1 ? Sql.AsSql(value) : null)
				.ToArray();

			result.ShouldBe([27, null]);
		}

		[Test]
		public void CoalesceWithOnlyParameters([DataSources] string context)
		{
			using var db = GetDataContext(context);
			int? first = null;
			int? fallback = 17;
			var query = db.SelectQuery(() => Sql.AsSql(first) ?? Sql.AsSql(fallback));

			query.Single().ShouldBe(17);

			first = 23;
			query.Single().ShouldBe(23);
		}

		[Test]
		public void NullIfWithOnlyParameters([DataSources] string context)
		{
			using var db = GetDataContext(context);
			int? value = 17;
			int? compareTo = 17;
			var query = db.SelectQuery(() => Sql.AsSql(Sql.NullIf(Sql.AsSql(value), Sql.AsSql(compareTo))));

			query.Single().ShouldBeNull();

			compareTo = 23;
			query.Single().ShouldBe(17);
		}

		[Test]
		public void TranslateFirstArgumentParameter([DataSources] string context)
		{
			using var db = GetDataContext(context);
			var input = "aBc123";

			db.SelectQuery(() => TranslateParameterCastInput(input)).Single().ShouldBe("ABC123");
		}

		[Test]
		public void DecimalFormatSecondArgumentParameter([DataSources] string context)
		{
			using var db = GetDataContext(context);
			var format = "9999MI";

			// Return an integer so the assertion does not depend on the driver's DECFLOAT reader.
			db.SelectQuery(() => (int)ParseFormattedParameterCastInput("1234-", format)).Single().ShouldBe(-1234);
		}

		[Test]
		public void ScalarFunctionArgumentParameter([DataSources] string context)
		{
			using var db = GetDataContext(context);
			int? input = -17;

			db.SelectQuery(() => Sql.AsSql(Sql.Abs(Sql.AsSql(input)))).Single().ShouldBe(17);
		}

		[Test]
		public void ConvertCapturedParametersBetweenTypes([DataSources] string context)
		{
			using var db = GetDataContext(context);
			var text = "+0017";
			var number = 12.375m;
			var result = db.SelectQuery(() => new
			{
				Integer  = Sql.AsSql(Sql.ConvertTo<int>.From(Sql.AsSql(text))),
				Fraction = (double)Sql.AsSql(number),
			}).Single();

			result.Integer.ShouldBe(17);
			result.Fraction.ShouldBe(12.375);
		}

		[Test]
		public void AggregateArgumentParameter([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(AggregateArgumentParameter),
				[new ParameterCastRow { Id = 1 }, new ParameterCastRow { Id = 2 }]);
			var amount = 12;

			table.Sum(_ => Sql.AsSql(amount)).ShouldBe(24);
		}

		[Test]
		public void BitwiseNegationParameterInPredicate([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(BitwiseNegationParameterInPredicate),
				[new ParameterCastRow { Id = -43 }, new ParameterCastRow { Id = 42 }]);
			var mask = 42;

			table.Single(row => row.Id == ~Sql.AsSql(mask)).Id.ShouldBe(-43);
		}

		[Test]
		public void BinaryBitwiseFunctionsWithOnlyParameters([DataSources] string context)
		{
			using var db = GetDataContext(context);
			var left = 12;
			var right = 10;

			var result = db.SelectQuery(() => new
			{
				And = Sql.AsSql(left) & Sql.AsSql(right),
				Or  = Sql.AsSql(left) | Sql.AsSql(right),
				Xor = Sql.AsSql(left) ^ Sql.AsSql(right),
			}).Single();

			result.And.ShouldBe(8);
			result.Or.ShouldBe(14);
			result.Xor.ShouldBe(6);
		}

		[Test]
		public void TimestampDifferenceWithParameter([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(TimestampDifferenceWithParameter),
				[new ParameterCastTimestampRow { Id = 1, OccurredAt = new DateTime(2026, 1, 2, 0, 0, 1) }]);
			var start = new DateTime(2026, 1, 1, 23, 59, 59);
			var query = table.Select(row => Sql.AsSql((row.OccurredAt - Sql.AsSql(start)).TotalSeconds));

			query.Single().ShouldBe(2.0);

			start = start.AddSeconds(3);
			query.Single().ShouldBe(-1.0);
		}

		[Test]
		public void CollectionParameterInProjection([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(CollectionParameterInProjection), [
				new ParameterCastRow { Id = 1 },
				new ParameterCastRow { Id = 2 },
				new ParameterCastRow { Id = 3 },
			]);
			var ids = new[] { 2, 3 };

			var result = table.OrderBy(row => row.Id)
				.Select(row => ids.Contains(row.Id))
				.ToArray();

			result.ShouldBe([false, true, true]);
		}

		[Test]
		public void IntegralRangeAndMembershipWithParameters([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(IntegralRangeAndMembershipWithParameters), [
				new ParameterCastRow { Id = 1 },
				new ParameterCastRow { Id = 2 },
				new ParameterCastRow { Id = 7 },
				new ParameterCastRow { Id = 10 },
				new ParameterCastRow { Id = 11 },
			]);
			var lower = 2;
			var upper = 10;

			table.Where(row => row.Id.Between(lower, upper))
				.OrderBy(row => row.Id).Select(row => row.Id).ToArray().ShouldBe([2, 7, 10]);
			table.Where(row => new[] { Sql.AsSql(lower), Sql.AsSql(upper) }.Contains(row.Id))
				.OrderBy(row => row.Id).Select(row => row.Id).ToArray().ShouldBe([2, 10]);
		}

		[Test]
		public void RangeWithOnlyParametersUsesNumericOrdering([DataSources] string context)
		{
			using var db = GetDataContext(context);
			var value = 2;
			var lower = 1;
			var upper = 10;
			var query = db.SelectQuery(() => 1)
				.Where(_ => Sql.AsSql(value).Between(Sql.AsSql(lower), Sql.AsSql(upper)));

			query.ToArray().ShouldBe([1]);

			value = 11;
			query.ToArray().ShouldBeEmpty();
		}

		[Test]
		public void MembershipWithOnlyParametersUsesNumericEquality([DataSources] string context)
		{
			using var db = GetDataContext(context);
			var value = 2.00m;
			var first = 2m;
			var second = 10.125m;
			var query = db.SelectQuery(() => 1)
				.Where(_ => new[] { Sql.AsSql(first), Sql.AsSql(second) }.Contains(Sql.AsSql(value)));

			query.ToArray().ShouldBe([1]);

			value = 2.001m;
			query.ToArray().ShouldBeEmpty();

			value = 10.125m;
			query.ToArray().ShouldBe([1]);
		}

		[Test]
		public void DecimalComparisonPreservesParameterScale([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(DecimalComparisonPreservesParameterScale), [
				new ParameterCastAssignmentRow { Id = 1, Amount = 1.123456789012m },
				new ParameterCastAssignmentRow { Id = 2, Amount = 1.123456789013m },
			]);
			var threshold = 1.1234567890129m;

			table.Where(row => row.Amount < threshold).Select(row => row.Id).Single().ShouldBe(1);
		}

		[Test]
		public void ParameterizedOffsetAndFetch([DataSources] string context)
		{
			using var db = GetDataContext(context, options => options.UseParameterizeTakeSkip(true));
			using var table = db.CreateLocalTable(nameof(ParameterizedOffsetAndFetch), [
				new ParameterCastRow { Id = 1 },
				new ParameterCastRow { Id = 2 },
				new ParameterCastRow { Id = 10 },
				new ParameterCastRow { Id = 11 },
			]);
			var skip = 1;
			var take = 2;

			table.OrderBy(row => row.Id).Select(row => row.Id).Skip(skip).Take(take)
				.ToArray().ShouldBe([2, 10]);
		}

		[Test]
		public void EnumerableValuesParameterCastsUseCurrentValues([DataSources] string context)
		{
			using var db = GetDataContext(context);
			var rows = new List<EnumerableParameterCastRow>
			{
				new() { Id = 1, Text = "short", Amount = 1.2m },
			};
			var query = rows.AsQueryable(db, b => b.Parameterize()).OrderBy(row => row.Id);
			var first = query.ToArray().Single();
			first.Id.ShouldBe(1);
			first.Text.ShouldBe("short");
			first.Amount.ShouldBe(1.2m);
			first.NullText.ShouldBeNull();

			rows[0].Text = new string('x', 300);
			rows[0].Amount = 1.123456789012m;
			rows.Add(new EnumerableParameterCastRow { Id = 2, Text = "other", Amount = 2.5m });

			var result = query.ToArray();
			result.Select(row => row.Id).ShouldBe([1, 2]);
			result[0].Text.ShouldBe(rows[0].Text);
			result[0].Amount.ShouldBe(rows[0].Amount);
			result[0].NullText.ShouldBeNull();
			result[1].Text.ShouldBe("other");
			result[1].Amount.ShouldBe(2.5m);
			result[1].NullText.ShouldBeNull();
		}

		[Test]
		public void InlineEnumerableValuesWithEntirelyNullColumn([DataSources] string context)
		{
			using var db = GetDataContext(context);
			var rows = new[]
			{
				new EnumerableParameterCastRow { Id = 1, Text = "first", Amount = 1m },
				new EnumerableParameterCastRow { Id = 2, Text = "second", Amount = 2m },
			};

			var result = rows.AsQueryable(db, options => options.Inline()).OrderBy(row => row.Id).ToArray();

			result.Select(row => row.Id).ShouldBe([1, 2]);
			result.Select(row => row.NullText).ShouldBe([null, null]);
		}

		[Test]
		public void InsertAndUpdateAssignmentParameters([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable<ParameterCastAssignmentRow>(nameof(InsertAndUpdateAssignmentParameters));
			var id = 1;
			string? text = new string('x', 300);
			var amount = 1.123456789012m;

			table.Insert(() => new ParameterCastAssignmentRow { Id = id, TextValue = text, Amount = amount });
			var inserted = table.Single();
			inserted.Id.ShouldBe(id);
			inserted.TextValue.ShouldBe(text);
			inserted.Amount.ShouldBe(amount);

			text = null;
			amount = 2.123456789012m;
			table.Where(row => row.Id == id)
				.Set(row => row.TextValue, () => text)
				.Set(row => row.Amount, () => amount)
				.Update();

			var updated = table.Single();
			updated.Id.ShouldBe(id);
			updated.TextValue.ShouldBeNull();
			updated.Amount.ShouldBe(amount);
		}

		[Test]
		public void MultipleRowsBulkCopyPreservesDecimalValues(
			[DataSources(false)] string context,
			[Values] bool useParameters)
		{
			using var db = GetDataConnection(context);
			using var table = db.CreateLocalTable<ParameterCastAssignmentRow>(nameof(MultipleRowsBulkCopyPreservesDecimalValues));
			var rows = new[]
			{
				new ParameterCastAssignmentRow { Id = 1, Amount = 1.2m },
				new ParameterCastAssignmentRow { Id = 2, Amount = -12345.123456789012m },
				new ParameterCastAssignmentRow { Id = 3, Amount = 0.000000000001m },
			};

			table.BulkCopy(new BulkCopyOptions { BulkCopyType = BulkCopyType.MultipleRows, UseParameters = useParameters }, rows);

			var stored = table.OrderBy(row => row.Id).ToArray();
			stored.Select(row => row.Id).ShouldBe(rows.Select(row => row.Id));
			stored.Select(row => row.Amount).ShouldBe(rows.Select(row => row.Amount));
		}

		[Test]
		public void TimestampAndBinaryAssignmentParameters([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable<ParameterCastBinaryTimestampRow>(nameof(TimestampAndBinaryAssignmentParameters));
			DateTime? occurredAt = new DateTime(2026, 1, 2, 3, 4, 5).AddTicks(1234560);
			byte[]? payload = [0x00, 0x7F, 0xFF];

			table.Insert(() => new ParameterCastBinaryTimestampRow { Id = 1, OccurredAt = occurredAt, Payload = payload });
			var inserted = table.Single();
			inserted.OccurredAt.ShouldBe(occurredAt);
			inserted.Payload.ShouldBe(payload);

			occurredAt = occurredAt.Value.AddTicks(6543210);
			payload = [0xFF, 0x00];
			var row = table.Where(item => item.Id == 1);
			row.Set(item => item.OccurredAt, () => occurredAt)
				.Set(item => item.Payload, () => payload)
				.Update();

			var updated = row.Single();
			updated.OccurredAt.ShouldBe(occurredAt);
			updated.Payload.ShouldBe(payload);

			occurredAt = null;
			payload = null;
			row.Set(item => item.OccurredAt, () => occurredAt)
				.Set(item => item.Payload, () => payload)
				.Update();

			var cleared = row.Single();
			cleared.OccurredAt.ShouldBeNull();
			cleared.Payload.ShouldBeNull();
		}

		[Test]
		public void MergeSourceAndAssignmentParameters([MergeDataContextSource] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable<ParameterCastAssignmentRow>(nameof(MergeSourceAndAssignmentParameters));
			table.Insert(() => new ParameterCastAssignmentRow { Id = 1, TextValue = "before", Amount = 1m });
			var source = new[] { new ParameterCastRow { Id = 1 }, new ParameterCastRow { Id = 2 } }
				.AsQueryable(db, b => b.Parameterize());
			var text = new string('y', 310);
			var amount = 3.123456789012m;

			table.Merge().Using(source).On((target, row) => target.Id == row.Id)
				.UpdateWhenMatched((target, row) => new ParameterCastAssignmentRow { TextValue = text, Amount = amount })
				.InsertWhenNotMatched(row => new ParameterCastAssignmentRow { Id = row.Id, TextValue = text, Amount = amount })
				.Merge();

			var result = table.OrderBy(row => row.Id).ToArray();
			result.Select(row => row.Id).ShouldBe([1, 2]);
			foreach (var row in result)
			{
				row.TextValue.ShouldBe(text);
				row.Amount.ShouldBe(amount);
			}
		}

		[Test]
		public void UpsertProjectsParameterKey([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable<ParameterCastAssignmentRow>(nameof(UpsertProjectsParameterKey));
			var id = 17;
			var original = 1.123456789012m;
			var replacement = 2.123456789012m;

			void Upsert() => table.InsertOrUpdate(
				() => new ParameterCastAssignmentRow { Id = id, Amount = original },
				_ => new ParameterCastAssignmentRow { Amount = replacement },
				() => new ParameterCastAssignmentRow { Id = id });

			Upsert();
			var inserted = table.Single();
			inserted.Id.ShouldBe(17);
			inserted.Amount.ShouldBe(original);

			Upsert();
			var updated = table.Single();
			updated.Id.ShouldBe(17);
			updated.Amount.ShouldBe(replacement);
		}

		[Test]
		public void NullSafeComparisonWithParameter([DataSources] string context)
		{
			using var db = GetDataContext(context);
			var text = new string('a', 300);
			using var table = db.CreateLocalTable(nameof(NullSafeComparisonWithParameter), [
				new ParameterCastAssignmentRow { Id = 1, TextValue = text },
				new ParameterCastAssignmentRow { Id = 2, TextValue = text + "b" },
				new ParameterCastAssignmentRow { Id = 3 },
			]);
			string? value = text;
			var query = table.Where(row => row.TextValue.IsNotDistinctFrom(value)).Select(row => row.Id);

			query.Single().ShouldBe(1);

			value = null;
			query.Single().ShouldBe(3);
		}

		[Test]
		public void DecimalParameterCastUsesCurrentValue([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(DecimalParameterCastUsesCurrentValue),
				[new ParameterCastRow { Id = 1 }]);
			var value = 1.2m;
			var query = table.Select(row => Sql.AsSql(value));

			query.Single().ShouldBe(1.2m);
			value = 12345.6789m;
			query.Single().ShouldBe(12345.6789m);
		}
	}
}
