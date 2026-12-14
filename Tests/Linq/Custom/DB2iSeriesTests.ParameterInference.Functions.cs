using System;
using System.Data.Common;
using System.Linq;

using LinqToDB;
using LinqToDB.Mapping;

using NUnit.Framework;
using Shouldly;

namespace Tests.DataProvider
{
	public partial class DB2iSeriesTests
	{
		sealed class SubstringParameterRow
		{
			[Column(DataType = DataType.NVarChar, Length = 16)] public string Text { get; set; } = null!;
		}

		[Sql.Function("BITANDNOT", ServerSideOnly = true)]
		static int BitAndNotParameter(int left, int right) => throw new ServerSideOnlyException(nameof(BitAndNotParameter));

		[Sql.Function("IFNULL", ServerSideOnly = true, IsNullable = Sql.IsNullableType.IfAllParametersNullable)]
		static int? IfNullParameter(int? left, int? right) => throw new ServerSideOnlyException(nameof(IfNullParameter));

		[Sql.Function("VALUE", ServerSideOnly = true, IsNullable = Sql.IsNullableType.IfAllParametersNullable)]
		static int? ValueParameter(int? left, int? right) => throw new ServerSideOnlyException(nameof(ValueParameter));

		[Sql.Function("MIN", ServerSideOnly = true, IsNullable = Sql.IsNullableType.IfAnyParameterNullable)]
		static int? ScalarMinParameter(int? left, int? right) => throw new ServerSideOnlyException(nameof(ScalarMinParameter));

		[Sql.Function("MAX", ServerSideOnly = true, IsNullable = Sql.IsNullableType.IfAnyParameterNullable)]
		static int? ScalarMaxParameter(int? left, int? right) => throw new ServerSideOnlyException(nameof(ScalarMaxParameter));

		[Test]
		public void SubstringIntegerArguments([DataSources] string context)
		{
			using var db = GetDataContext(context);
			const string text = "AβéZ";
			using var table = db.CreateLocalTable(nameof(SubstringIntegerArguments), [new SubstringParameterRow { Text = text }]);
			var start = 2;
			var offset = 1;
			var length = 2;
			var query = table.Select(row => new
			{
				SqlSubstring = Sql.Substring(row.Text, Sql.AsSql(start), Sql.AsSql(length)),
				ClrSubstring = row.Text.Substring(Sql.AsSql(offset), Sql.AsSql(length)),
			});

			var result = query.Single();
			result.SqlSubstring.ShouldBe("βé");
			result.ClrSubstring.ShouldBe("βé");
			start = 4;
			offset = 3;
			length = 1;
			result = query.Single();
			result.SqlSubstring.ShouldBe("Z");
			result.ClrSubstring.ShouldBe("Z");
			length = 0;
			result = query.Single();
			result.SqlSubstring.ShouldBeEmpty();
			result.ClrSubstring.ShouldBeEmpty();
		}

		[Test]
		public void ArithmeticIntegerArguments([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(ArithmeticIntegerArguments),
				[new ParameterCastRow { Id = -3 }]);
			var value = 2;
			var other = -3;
			var query = table.Select(row => new
			{
				Add = row.Id + Sql.AsSql(value),
				Subtract = Sql.AsSql(value) - row.Id,
				Multiply = row.Id * Sql.AsSql(value),
				Markers = Sql.AsSql(value) + Sql.AsSql(other),
			});

			var result = query.Single();
			result.Add.ShouldBe(-1);
			result.Subtract.ShouldBe(5);
			result.Multiply.ShouldBe(-6);
			result.Markers.ShouldBe(-1);
			value = 0;
			result = query.Single();
			result.Add.ShouldBe(-3);
			result.Subtract.ShouldBe(3);
			result.Multiply.ShouldBe(0);
			result.Markers.ShouldBe(-3);

			value = int.MaxValue;
			other = -1;
			var boundary = db.SelectQuery(() => (int?)(Sql.AsSql(value) + Sql.AsSql(other)));
			boundary.Single().ShouldBe(int.MaxValue - 1);
			other = 1;
			long typedValue = value;
			long typedOther = other;
			var explicitlyTyped = db.SelectQuery(() =>
				(int?)(Sql.ConvertTo<int>.From(Sql.AsSql(typedValue)) + Sql.ConvertTo<int>.From(Sql.AsSql(typedOther))));
			GetParameterInferenceOutcome(boundary).ShouldBe(GetParameterInferenceOutcome(explicitlyTyped));
		}

		[Test]
		public void DivisionIntegerArguments([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(DivisionIntegerArguments),
				[new ParameterCastRow { Id = 8 }]);
			var value = 3;
			var numerator = 8;
			var query = table.Select(row => new
			{
				LeftColumn = row.Id / Sql.AsSql(value),
				RightColumn = Sql.AsSql(value) / row.Id,
				Markers = Sql.AsSql(numerator) / Sql.AsSql(value),
			});

			var result = query.Single();
			result.LeftColumn.ShouldBe(2);
			result.RightColumn.ShouldBe(0);
			result.Markers.ShouldBe(2);
			value = -3;
			result = query.Single();
			result.LeftColumn.ShouldBe(-2);
			result.Markers.ShouldBe(-2);
			value = -15;
			query.Single().RightColumn.ShouldBe(-1);

			value = 0;
			long typedValue = value;
			var inferred = table.Select(row => (int?)(row.Id / Sql.AsSql(value)));
			var explicitlyTyped = table.Select(row => (int?)(row.Id / Sql.ConvertTo<int>.From(Sql.AsSql(typedValue))));
			GetParameterInferenceOutcome(inferred).ShouldBe(GetParameterInferenceOutcome(explicitlyTyped));
		}

		[Test]
		public void BitwiseIntegerArguments([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(BitwiseIntegerArguments),
				[new ParameterCastRow { Id = -13 }]);
			var mask = 10;
			var input = -13;
			var query = table.Select(row => new
			{
				And = row.Id & Sql.AsSql(mask),
				Or = Sql.AsSql(mask) | row.Id,
				Xor = Sql.AsSql(input) ^ Sql.AsSql(mask),
				AndNot = BitAndNotParameter(Sql.AsSql(input), Sql.AsSql(mask)),
				Not = ~Sql.AsSql(mask),
			});

			foreach (var next in new[] { 10, -5 })
			{
				mask = next;
				var result = query.Single();
				result.And.ShouldBe(input & mask);
				result.Or.ShouldBe(input | mask);
				result.Xor.ShouldBe(input ^ mask);
				result.AndNot.ShouldBe(input & ~mask);
				result.Not.ShouldBe(~mask);
			}
		}

		[Test]
		public void CoalesceIntegerArguments([DataSources] string context)
		{
			using var db = GetDataContext(context);
			int? first = null;
			int? middle = null;
			int? last = -3;
			var query = db.SelectQuery(() => new
			{
				Coalesce = Sql.AsSql(first) ?? Sql.AsSql(middle) ?? Sql.AsSql(last),
				IfNull = IfNullParameter(Sql.AsSql(first), Sql.AsSql(last)),
				Value = ValueParameter(Sql.AsSql(first), Sql.AsSql(last)),
			});

			var result = query.Single();
			result.Coalesce.ShouldBe(-3);
			result.IfNull.ShouldBe(-3);
			result.Value.ShouldBe(-3);
			last = null;
			result = query.Single();
			result.Coalesce.ShouldBeNull();
			result.IfNull.ShouldBeNull();
			result.Value.ShouldBeNull();
			middle = 11;
			query.Single().Coalesce.ShouldBe(11);
			first = 7;
			result = query.Single();
			result.Coalesce.ShouldBe(7);
			result.IfNull.ShouldBe(7);
			result.Value.ShouldBe(7);
		}

		[Test]
		public void NullIfAndScalarMinMaxIntegerArguments([DataSources] string context)
		{
			using var db = GetDataContext(context);
			int? first = null;
			int? second = 10;
			var nullIf = db.SelectQuery(() => Sql.NullIf(Sql.AsSql(first), Sql.AsSql(second)));
			var minimum = db.SelectQuery(() => ScalarMinParameter(Sql.AsSql(first), Sql.AsSql(second)));
			var maximum = db.SelectQuery(() => ScalarMaxParameter(Sql.AsSql(first), Sql.AsSql(second)));

			nullIf.Single().ShouldBeNull();
			minimum.Single().ShouldBeNull();
			maximum.Single().ShouldBeNull();
			first = 10;
			nullIf.Single().ShouldBeNull();
			minimum.Single().ShouldBe(10);
			maximum.Single().ShouldBe(10);
			second = -2;
			nullIf.Single().ShouldBe(10);
			minimum.Single().ShouldBe(-2);
			maximum.Single().ShouldBe(10);

			var a = 2;
			var b = 10;
			var translated = db.SelectQuery(() => new
			{
				Minimum = Math.Min(Sql.AsSql(a), Sql.AsSql(b)),
				Maximum = Math.Max(Sql.AsSql(a), Sql.AsSql(b)),
			});
			translated.Single().Minimum.ShouldBe(2);
			translated.Single().Maximum.ShouldBe(10);
			a = 20;
			translated.Single().Minimum.ShouldBe(10);
			translated.Single().Maximum.ShouldBe(20);
		}

		[Test]
		public void PaddingIntegerArguments([DataSources] string context)
		{
			using var db = GetDataContext(context);
			var text = "ab";
			int? length = 4;
			var query = db.SelectQuery(() => new
			{
				Left = Sql.PadLeft(Sql.AsSql(text), Sql.AsSql(length), '.'),
				Right = Sql.PadRight(Sql.AsSql(text), Sql.AsSql(length), '.'),
			});

			var result = query.Single();
			result.Left.ShouldBe("..ab");
			result.Right.ShouldBe("ab..");
			length = 1;
			result = query.Single();
			result.Left.ShouldBe("a");
			result.Right.ShouldBe("a");
			length = null;
			result = query.Single();
			result.Left.ShouldBeNull();
			result.Right.ShouldBeNull();
			length = -1;
			long typedLength = length.Value;
			var explicitlyTyped = db.SelectQuery(() => new
			{
				Left = Sql.PadLeft(Sql.AsSql(text), Sql.ConvertTo<int>.From(Sql.AsSql(typedLength)), '.'),
				Right = Sql.PadRight(Sql.AsSql(text), Sql.ConvertTo<int>.From(Sql.AsSql(typedLength)), '.'),
			});
			GetParameterInferenceOutcome(query).ShouldBe(GetParameterInferenceOutcome(explicitlyTyped));
		}

		private static (T? Result, Type? ErrorType, int? ErrorCode) GetParameterInferenceOutcome<T>(IQueryable<T> query)
		{
			// A driver can surface an exception or return a result for a server warning.
			try
			{
				return (query.Single(), null, null);
			}
			catch (DbException error)
			{
				return (default, error.GetType(), error.ErrorCode);
			}
		}
	}
}
