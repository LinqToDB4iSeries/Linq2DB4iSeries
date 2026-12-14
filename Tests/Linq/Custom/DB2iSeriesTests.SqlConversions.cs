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
		sealed class ExplicitConversionRow
		{
			[Column(DataType = DataType.Decimal, Precision = 20, Scale = 8)] public decimal DecimalValue { get; set; }
			[Column(DataType = DataType.Decimal, Precision = 18, Scale = 6)] public decimal MoneyValue { get; set; }
			[Column(DataType = DataType.VarChar, Length = 40, CanBeNull = false)] public string TimestampText { get; set; } = null!;
			[Column(DataType = DataType.NVarChar, Length = 40, CanBeNull = false)] public string UnicodeText { get; set; } = null!;
		}

		sealed class GenericConversionRow
		{
			[Column(DataType = DataType.VarChar, Length = 40, CanBeNull = false)] public string NumberText { get; set; } = null!;
			[Column(DataType = DataType.VarChar, Length = 40, CanBeNull = true)] public string? UnsignedText { get; set; }
			[Column] public double Fraction { get; set; }
			[Column(DataType = DataType.DateTime2, Precision = 6)] public DateTime Timestamp { get; set; }
		}

		sealed class StringConversionRow
		{
			[Column(DataType = DataType.VarChar, Length = 40, CanBeNull = false)] public string Text { get; set; } = null!;
			[Column(DataType = DataType.NVarChar, Length = 40, CanBeNull = false)] public string UnicodeText { get; set; } = null!;
			[Column] public int Number { get; set; }
		}

		sealed class BinaryConversionRow
		{
			[Column(DataType = DataType.VarBinary, Length = 4, CanBeNull = false)] public byte[] Bytes { get; set; } = null!;
		}

		sealed class LargeStringConversionRow
		{
			[Column(DataType = DataType.NVarChar, Length = 6000, CanBeNull = false)] public string UnicodeText { get; set; } = null!;
		}

		sealed class NullableConversionRow
		{
			[Column(DataType = DataType.VarChar, Length = 40, CanBeNull = true)] public string? Text { get; set; }
		}

		[Test]
		public void ExplicitSqlTypesReturnConvertedValues([DataSources] string context)
		{
			const string unicode = "漢字Ω";
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(ExplicitSqlTypesReturnConvertedValues),
			[
				new ExplicitConversionRow
				{
					DecimalValue  = -12345.12345678m,
					MoneyValue    = 12345.123456m,
					TimestampText = "2024-02-29 12:34:56",
					UnicodeText   = unicode,
				},
			]);

			// Db2 uses the SQL job's decimal separator for casts in both directions.
			var query = from row in table
				let decimalText = Sql.Convert(Sql.Types.VarChar(40), row.DecimalValue)
				let moneyText = Sql.Convert(Sql.Types.VarChar(40), row.MoneyValue)
				select new
				{
					Decimal        = Sql.Convert(Sql.Types.Decimal(18, 6), decimalText),
					Money          = Sql.Convert(Sql.Types.Money, moneyText),
					SmallMoney     = Sql.Convert(Sql.Types.SmallMoney, moneyText),
					Timestamp      = Sql.Convert(Sql.Types.DateTime2, row.TimestampText),
					Unicode        = Sql.Convert(Sql.Types.NVarChar(12), row.UnicodeText),
					DefaultUnicode = Sql.Convert(Sql.Types.DefaultNVarChar, row.UnicodeText),
					FixedUnicode   = Sql.Convert(Sql.Types.DefaultNChar, row.UnicodeText),
					SourceLength   = Sql.AsSql(Sql.Length(row.UnicodeText)),
					UnicodeLength  = Sql.AsSql(Sql.Length(Sql.Convert(Sql.Types.NVarChar(12), row.UnicodeText))),
					DefaultLength  = Sql.AsSql(Sql.Length(Sql.Convert(Sql.Types.DefaultNVarChar, row.UnicodeText))),
				};

			var result = query.Single();
			result.Decimal.ShouldBe(-12345.123456m);
			result.Money.ShouldBe(12345.1234m);
			result.SmallMoney.ShouldBe(12345.1234m);
			result.Timestamp.ShouldBe(new DateTime(2024, 2, 29, 12, 34, 56));
			result.Unicode.ShouldBe(unicode);
			result.DefaultUnicode.ShouldBe(unicode);
			result.FixedUnicode.TrimEnd().ShouldBe(unicode);
			result.UnicodeLength.ShouldBe(result.SourceLength);
			result.DefaultLength.ShouldBe(result.SourceLength);
		}

		[Test]
		public void GenericConversionAndMillisecondReturnValues([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(GenericConversionAndMillisecondReturnValues),
			[
				new GenericConversionRow
				{
					NumberText   = "-1234",
					UnsignedText = "18446744073709551615",
					Fraction     = 12.75,
					Timestamp    = new DateTime(2024, 2, 29, 12, 34, 56, 789).AddTicks(1230),
				},
			]);

			var query = table.Select(row => new
			{
				SmallInteger = Sql.AsSql(Sql.Convert(Sql.Types.SmallInt, row.NumberText)),
				Integer      = Sql.AsSql(Sql.ConvertTo<int>.From(row.NumberText)),
				BigInteger   = Sql.AsSql(Sql.ConvertTo<long>.From(row.NumberText)),
				Real         = Sql.AsSql(Sql.Convert(Sql.Types.Real, row.NumberText)),
				Double       = Sql.AsSql(Sql.Convert(Sql.Types.Float, row.NumberText)),
				Truncated    = Sql.AsSql(Sql.ConvertTo<int>.From(row.Fraction)),
				Unsigned     = Sql.AsSql(Sql.ConvertTo<ulong?>.From(row.UnsignedText)),
				Millisecond  = Sql.AsSql(row.Timestamp.Millisecond),
			});

			var result = query.Single();
			result.SmallInteger.ShouldBe((short)-1234);
			result.Integer.ShouldBe(-1234);
			result.BigInteger.ShouldBe(-1234L);
			result.Real.ShouldBe(-1234f);
			result.Double.ShouldBe(-1234d);
			result.Truncated.ShouldBe(12);
			result.Unsigned.ShouldBe(ulong.MaxValue);
			result.Millisecond.ShouldBe(789);
		}

		[Test]
		public void StringConversionsPreserveEncodingAndLength([DataSources] string context)
		{
			const string unicode = "漢字Жé";
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(StringConversionsPreserveEncodingAndLength),
			[
				new StringConversionRow { Text = "abc", UnicodeText = unicode, Number = -1234 },
			]);

			var query = table.Select(row => new
			{
				AnsiShort    = Sql.AsSql(Sql.Convert(Sql.Types.VarChar(2), row.Text)),
				AnsiFixed    = Sql.AsSql(Sql.Length(Sql.Convert(Sql.Types.Char(6), row.Text))),
				AnsiPadded   = Sql.AsSql(Sql.Convert(Sql.Types.Char(6), row.Text)),
				UnicodeShort = Sql.AsSql(Sql.Convert(Sql.Types.NVarChar(2), row.UnicodeText)),
				UnicodeFixed = Sql.AsSql(Sql.Length(Sql.Convert(Sql.Types.NChar(12), row.UnicodeText))),
				UnicodePadded = Sql.AsSql(Sql.Convert(Sql.Types.NChar(12), row.UnicodeText)),
				ToUnicode    = Sql.AsSql(Sql.Convert(Sql.Types.NVarChar(6), row.Text)),
				ToUtf8       = Sql.AsSql(Sql.Convert(Sql.Types.VarChar(24), row.UnicodeText)),
				DefaultAnsi  = Sql.AsSql(Sql.Convert(Sql.Types.DefaultVarChar, row.Text)),
				NumberText   = Sql.AsSql(Sql.Convert(Sql.Types.DefaultVarChar, row.Number)),
				NumberShort  = Sql.AsSql(Sql.Convert(Sql.Types.NVarChar(3), row.Number)),
				GenericText  = Sql.AsSql(Sql.ConvertTo<string>.From(row.Number)),
			});

			var result = query.Single();
			result.AnsiShort.ShouldBe("ab");
			result.AnsiFixed.ShouldBe(6);
			result.AnsiPadded.TrimEnd(' ').ShouldBe("abc");
			result.UnicodeShort.ShouldBe(unicode.Substring(0, 2));
			result.UnicodeFixed.ShouldBe(12);
			result.UnicodePadded.TrimEnd(' ').ShouldBe(unicode);
			result.ToUnicode.ShouldBe("abc");
			result.ToUtf8.ShouldBe(unicode);
			result.DefaultAnsi.ShouldBe("abc");
			result.NumberText.ShouldBe("-1234");
			result.NumberShort.ShouldBe("-12");
			result.GenericText.ShouldBe("-1234");
		}

		[Test]
		public void BinaryConversionPreservesTheFullHexValue([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(BinaryConversionPreservesTheFullHexValue),
				[new BinaryConversionRow { Bytes = [0x00, 0xAB, 0xFF, 0x10] }]);

			var result = (from row in table
				let padded = Sql.Convert(Sql.Types.Char(12), row.Bytes)
				select new
				{
					Full         = Sql.AsSql(Sql.Convert(Sql.Types.VarChar(8), row.Bytes)),
					Short        = Sql.AsSql(Sql.Convert(Sql.Types.VarChar(4), row.Bytes)),
					Padded       = Sql.AsSql(padded),
					PaddedLength = Sql.AsSql(Sql.Length(padded)),
				}).Single();

			result.Full.ShouldBe("00ABFF10");
			result.Short.ShouldBe("00AB");
			result.Padded.TrimEnd(' ').ShouldBe("00ABFF10");
			result.PaddedLength.ShouldBe(12);
		}

		[Test]
		public void LargeStringConversionsPreserveFullValue([DataSources] string context)
		{
			var unicode = new string('x', 5000) + "漢字Жé";
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(LargeStringConversionsPreserveFullValue),
				[new LargeStringConversionRow { UnicodeText = unicode }]);

			var query = table.Select(row => new
			{
				Utf8    = Sql.AsSql(Sql.Convert(Sql.Types.VarChar(33000), row.UnicodeText)),
				Unicode = Sql.AsSql(Sql.Convert(Sql.Types.NVarChar(33000), row.UnicodeText)),
			});

			var result = query.Single();
			Assert.Multiple(() =>
			{
				Assert.That(result.Utf8, Has.Length.EqualTo(unicode.Length));
				Assert.That(result.Unicode, Has.Length.EqualTo(unicode.Length));
				Assert.That(result.Utf8, Is.EqualTo(unicode));
				Assert.That(result.Unicode, Is.EqualTo(unicode));
			});
		}

		[Test]
		public void NullableAndParameterConversionsPreserveValues([DataSources] string context)
		{
			using var db = GetDataContext(context);
			using var table = db.CreateLocalTable(nameof(NullableAndParameterConversionsPreserveValues),
			[
				new NullableConversionRow { Text = "42" },
				new NullableConversionRow(),
			]);

			var query = table.Select(row => new
			{
				Integer = Sql.AsSql(Sql.ConvertTo<int?>.From(row.Text)),
				Utf8    = Sql.AsSql(Sql.Convert(Sql.Types.VarChar(8), row.Text)),
				Unicode = Sql.AsSql(Sql.Convert(Sql.Types.NVarChar(8), row.Text)),
			});

			var results = query.ToArray();
			var populated = results.Single(row => row.Integer.HasValue);
			populated.Integer.ShouldBe(42);
			populated.Utf8.ShouldBe("42");
			populated.Unicode.ShouldBe("42");
			var empty = results.Single(row => row.Integer == null);
			empty.Utf8.ShouldBeNull();
			empty.Unicode.ShouldBeNull();

			string? input = "42";
			string? unicodeInput = "漢字Жé";
			var parameterQuery = db.SelectQuery(() => new
			{
				Integer = Sql.AsSql(Sql.ConvertTo<int?>.From(Sql.AsSql(input))),
				Unicode = Sql.AsSql(Sql.Convert(Sql.Types.NVarChar(12), Sql.AsSql(unicodeInput))),
			});

			var parameterResult = parameterQuery.Single();
			parameterResult.Integer.ShouldBe(42);
			parameterResult.Unicode.ShouldBe(unicodeInput);
			input = null;
			unicodeInput = null;
			parameterResult = parameterQuery.Single();
			parameterResult.Integer.ShouldBeNull();
			parameterResult.Unicode.ShouldBeNull();

			var nullQuery = db.SelectQuery(() => Sql.AsSql(Sql.ConvertTo<int?>.From(Sql.ToSql((string?)null))));
			nullQuery.Single().ShouldBeNull();
		}
	}
}
