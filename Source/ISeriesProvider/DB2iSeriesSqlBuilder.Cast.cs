using System;
using LinqToDB.Internal.SqlQuery;
using LinqToDB.SqlQuery;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;

namespace LinqToDB.DataProvider.DB2iSeries
{
	internal partial class DB2iSeriesSqlBuilder
	{
		private static readonly ISqlExpression DefaultKeyword = new SqlExpression(new DbDataType(typeof(int)), "DEFAULT", Precedence.Primary);
		private static readonly SqlValue Ccsid1200 = new(1200); // UTF-16
		private static readonly SqlValue Ccsid1208 = new(1208); // UTF-8

		protected override void BuildTypedExpression(DbDataType dataType, ISqlExpression value)
		{
			// Apply any cast type inferred for a parameterized value in a VALUES table.
			dataType = ApplyValueTableParameterCastType(dataType, value);

			// Handle untyped NULLs and ensure the correct type is applied to the CAST.
			if (IsUntypedNull(value) && TryBuildNullCast(dataType))
				return;

			// Optimize string target types to avoid unnecessary CASTs and ensure correct CCSID is applied for parameters.
			if (!TryBuildToStringTypedExpression(dataType, value) &&
				!TryBuildTypedExpressionAsScalarFunction(dataType, value))
				base.BuildTypedExpression(dataType, value);
		}

		protected override void BuildValue(DbDataType? dataType, object? value)
		{
			if (value is not (null or DBNull) || !TryBuildNullCast(dataType))
				base.BuildValue(dataType, value);
		}

		protected override bool TryConvertParameterToSql(SqlParameterValue parameterValue) =>
			(parameterValue.ProviderValue is null or DBNull && TryBuildNullCast(parameterValue.DbDataType))
			|| base.TryConvertParameterToSql(parameterValue);

		private bool IsUntypedNull(ISqlExpression value) => QueryHelper.UnwrapNullablity(value) switch
		{
			SqlValue { Value: null or DBNull } => true,
			SqlParameter { IsQueryParameter: false } parameter =>
				parameter.GetParameterValue(RenderContext.EvaluationContext.ParameterValues).ProviderValue is null or DBNull,
			_ => false,
		};

		private static bool HasSqlType(DbDataType type) =>
			type.DataType != DataType.Undefined || !string.IsNullOrEmpty(type.DbType);

		private DbDataType? ResolveNullCastType(DbDataType? type)
		{
			if (type is not { } specified)
				return null;

			if (HasSqlType(specified))
				return specified;
			
			var mapped = MappingSchema.GetDbDataType(specified.SystemType);
			return HasSqlType(mapped)
				? mapped.WithLength(specified.Length ?? mapped.Length)
					.WithPrecision(specified.Precision ?? mapped.Precision)
					.WithScale(specified.Scale ?? mapped.Scale)
				: null;
		}

		private bool TryBuildNullCast(DbDataType? dataType)
		{
			if (ResolveNullCastType(dataType) is not { } type)
				return false;

			// A direct NULL already takes its type from this CAST.
			if (string.IsNullOrEmpty(type.DbType) && TryBuildToStringTypedExpression(type, null))
				return true;

			StringBuilder.Append("CAST(NULL AS ");
			BuildDataType(type, forCreateTable: false, canBeNull: true);
			StringBuilder.Append(')');
			return true;
		}

		private bool TryBuildToStringTypedExpression(DbDataType dataType, ISqlExpression? value)
		{
			const int DefaultParameterMaxLength = 4000;

			// Fallback to CAST when an explicit sql type is specified
			if (!string.IsNullOrEmpty(dataType.DbType))
				return false;

			var targetType = dataType.DataType;

			// Only intercept string target types; let base handle numeric/date/binary targets
			if (!targetType.IsStringType)
			{
				return false;
			}

			var isTargetNString = targetType.IsUnicodeStringType;
			var isTargetFixed = targetType is DataType.Char or DataType.NChar;
			var rawLength = dataType.Length;
			var hasLength = rawLength is > 0 and < int.MaxValue;
			var length = hasLength ? rawLength!.Value : DefaultParameterMaxLength;
			var maxInlineLength = isTargetNString ? DB2iSeriesDbTypes.DbVarGraphic.MaxLength - 1 : DB2iSeriesDbTypes.DbVarChar.MaxLength - 1;
			var isLobTarget = targetType is DataType.NText or DataType.Text || (hasLength && length > maxInlineLength);

			// 1. SQL Parameter or nullable value -> Always use CAST and apply CCSID to ensure the correct encoding is used for the parameter value.
			if (value is null or SqlParameter || NullabilityContext.CanBeNull(value))
			{
				var sqlType = isLobTarget
					? (isTargetNString ? DB2iSeriesDbTypes.DbDbClob : DB2iSeriesDbTypes.DbClob)
					: (isTargetNString ? 
						(isTargetFixed ? DB2iSeriesDbTypes.DbGraphic : DB2iSeriesDbTypes.DbVarGraphic) : 
						(isTargetFixed ? DB2iSeriesDbTypes.DbChar : DB2iSeriesDbTypes.DbVarChar));

				var lengthforCast = isLobTarget ? 
					(hasLength ? length : DB2iSeriesDbTypes.DbClob.DefaultLength!.Value) : 
					length;

				var ccsid = isTargetNString ? Ccsid1200 : Ccsid1208; // 1200 = UTF-16, 1208 = UTF-8

				BuildCastStringExpression(value, sqlType, lengthforCast, (int)ccsid.Value!);

				return true;
			}

			// 2. Normalize non-string sources into a string expression first
			var sourceDataType = QueryHelper.GetDbDataType(value, MappingSchema).DataType;
			var isSourceString = sourceDataType.IsStringType
				|| (sourceDataType == DataType.Undefined && value.SystemType is { } t && (t == typeof(string) || t == typeof(char)));

			if (!isSourceString)
			{
				var normFn = sourceDataType.IsBinaryType ? "HEX" : DB2iSeriesDbTypes.DbVarChar;
				value = new SqlFunction(dataType, normFn, value);

				// If target is a plain, unbounded Non-N* string, normalization alone is already sufficient
				if (!isTargetNString && !hasLength && !isTargetFixed && !isLobTarget)
				{
					BuildFunction((SqlFunction)value);
					return true;
				}
			}

			// 3. Unified String -> Target String conversion
			var isSourceNString = isSourceString && sourceDataType.IsUnicodeStringType;

			if (isLobTarget)
			{
				var lobFn = isTargetNString ? DB2iSeriesDbTypes.DbDbClob : DB2iSeriesDbTypes.DbClob;
				BuildFunction(isTargetNString || isSourceNString
					? new SqlFunction(dataType, lobFn, value, DefaultKeyword, isTargetNString ? Ccsid1200 : Ccsid1208)
					: new SqlFunction(dataType, lobFn, value));
				return true;
			}

			// No-op when source and target share N-ness and neither length nor fixed-padding is requested
			if (isSourceNString == isTargetNString && !hasLength && !isTargetFixed)
			{
				BuildExpression(value);
				return true;
			}

			var fnName = isTargetNString
				? (isTargetFixed ? DB2iSeriesDbTypes.DbGraphic : DB2iSeriesDbTypes.DbVarGraphic)
				: (isTargetFixed ? DB2iSeriesDbTypes.DbChar : DB2iSeriesDbTypes.DbVarChar);
			var lenArg = hasLength ? new SqlValue(length) : DefaultKeyword;

			BuildFunction(isTargetNString || isSourceNString
				? new SqlFunction(dataType, fnName, value, lenArg, isTargetNString ? Ccsid1200 : Ccsid1208)
				: new SqlFunction(dataType, fnName, value, lenArg));

			return true;
		}

		private void BuildCastStringExpression(ISqlExpression? value, string dbDataType, int length, int cssid)
		{
			StringBuilder.Append("CAST(");
			if (value == null)
				StringBuilder.Append("NULL");
			else
				BuildExpression(value);
			StringBuilder.Append(" AS ")
				.Append(dbDataType)
				.Append('(')
				.AppendFormat(NumberFormatInfo.InvariantInfo, "{0}", length)
				.Append(") CCSID ")
				.AppendFormat(NumberFormatInfo.InvariantInfo, "{0}", cssid)
				.Append(')');
		}

		// Try to build cast as scalar function expression
		private bool TryBuildTypedExpressionAsScalarFunction(DbDataType dataType, ISqlExpression value)
		{
			// Fallback to CAST when an explicit sql type is specified
			if (!string.IsNullOrEmpty(dataType.DbType))
				return false;

			if (value is not SqlParameter && !NullabilityContext.CanBeNull(value))
			{
				if (dataType.SystemType == typeof(string) && value.SystemType != typeof(string))
				{
					BuildNamedFunction(Constants.DbTypes.VarChar);
					return true;
				}

				return dataType.DataType switch
				{
					DataType.Byte or
					DataType.SByte or
					DataType.Int16 or
					DataType.Int32 or
					DataType.Int64 or
					DataType.UInt16 or
					DataType.UInt32 or
					DataType.UInt64 or
					DataType.Double or
					DataType.Single => BuildTypeFunction(),
					DataType.SmallDateTime or
					DataType.DateTime or
					DataType.Timestamp or
					DataType.DateTime2 or
					DataType.DateTimeOffset when dataType.Precision > 0 => BuildTypeFunction(dataType.Precision),
					DataType.Decimal when dataType.Precision > 0 => BuildTypeFunction(dataType.Precision, dataType.Scale),
					DataType.SmallMoney when dataType.Precision > 0 => BuildNamedFunction(Constants.DbTypes.Decimal, 10, 4),
					DataType.Money when dataType.Precision > 0 => BuildNamedFunction(Constants.DbTypes.Decimal, 19, 4),
					_ => false
				};
			}

			return false;

			bool BuildNamedFunction(string name, params int?[] arguments)
			{
				base.BuildFunction(new SqlFunction(dataType, name, [value ,.. arguments.Select(a => new SqlValue(a ?? 0))]));
				return true;
			}

			bool BuildTypeFunction(params int?[] arguments)
			{ 
				base.BuildFunction(new SqlFunction(dataType, DB2iSeriesDbTypes.DataTypeMap[dataType.DataType].Name, [value, .. arguments.Select(a => new SqlValue(a ?? 0))]));
				return true;
			}
		}
	}
}
