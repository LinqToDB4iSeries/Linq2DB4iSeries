using System.Collections.Generic;

using LinqToDB.Internal.SqlQuery;

using static LinqToDB.DataProvider.DB2iSeries.DB2iSeriesDbTypes;

namespace LinqToDB.DataProvider.DB2iSeries
{
	partial class DB2iSeriesSqlBuilder
	{
		private SqlPredicate.ExprExpr OptimizeExprExprPredicateParameters(SqlPredicate.ExprExpr predicate)
		{
			// Parameter inference for a binary predicate with untyped markers on both sides.
			if (predicate.Operator != SqlPredicate.Operator.Overlaps)
			{
				if (TryInferBinaryIntegerOperands(predicate.Expr1, predicate.Expr2, false, out var left, out var right))
					predicate = new SqlPredicate.ExprExpr(left, predicate.Operator, right, predicate.UnknownAsValue,
						predicate.NotNullableExpr1, predicate.NotNullableExpr2);
			}

			return predicate;
		}

		protected SqlBinaryExpression OptimizeBinaryExpressionParameters(SqlBinaryExpression expression)
		{
			// INTEGER division follows the same inference rule, with an INTEGER result.
			// Date durations and bitwise operators use different nodes by render time.
			if (expression.Operation is "+" or "-" or "*" or "/"
				&& (expression.SystemType == typeof(int) || expression.SystemType == typeof(int?))
				&& TryInferBinaryIntegerOperands(expression.Expr1, expression.Expr2, true, out var left, out var right))
			{
				expression = new SqlBinaryExpression(expression.Type, left, expression.Operation, right, expression.Precedence);
			}

			return expression;
		}

		private SqlFunction OptimizeFunctionParameters(SqlFunction function)
		{
			if (!function.IsAggregate && !function.IsWindowFunction && function.Parameters.Length >= 2)
			{
				var parameters = function.Name.ToUpperInvariant() switch
				{
					"SUBSTR" when function.Parameters.Length <= 3 => InferFixedIntegerArguments(function.Parameters, 1, function.Parameters.Length),
					"LPAD" or "RPAD" when function.Parameters.Length <= 3 => InferFixedIntegerArguments(function.Parameters, 1, 2),
					"COALESCE" or "VALUE" or "MIN" or "MAX" or "LEAST" or "GREATEST"
						=> InferMatchingIntegerArguments(function.Parameters),
					"IFNULL" or "BITAND" or "BITANDNOT" or "BITOR" or "BITXOR" when function.Parameters.Length == 2
						=> InferMatchingIntegerArguments(function.Parameters),
					"NULLIF" when function.Parameters.Length == 2
						=> InferMatchingIntegerArguments(function.Parameters, keepFirstTyped: true),
					_ => null,
				};

				if (parameters != null)
					function = new SqlFunction(function.Type, function.Name, function.Flags, function.NullabilityType,
						function.CanBeNullNullable, parameters)
					{ DoNotOptimize = function.DoNotOptimize };
			}

			return function;
		}

		private SqlPredicate.InList OptimizeInListPredicateParameters(SqlPredicate.InList predicate)
		{
			// Parameter inference for an IN list made entirely of untyped markers.
			// An INTEGER on the left supplies the type for every marker in the explicit list.
			if (predicate.Values.Count > 1 && TryGetIntegerMarker(predicate.Expr1, out _))
			{
				var values = new List<ISqlExpression>(predicate.Values.Count);
				foreach (var item in predicate.Values)
				{
					if (!TryGetIntegerMarker(item, out var marker))
					{
						return predicate;
					}

					values.Add(marker);
				}

				predicate = new SqlPredicate.InList(predicate.Expr1, predicate.WithNull, predicate.IsNot, values);
			}

			return predicate;
		}

		private ISqlPredicate OptimizePredicateParameters(ISqlPredicate predicate)
		{
			// All three members of a BETWEEN predicate can be untyped markers. The left and right expressions supply the type for the lower and upper bounds.
			if (predicate is SqlPredicate.Between between
				&& TryGetIntegerMarker(between.Expr1, out _)
				&& TryGetIntegerMarker(between.Expr2, out var lower)
				&& TryGetIntegerMarker(between.Expr3, out var upper))
				predicate = new SqlPredicate.Between(between.Expr1, between.IsNot, lower, upper);
			return predicate;
		}

		private bool TryGetIntegerMarker(ISqlExpression expression, out SqlParameter parameter, bool allowNullable = false)
		{
			// The wrapper keeps rendering dependent on the current execution's parameter metadata.
			if (expression is SqlParameterCastExpression { Parameter: { IsQueryParameter: true } marker }
				&& IsPlainInteger(marker.Type, allowNullable) && marker.ValueConverter == null)
			{
				var value = marker.GetParameterValue(RenderContext.EvaluationContext.ParameterValues);
				if (IsPlainInteger(value.DbDataType, allowNullable)
					&& (value.ProviderValue is int || allowNullable && value.ProviderValue == null)
					&& ReferenceEquals(value.ProviderValue, value.ClientValue))
				{
					parameter = marker;
					return true;
				}
			}

			parameter = null!;
			return false;
		}

		private static bool SuppliesIntegerType(ISqlExpression expression, bool allowNullable = false)
		{
			// A set operation may widen the output even when its first branch projects INTEGER.
			while (expression is SqlColumn { Parent.HasSetOperators: false } column)
				expression = column.Expression;

			return expression switch
			{
				SqlField { Table: SqlTable { SqlTableType: SqlTableType.Table }, ColumnDescriptor.ValueConverter: null } field
					=> IsPlainInteger(field.Type, allowNullable),
				SqlCastExpression cast => IsPlainInteger(cast.ToType, allowNullable),
				_ => false,
			};
		}

		private bool TryInferBinaryIntegerOperands(ISqlExpression left, ISqlExpression right, bool allowNullable,
			out ISqlExpression inferredLeft, out ISqlExpression inferredRight)
		{
			inferredLeft = left;
			inferredRight = right;
			if (TryGetIntegerMarker(right, out var rightMarker, allowNullable)
				&& (SuppliesIntegerType(left, allowNullable) || TryGetIntegerMarker(left, out _, allowNullable)))
			{
				inferredRight = rightMarker;
				return true;
			}

			if (TryGetIntegerMarker(left, out var leftMarker, allowNullable) && SuppliesIntegerType(right, allowNullable))
			{
				inferredLeft = leftMarker;
				return true;
			}

			return false;
		}

		private ISqlExpression[]? InferFixedIntegerArguments(ISqlExpression[] arguments, int first, int end)
		{
			ISqlExpression[]? inferred = null;
			for (var i = first; i < end; i++)
			{
				if (TryGetIntegerMarker(arguments[i], out var marker, allowNullable: true))
				{
					inferred ??= (ISqlExpression[])arguments.Clone();
					inferred[i] = marker;
				}
			}

			return inferred;
		}

		private ISqlExpression[]? InferMatchingIntegerArguments(ISqlExpression[] arguments, bool keepFirstTyped = false)
		{
			// An INTEGER expression can type all the markers. In an all-marker call, keep the first cast.
			// NULLIF also keeps its first argument typed because that argument determines its result type.
			var hasTypedArgument = false;
			ISqlExpression[]? inferred = null;
			for (var i = 0; i < arguments.Length; i++)
			{
				if (SuppliesIntegerType(arguments[i], allowNullable: true))
				{
					hasTypedArgument = true;
					continue;
				}

				if (!TryGetIntegerMarker(arguments[i], out var marker, allowNullable: true))
					return null;

				if (i != 0 || !keepFirstTyped)
				{
					inferred ??= (ISqlExpression[])arguments.Clone();
					inferred[i] = marker;
				}
			}

			if (inferred != null && !hasTypedArgument)
				inferred[0] = arguments[0];

			return inferred;
		}
	}
}
