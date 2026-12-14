using LinqToDB.Internal.DataProvider;
using LinqToDB.Internal.SqlQuery;
using LinqToDB.Internal.SqlQuery.Visitors;

namespace LinqToDB.DataProvider.DB2iSeries
{
	sealed class DB2iSeriesParameterCastVisitor(bool supportsMerge, bool castDistinctPredicateParameters) : WrapParametersVisitor(VisitMode.Modify)
	{
		private static ISqlExpression TypeMarker(ISqlExpression expression)
			=> expression is SqlParameter { IsQueryParameter: true } parameter
				? QueryHelper.EnsureParameterCast(parameter)
				: expression;

		protected override IQueryElement VisitSqlInsertOrUpdateStatement(SqlInsertOrUpdateStatement statement)
		{
			base.VisitSqlInsertOrUpdateStatement(statement);

			if (supportsMerge)
			{
				// The builder projects these keys in MERGE USING (SELECT ...).
				// They are stored as setters in the AST, outside the select list.
				var keys = statement.Update.Keys;
				for (var i = 0; i < keys.Count; i++)
				{
					var key = keys[i];
					if (key.Expression is SqlParameter { IsQueryParameter: true } parameter)
						keys[i] = new SqlSetExpression(key.Column, QueryHelper.EnsureParameterCast(parameter));
				}
			}

			return statement;
		}

		protected override IQueryElement VisitExprExprPredicate(SqlPredicate.ExprExpr predicate)
		{
			base.VisitExprExprPredicate(predicate);

			// Let a matching integral column type the marker. In other comparisons
			// inference can change the length, scale or even family of the operand.
			var left = CanInferFromColumn(predicate.Expr1, predicate.Expr2) ? predicate.Expr1 : TypeMarker(predicate.Expr1);
			var right = CanInferFromColumn(predicate.Expr2, predicate.Expr1) ? predicate.Expr2 : TypeMarker(predicate.Expr2);

			return ReferenceEquals(left, predicate.Expr1) && ReferenceEquals(right, predicate.Expr2)
				? predicate
				: new SqlPredicate.ExprExpr(left, predicate.Operator, right, predicate.UnknownAsValue,
					predicate.NotNullableExpr1, predicate.NotNullableExpr2);
		}

		private static bool CanInferFromColumn(ISqlExpression expression, ISqlExpression other)
			=> expression is SqlParameter parameter && other is SqlField field &&
				parameter.Type.DataType is DataType.Int16 or DataType.Int32 or DataType.Int64 &&
				field.Type.DataType == parameter.Type.DataType &&
				string.IsNullOrEmpty(parameter.Type.DbType) && string.IsNullOrEmpty(field.Type.DbType);

		protected override IQueryElement VisitBetweenPredicate(SqlPredicate.Between predicate)
		{
			base.VisitBetweenPredicate(predicate);

			// Db2 for i infers VARGRAPHIC when all three operands are untyped markers.
			// Type each marker so the bounds keep their own scale and length.
			if (predicate.Expr1 is SqlParameter { IsQueryParameter: true } &&
				predicate.Expr2 is SqlParameter { IsQueryParameter: true } &&
				predicate.Expr3 is SqlParameter { IsQueryParameter: true })
			{
				return new SqlPredicate.Between(TypeMarker(predicate.Expr1), predicate.IsNot,
					TypeMarker(predicate.Expr2), TypeMarker(predicate.Expr3));
			}

			return predicate;
		}

		protected override IQueryElement VisitInListPredicate(SqlPredicate.InList predicate)
		{
			base.VisitInListPredicate(predicate);

			// Db2 for i infers VARGRAPHIC for an IN list made entirely of untyped markers.
			// A single list parameter may hold a collection that the builder must expand.
			if (predicate.Expr1 is SqlParameter { IsQueryParameter: true } &&
				predicate.Values.Count > 1 &&
				predicate.Values.TrueForAll(static value => value is SqlParameter { IsQueryParameter: true }))
			{
				return new SqlPredicate.InList(TypeMarker(predicate.Expr1), predicate.WithNull, predicate.IsNot,
					predicate.Values.ConvertAll(TypeMarker));
			}

			return predicate;
		}

		protected override IQueryElement VisitIsDistinctPredicate(SqlPredicate.IsDistinct predicate)
		{
			base.VisitIsDistinctPredicate(predicate);

			if (!castDistinctPredicateParameters)
				return predicate;

			// IBM i Access ODBC can report SQL0302 for an untyped marker in this predicate.
			var left = TypeMarker(predicate.Expr1);
			var right = TypeMarker(predicate.Expr2);
			return ReferenceEquals(left, predicate.Expr1) && ReferenceEquals(right, predicate.Expr2)
				? predicate
				: new SqlPredicate.IsDistinct(left, predicate.IsNot, right);
		}

		protected override IQueryElement VisitSqlRawSqlTable(SqlRawSqlTable element)
		{
			base.VisitSqlRawSqlTable(element);

			TypeArguments(element.Parameters);

			return element;
		}

		protected override IQueryElement VisitSqlExpression(SqlExpression element)
		{
			base.VisitSqlExpression(element);

			// The SQL format can put an argument in a position that needs explicit typing.
			TypeArguments(element.Parameters);

			return element;
		}

		private static void TypeArguments(ISqlExpression[] arguments)
		{
			for (var i = 0; i < arguments.Length; i++)
				arguments[i] = TypeMarker(arguments[i]);
		}

		protected override IQueryElement VisitSqlCaseExpression(SqlCaseExpression element)
		{
			base.VisitSqlCaseExpression(element);

			foreach (var item in element.Cases)
				item.ResultExpression = TypeMarker(item.ResultExpression);
			if (element.ElseExpression is { } otherwise)
				element.Modify(TypeMarker(otherwise));

			return element;
		}

		protected override IQueryElement VisitSqlConditionExpression(SqlConditionExpression element)
		{
			base.VisitSqlConditionExpression(element);

			element.Modify(element.Condition, TypeMarker(element.TrueValue), TypeMarker(element.FalseValue));

			return element;
		}
	}
}
