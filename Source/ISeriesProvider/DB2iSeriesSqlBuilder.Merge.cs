using LinqToDB.Internal.SqlQuery;
using System.Collections.Generic;

namespace LinqToDB.DataProvider.DB2iSeries
{
	internal partial class DB2iSeriesSqlBuilder
	{
		private SqlParameter? _valuesTableParameter;

		protected override void BuildMergeStatement(SqlMergeStatement merge)
		{
			if (!DB2iSeriesSqlProviderFlags.SupportsMergeStatement)
				throw new LinqToDBException($"{Provider.Name} provider doesn't support SQL MERGE statement");

			base.BuildMergeStatement(merge);
		}

		// Upstream calls BuildTypedExpression immediately when this hook returns true.
		// Keep the marker local to rendering, since the source rows can be shared.
		protected override bool IsSqlValuesTableValueTypeRequired(SqlValuesTable source, IReadOnlyList<List<ISqlExpression>> rows, int row, int column)
		{
			_valuesTableParameter = row >= 0 && rows[row][column] is SqlParameter { IsQueryParameter: true } parameter
				? parameter
				: null;
			return row == -1 || _valuesTableParameter != null;
		}

		// Called via BuildTypedExpression when IsSqlValuesTableValueTypeRequired returns true for a parameterized value in a VALUES table.
		// Returns the cast type for the parameter and resets the marker to null. The cast type is used to build a typed expression for the parameter.
		private DbDataType ApplyValueTableParameterCastType(DbDataType dataType, ISqlExpression value)
		{
			if (_valuesTableParameter is { } parameter && ReferenceEquals(parameter, value))
			{
				_valuesTableParameter = null;
				dataType = GetParameterCastType(parameter) ?? dataType;
			}

			return dataType;
		}

	}
}
