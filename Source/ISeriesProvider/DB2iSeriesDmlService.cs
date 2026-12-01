using System;

using LinqToDB.Internal.DataProvider;
using LinqToDB.Internal.DataProvider.Translation;
using LinqToDB.Internal.SqlProvider;
using LinqToDB.Internal.SqlQuery;
using LinqToDB.Linq.Translation;
using LinqToDB.SqlQuery;

namespace LinqToDB.DataProvider.DB2iSeries
{
	public sealed class DB2iSeriesDmlService : DmlServiceBase
	{
		public override SqlCommandScenario? BuildCommandScenario(SqlStatement statement, SqlProviderFlags flags, ISqlExpressionFactory factory)
		{
			if (statement is SqlTruncateTableStatement { ResetIdentity: true } truncate
				&& !flags.CustomFlags.Contains(Constants.ProviderFlags.SupportsTruncateTable)
				&& truncate.Table!.IdentityFields.Count > 0)
			{
				var table = truncate.Table!;

				// Mirrors upstream DB2DmlService.BuildCommandScenario: its version-specific identity handling
				// prevents inheriting that service, and IBM i only needs these resets for emulated truncation.
				return PerFieldResetScenario(truncate, field => new SqlRawStatement(factory.Fragment(
					"ALTER TABLE {0} ALTER {1} RESTART WITH 1",
					new SqlObjectNameExpression(table.TableName, ConvertType.NameToQueryTable, table.TableOptions),
					new SqlObjectNameExpression(new SqlObjectName(field.PhysicalName), ConvertType.NameToQueryField))));
			}

			if (statement is SqlInsertStatement { Insert.WithIdentity: true })
			{
				var idType = factory.GetDbDataType(typeof(long));

				// The SQL builder supplies SYSIBM.SYSDUMMY1 for the synthetic SELECT.
				return IdentitySelectScenario(statement, factory.Expression(idType, Constants.SQL.LastInsertedIdentityGetter));
			}

			return base.BuildCommandScenario(statement, flags, factory);
		}

		protected override bool IsTableNotFoundExceptionCore(Exception exception) => false;
	}
}
