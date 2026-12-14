using LinqToDB.Data;
using LinqToDB.Internal.SqlProvider;
using LinqToDB.Internal.SqlQuery;
using LinqToDB.Mapping;
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Linq;

namespace LinqToDB.DataProvider.DB2iSeries
{
	internal static class Extensions
	{
		extension(DbDataType dbDataType)
		{
			public string? ToSqlString()
			{
				return DB2iSeriesSqlBuilder.GetDbType(dbDataType.DbType, dbDataType.Length, dbDataType.Precision, dbDataType.Scale);
			}
		}

		extension(char c)
		{
			public bool IsLatinLetterOrNumber()
			=> (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
		}

		extension(MappingSchema mappingSchema)
		{
			public DbDataType GetTypeOrUnderlyingTypeDataType(Type type)
			{
				var sqlDataType = mappingSchema.GetDataType(type);
				if (sqlDataType.Type.DataType == DataType.Undefined)
					sqlDataType = mappingSchema.GetUnderlyingDataType(type, out var _);

				return sqlDataType.Type.DataType == DataType.Undefined ? DbDataType.Undefined : sqlDataType.Type;
			}

			public bool IsGuidMappedAsString()
			{
				return mappingSchema.ConfigurationList.Contains(DB2iSeriesGuidAsStringMappingSchema.ConfigurationMarker, StringComparer.Ordinal);
			}

			public DbDataType SanitizeDbDataType(DbDataType dbDataType, DB2iSeriesSqlProviderFlags flags)
			{
				return DB2iSeriesDbTypes.SanitizeDbDataType(dbDataType, mappingSchema.IsGuidMappedAsString(), flags.SupportsNCharTypes);
			}

			public DbDataType GetValueBasedCastType(DbDataType type, object? value)
			{
				return DB2iSeriesDbTypes.GetValueBasedCastType(type, value);
			}
		}

		extension(DbDataReader dbDataReader)
		{
			public string? GetString(string fieldName)
			{
				var index = dbDataReader.GetOrdinal(fieldName);
				var value = dbDataReader.GetValue(index);
				if (value is null || value == DBNull.Value)
					return null;

				if (value is string str)
					return str;

				return dbDataReader.GetValue(index).ToString();
			}

			public string? GetTrimmedString(string fieldName)
			{
				return dbDataReader.GetString(fieldName)?.TrimEnd();
			}

			public int GetInt32(string fieldName)
			{
				return dbDataReader.GetInt32(dbDataReader.GetOrdinal(fieldName));
			}

			public int? GetNullableInt32(string fieldName)
			{
				var index = dbDataReader.GetOrdinal(fieldName);
				var value = dbDataReader.GetValue(index);
				if (value is null || value == DBNull.Value)
					return null;

				return dbDataReader.GetInt32(index);
			}

			public bool Any(Func<DbDataReader, int, bool> predicate)
			{
				for (var i = 0; i < dbDataReader.FieldCount; i++)
				{
					if (predicate(dbDataReader, i))
						return true;
				}

				return false;
			}
		}

		extension<T>(IEnumerable<T> enumerable)
		{
			public void ForEach(Action<T> action)
			{
				foreach (var item in enumerable)
					action(item);
			}
		}

		extension<T>(T item)
		{
			public bool In(IEqualityComparer<T> comparer, params T[] items)
			{
				return items.Contains(item, comparer);
			}
		}

		extension(BulkCopyType bulkCopyType)
		{
			public BulkCopyType GetEffectiveType()
			=> bulkCopyType == BulkCopyType.Default ? DB2iSeriesOptions.Default.BulkCopyType : bulkCopyType;
		}

		extension(DataConnection dataConnection)
		{
			public string GetQuotedLibList()
			=> "'" + string.Join("','", dataConnection.GetLibList()) + "'";

			public IEnumerable<string> GetLibList()
			{
				if (dataConnection.DataProvider is DB2iSeriesDataProvider iSeriesDataProvider)
				{
					var libraryListKey = iSeriesDataProvider.ProviderType switch
					{
#if NETFRAMEWORK
					DB2iSeriesProviderType.AccessClient => "Library List",
#endif
						DB2iSeriesProviderType.Odbc => "DBQ",
						DB2iSeriesProviderType.OleDb => "Library List",
						DB2iSeriesProviderType.DB2 => "LibraryList",
						_ => throw ExceptionHelper.InvalidAdoProvider(iSeriesDataProvider.ProviderType)
					};

					var csb = new DbConnectionStringBuilder() { ConnectionString = dataConnection.ConnectionString };

					if (csb.TryGetValue(libraryListKey, out var libraryList)
						&& libraryList is not null)
					{
						return libraryList
							.ToString()!
							.Split(',', ' ')
							.Select(x => x.Trim())
							.Where(x => x != string.Empty)
							.ToList();
					}
					else
					{
						var lib = dataConnection.GetDefaultLib();
						if (lib != null)
						{
							return [lib];
						}
					}
				}

				return [];
			}

			public string? GetDefaultLib()
			{
				if (dataConnection.DataProvider is DB2iSeriesDataProvider iSeriesDataProvider)
				{
					var defaultLibKey = iSeriesDataProvider.ProviderType switch
					{
#if NETFRAMEWORK
					DB2iSeriesProviderType.AccessClient => "Default Collection",
#endif
						DB2iSeriesProviderType.Odbc => "DBQ",
						DB2iSeriesProviderType.OleDb => "Default Collection",
						DB2iSeriesProviderType.DB2 => "CurrentSchema",
						_ => throw ExceptionHelper.InvalidAdoProvider(iSeriesDataProvider.ProviderType)
					};

					var csb = new DbConnectionStringBuilder() { ConnectionString = dataConnection.ConnectionString };

					if (csb.TryGetValue(defaultLibKey, out var library)
						&& library is not null)
					{
						string result = library.ToString()!.Trim();
						if (!string.IsNullOrEmpty(result))
						{
							return result;
						}
					}
				}

				return null;
			}

			public string GetDelimiter()
				=> Constants.SQL.Delimiter(dataConnection.GetNamingConvention());

			public DB2iSeriesNamingConvention GetNamingConvention()
			{
				if (dataConnection.DataProvider is DB2iSeriesDataProvider iSeriesDataProvider
					&& iSeriesDataProvider.ProviderType != DB2iSeriesProviderType.DB2)
				{
					var namingConventionKey = iSeriesDataProvider.ProviderType switch
					{
#if NETFRAMEWORK
					DB2iSeriesProviderType.AccessClient => "Naming",
#endif
						DB2iSeriesProviderType.Odbc => "NAM",
						DB2iSeriesProviderType.OleDb => "Naming Convention",
						_ => throw ExceptionHelper.InvalidAdoProvider(iSeriesDataProvider.ProviderType)
					};

					var csb = new DbConnectionStringBuilder() { ConnectionString = dataConnection.ConnectionString };

					if (csb.TryGetValue(namingConventionKey, out var namingConvention))
					{
						if (namingConvention is not string namingConventionString)
							namingConventionString = ((int)namingConvention).ToString(CultureInfo.InvariantCulture.NumberFormat);

						return namingConventionString == "1" ? DB2iSeriesNamingConvention.System : DB2iSeriesNamingConvention.Sql;
					}
				}

				return DB2iSeriesNamingConvention.Sql;
			}
		}

		extension(SqlProviderFlags sqlProviderFlags)
		{
			public void SetFlag(string flag, bool isSet)
			{
				if (isSet && !sqlProviderFlags.CustomFlags.Contains(flag))
					sqlProviderFlags.CustomFlags.Add(flag);

				if (!isSet && sqlProviderFlags.CustomFlags.Contains(flag))
					sqlProviderFlags.CustomFlags.Remove(flag);
			}
		}

		extension(DB2iSeriesProviderType providerType)
		{
			public bool IsIBM()
			=> providerType == DB2iSeriesProviderType.DB2
#if NETFRAMEWORK
			|| providerType == DB2iSeriesProviderType.AccessClient
#endif
			;

			public bool IsDB2()
				 => providerType == DB2iSeriesProviderType.DB2;

			public bool IsAccessClient()
				 =>
#if NETFRAMEWORK
			providerType == DB2iSeriesProviderType.AccessClient;
#else
				false;
#endif

			public bool IsOdbc()
				 => providerType == DB2iSeriesProviderType.Odbc;

			public bool IsOleDb()
				 => providerType == DB2iSeriesProviderType.OleDb;

			public bool IsOdbcOrOleDb()
				 => providerType == DB2iSeriesProviderType.Odbc
				|| providerType == DB2iSeriesProviderType.OleDb;
		}

		extension(DataType dataType)
		{
			public bool IsDateTimeType =>
				dataType is DataType.SmallDateTime or DataType.DateTime or DataType.Timestamp or DataType.DateTime2 or DataType.DateTimeOffset;

			public bool IsIntegerType =>
				dataType is DataType.Byte or DataType.SByte or DataType.Int16 or DataType.Int32 or DataType.Int64
						 or DataType.UInt16 or DataType.UInt32 or DataType.UInt64;

			public bool IsStringType =>
				dataType is DataType.Char or DataType.VarChar or DataType.Text
						 or DataType.NChar or DataType.NVarChar or DataType.NText;

			public bool IsUnicodeStringType =>
				dataType is DataType.NChar or DataType.NVarChar or DataType.NText;

			public bool IsAsciiStringType =>
				dataType is DataType.Char or DataType.VarChar or DataType.Text;

			public bool IsBinaryType =>
				dataType is DataType.Binary or DataType.VarBinary or DataType.Blob;
		}
	}
}
