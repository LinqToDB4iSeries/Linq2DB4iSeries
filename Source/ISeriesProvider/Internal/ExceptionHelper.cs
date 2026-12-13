using System;
using System.Data;
using LinqToDB.Internal.DataProvider;

namespace LinqToDB.DataProvider.DB2iSeries
{
	static class ExceptionHelper
	{
		public static LinqToDBException InvalidProviderName(string providerName)
			=> new($"Invalid provider name {providerName}. Valid names are the constants defined in the DB2iSeriesProviderName class.");

		public static LinqToDBException InvalidAdoProvider(DB2iSeriesProviderType providerType)
			=> new($"Invalid ADO.net provider type {providerType} for iSeries DataProvider.");

		public static LinqToDBException InvalidAssemblyName(string assemblyName)
			=> new($"Invalid DB2 iSeries ADO.net provider assembly name {assemblyName}.");

		public static LinqToDBException InvalidProviderAdapter(IDynamicProviderAdapter adapter)
			=> new($"Unexpcted provider adapter of type {adapter.GetType()}.");

		public static LinqToDBException InvalidConnectionString()
			=> new("Provided connection string doesn't seem to be a valid DB2iSeries connection string.");

		public static LinqToDBException CouldNotDetectProvider()
			=> new("Could not detect DB2iSeries provider from connection options.");
	}
}
