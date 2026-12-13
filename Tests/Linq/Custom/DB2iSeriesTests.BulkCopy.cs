using LinqToDB;
using LinqToDB.Data;
using NUnit.Framework;
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using Tests.Model;

namespace Tests.DataProvider
{
	public partial class DB2iSeriesTests
	{
		async Task BulkCopyTest_AccessClient(string context, BulkCopyType bulkCopyType, int batchSize, int totalRecords, int notifyAfter, bool syncPath)
		{
			var notifications = new List<BulkCopyRowsCopied>();

			using var conn = new DataConnection(context);
			
			try
			{
				var bulkCopyOptions = new BulkCopyOptions
				{
					BulkCopyType = bulkCopyType,
					MaxBatchSize = batchSize,
					NotifyAfter = notifyAfter,
					RowsCopiedCallback = copied => notifications.Add(copied)
				};

				var bulkCopyData = Enumerable.Range(0, totalRecords)
					.Select(n =>
						new ALLTYPE_AccessClient_BulkInsert
						{
							ID = 2000 + n,
							BIGINTDATATYPE = 3000 + n,
							INTDATATYPE = 4000 + n,
							SMALLINTDATATYPE = (short)(5000 + n),
							DECIMALDATATYPE = 6000 + n,
							DECFLOAT16DATATYPE = 7000 + n,
							DECFLOAT34DATATYPE = 7000 + n,
							REALDATATYPE = 8000 + n,
							DOUBLEDATATYPE = 9000 + n,
							CHARDATATYPE = 'A',
							VARCHARDATATYPE = "",
							BINARYDATATYPE = new byte[] { 1, 2, 3 },
							VARBINARYDATATYPE = new byte[] { 1, 2, 3 },
							GRAPHICDATATYPE = "αβγ",
							VARGRAPHICDATATYPE = "βγδ",
							DATEDATATYPE = DateTime.Now.Date,
							TIMEDATATYPE = TimeSpan.FromSeconds(10),
							TIMESTAMPDATATYPE = DateTime.Now,
						});

				if (syncPath)
					conn.BulkCopy(
						bulkCopyOptions,
						bulkCopyData);
				else
					await conn.BulkCopyAsync(
						bulkCopyOptions,
						bulkCopyData).ConfigureAwait(false);
			}
			catch (Exception e)
			{
				Assert.Fail(e.Message);
			}
			finally
			{
				conn.GetTable<ALLTYPE_AccessClient_BulkInsert>().Delete(p => p.DECIMALDATATYPE >= 6000);
			}

			Assert.That(notifications, Is.Not.Empty, "RowsCopiedCallback was not called.");
			using (Assert.EnterMultipleScope())
			{
				Assert.That(notifications.Last().RowsCopied, Is.EqualTo(totalRecords), "RowsCopiedCallback was not called with the correct number of rows copied.");
				Assert.That(notifications.All(n => n.RowsCopied <= totalRecords), Is.True, "RowsCopiedCallback was called with an incorrect number of rows copied.");
			}
		}

		async Task BulkCopyTest(string context, BulkCopyType bulkCopyType, int batchSize, int totalRecords, int notifyAfter, bool syncPath)
		{
			var notifications = new List<BulkCopyRowsCopied>();

			using var conn = new DataConnection(context);

			try
			{
				var bulkCopyOptions = new BulkCopyOptions
				{
					BulkCopyType = bulkCopyType,
					MaxBatchSize = batchSize,
					NotifyAfter = notifyAfter,
					RowsCopiedCallback = copied => notifications.Add(copied)
				};

				var bulkCopyData = Enumerable.Range(0, totalRecords)
					.Select(n =>
						new ALLTYPE
						{
							ID = 2000 + n,
							BIGINTDATATYPE = 3000 + n,
							INTDATATYPE = 4000 + n,
							SMALLINTDATATYPE = (short)(5000 + n),
							DECIMALDATATYPE = 6000 + n,
							DECFLOAT16DATATYPE = 7000 + n,
							DECFLOAT34DATATYPE = 7000 + n,
							REALDATATYPE = 8000 + n,
							DOUBLEDATATYPE = 9000 + n,
							CHARDATATYPE = 'A',
							VARCHARDATATYPE = "",
							CLOBDATATYPE = "123",
							DBCLOBDATATYPE = "αβγ",
							BINARYDATATYPE = new byte[] { 1, 2, 3 },
							VARBINARYDATATYPE = new byte[] { 1, 2, 3 },
							BLOBDATATYPE = new byte[] { 1, 2, 3 },
							GRAPHICDATATYPE = "αβγ",
							VARGRAPHICDATATYPE = "βγδ",
							DATEDATATYPE = DateTime.Now.Date,
							TIMEDATATYPE = TimeSpan.FromSeconds(10),
							TIMESTAMPDATATYPE = DateTime.Now,
							XMLDATATYPE = "<root><element strattr=\"strvalue\" intattr=\"12345\"/></root>"
						});

				if (syncPath)
					conn.BulkCopy(
						bulkCopyOptions,
						bulkCopyData);
				else
					await conn.BulkCopyAsync(
						bulkCopyOptions,
						bulkCopyData).ConfigureAwait(false);
			}
			catch (Exception e)
			{
				Assert.Fail(e.Message);
			}
			finally
			{
				conn.GetTable<ALLTYPE>().Delete(p => p.DECIMALDATATYPE >= 6000);
			}

			Assert.That(notifications, Is.Not.Empty, "RowsCopiedCallback was not called.");
			using (Assert.EnterMultipleScope())
			{
				Assert.That(notifications.Last().RowsCopied, Is.EqualTo(totalRecords), "RowsCopiedCallback was not called with the correct number of rows copied.");
				Assert.That(notifications.All(n => n.RowsCopied <= totalRecords), Is.True, "RowsCopiedCallback was called with an incorrect number of rows copied.");
			}
		}

		[Test]
		public void BulkCopyMultipleRows([IncludeDataSources(TestProvNameDb2i.All)] string context)
		{
			BulkCopyTest(context, BulkCopyType.MultipleRows, batchSize: 100, totalRecords: 5000, notifyAfter: 1000, syncPath: true).GetAwaiter().GetResult();
		}

		[Test]
		public async Task BulkCopyProviderSpecific([IncludeDataSources(TestProvNameDb2i.All_AccessClient, TestProvNameDb2i.All_DB2Connect)] string context, [Values]bool syncPath)
		{
			if (TestProvNameDb2i.IsiSeriesAccessClient(context))
				await BulkCopyTest_AccessClient(context, BulkCopyType.ProviderSpecific, batchSize: 1000, totalRecords: 5001, notifyAfter: 2000, syncPath);
			else
				await BulkCopyTest(context, BulkCopyType.ProviderSpecific, batchSize: 1000, totalRecords: 5001, notifyAfter: 2000, syncPath);
		}

		[Test]
		public void BulkCopyLinqTypesMultipleRows([IncludeDataSources(TestProvNameDb2i.All)] string context)
		{
			using (var db = new DataConnection(context))
			{
				try
				{
					db.BulkCopy(
						new BulkCopyOptions { BulkCopyType = BulkCopyType.MultipleRows },
						Enumerable.Range(0, 10).Select(n =>
							new LinqDataTypes
							{
								ID = 4000 + n,
								MoneyValue = 1000m + n,
								DateTimeValue = new DateTime(2001, 1, 11, 1, 11, 21, 100),
								BoolValue = true,
								GuidValue = Guid.NewGuid(),
								SmallIntValue = (short)n
							}
						));
				}
				catch (Exception e)
				{
					Assert.Fail(e.ToString());
				}
				finally
				{
					db.GetTable<LinqDataTypes>().Delete(p => p.ID >= 4000);
				}
			}
		}
	}
}
