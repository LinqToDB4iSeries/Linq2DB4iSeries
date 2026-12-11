using NUnit.Framework;
using LinqToDB;
using System.Linq;

namespace Tests.DataProvider
{
	public partial class DB2iSeriesTests
	{
		[Test]
		public void ZeroPad([DataSources] string context)
		{
			using (var db = GetDataContext(context))
			{
				var v = db.Person.FirstOrDefault(x => Sql.ZeroPad(x.ID, 3) == "001");

				Assert.That(v, Is.Not.Null);
			}
		}

		[Test]
		public void Substr([DataSources] string context)
		{
			using (var db = GetDataContext(context))
			{
				var v = db.Person.FirstOrDefault(x => Sql.Substring(x.FirstName, 2, 2) == "oh");

				Assert.That(v, Is.Not.Null);
			}
		}

		[Test]
		public void TrimLeft([DataSources] string context)
		{
			using (var db = GetDataContext(context))
			{
				var v = db.Person.Select(x => new 
				{
					Trimmed = Sql.TrimLeft(" " + x.FirstName),
					x.FirstName
				}).FirstOrDefault();

				Assert.That(v, Is.Not.Null);
				Assert.That(v.Trimmed, Is.EqualTo(v.FirstName));
			}
		}

		[Test]
		public void TrimRight([DataSources] string context)
		{
			using (var db = GetDataContext(context))
			{
				var v = db.Person.Select(x => new 
				{
					Trimmed = Sql.TrimRight(x.FirstName + " "),
					x.FirstName
				}).FirstOrDefault();

				Assert.That(v, Is.Not.Null);
				Assert.That(v.Trimmed, Is.EqualTo(v.FirstName));
			}
		}

		[Test]
		public void Truncate([DataSources] string context)
		{
			using (var db = GetDataContext(context))
			{
				var v = db.Person.FirstOrDefault(x => Sql.Truncate(1.134) == x.ID);

				Assert.That(v, Is.Not.Null);
			}
		}
	}
}
