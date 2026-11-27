package spec

import fabric.rw.*
import lightdb.doc.{JsonConversion, RecordDocument, RecordDocumentModel}
import lightdb.id.Id
import lightdb.sql.SQLStoreTransaction
import lightdb.sql.dsl.SQLDsl.*
import lightdb.store.{Collection, CollectionManager}
import lightdb.time.Timestamp
import lightdb.upgrade.DatabaseUpgrade
import lightdb.LightDB
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AsyncWordSpec
import rapid.{AsyncTaskSpec, Task}

import java.nio.file.Path

/**
 * pg_trgm fuzzy matching in the SQLDsl: `wordSimilarTo` (`? <% col`) finds a misspelled fragment inside a longer name, and
 * `similarTo` (`col % ?`) a misspelled whole name, while unrelated names stay out. Needs the pg_trgm extension.
 */
@EmbeddedTest
class PostgreSQLDslTrigramSpec extends AsyncWordSpec with AsyncTaskSpec with Matchers with PostgreSQLAvailability {
  private val names = List("the godfather", "the godfather part ii", "goodfellas", "fast and furious", "kims convenience",
    "marisa tomei").map(n => Named(n, _id = Id(n.replace(' ', '-'))))

  private def ids(where: Expr): Task[List[String]] = DB.named.transaction { tx =>
    val sqlTx = tx.asInstanceOf[SQLStoreTransaction[Named, Named.type]]
    sqlTx.search[Row](select(colAs(col("_id"), "id")).from(table(DB.named)).where(where).orderBy(asc(col("_id"))).toSQLQuery).flatMap(_.list)
  }.map(_.map(_.id))

  "Trigram operators in the SQLDsl" should {
    "initialize the database" in {
      DB.init.flatMap(_ => DB.truncate()).succeed
    }
    "insert the names" in {
      DB.named.transaction(_.insert(names)).succeed
    }
    "find a misspelled fragment inside a longer name, and nothing unrelated" in {
      ids(col("name").wordSimilarTo("godfathr")).map(_ should be(List("the-godfather", "the-godfather-part-ii")))
    }
    "find a misspelled whole name" in {
      ids(col("name").similarTo("marissa tomei")).map(_ should be(List("marisa-tomei")))
    }
    "combine with other expressions" in {
      ids(col("name").wordSimilarTo("godfathr").and(col("name").like("%part%"))).map(_ should be(List("the-godfather-part-ii")))
    }
    "dispose the database" in {
      DB.dispose.succeed
    }
  }

  case class Row(id: String)
  object Row {
    implicit val rw: RW[Row] = RW.gen
  }

  object DB extends LightDB {
    override type SM = CollectionManager
    override val storeManager: CollectionManager = PostgreSQLTestSupport.storeManager
    override def name: String = "PostgreSQLDslTrigramSpec"
    lazy val directory: Option[Path] = None
    val named: Collection[Named, Named.type] = store(Named)()
    override def upgrades: List[DatabaseUpgrade] = Nil
  }

  case class Named(name: String,
                   created: Timestamp = Timestamp(),
                   modified: Timestamp = Timestamp(),
                   _id: Id[Named] = Named.id()) extends RecordDocument[Named]

  object Named extends RecordDocumentModel[Named] with JsonConversion[Named] {
    override implicit val rw: RW[Named] = RW.gen
    val name: I[String] = field.index("name", (n: Named) => n.name)
  }
}
