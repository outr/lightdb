package spec

import fabric.rw.*
import lightdb.doc.{JsonConversion, RecordDocument, RecordDocumentModel}
import lightdb.filter.*
import lightdb.id.Id
import lightdb.sql.SQLStoreTransaction
import lightdb.store.{Collection, CollectionManager}
import lightdb.time.Timestamp
import lightdb.upgrade.DatabaseUpgrade
import lightdb.{LightDB, Sort}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AsyncWordSpec
import rapid.{AsyncTaskSpec, Task}

import java.nio.file.Path

/**
 * A best-match search of many words over a table too large to count for each of them: the terms are weighed by a sample and the ranking
 * is still by relevance, and the search costs a small part of what counting each word over the whole table did.
 */
@EmbeddedTest
class PostgreSQLLargeBestMatchSpec extends AsyncWordSpec with AsyncTaskSpec with Matchers with PostgreSQLAvailability {
  private val Rows = 20_000
  private val words = (0 until 32).map(i => s"term$i").toList

  // term<i> is in one row of i + 1; every text has 150 other words.
  private def text(row: Int): String =
    (words.zipWithIndex.collect { case (w, i) if row % (i + 1) == 0 => w } ++ (1 to 150).map(k => s"filler${(row * 31 + k * 17) % 5000}")).mkString(" ")

  private val anyWord: Filter[Page] =
    Filter.Multi(minShould = 1, filters = ("zebra" :: words).map(w => FilterClause(Page.text.exactly(w), Condition.Should, None)))

  "A best-match search over a large table" should {
    "initialize the database with its pages" in {
      for {
        _ <- DB.init
        _ <- DB.truncate()
        _ <- DB.pages.transaction(_.insert((1 to Rows).toList.map(i => Page(text(i), _id = Id(s"page$i")))))
        _ <- DB.pages.transaction(_.insert(Page(s"zebra ${(1 to 150).map(k => s"filler$k").mkString(" ")}", _id = Id("zebra"))))
        _ <- DB.pages.transaction { tx =>
          Task(tx.asInstanceOf[SQLStoreTransaction[Page, Page.type]].state.openConnection().createStatement().execute(s"ANALYZE ${tx.asInstanceOf[SQLStoreTransaction[Page, Page.type]].fqn}"))
        }
      } yield succeed
    }
    "rank a rare word above common ones, by the same weights each time, in seconds" in {
      def search = DB.pages.transaction(_.query.filter(_ => anyWord).sort(Sort.BestMatch()).limit(40).scored.search.flatMap(_.listWithScore))
        .map(_.map((p, s) => p._id.value -> s))
      for {
        first <- search
        start = System.currentTimeMillis()
        second <- search
        took = System.currentTimeMillis() - start
        rare <- DB.pages.transaction(_.query.filter(p => p.text.exactly("zebra") || p.text.exactly("term1")).sort(Sort.BestMatch()).limit(3).toList)
      } yield {
        scribe.info(s"32 words over $Rows rows: $took ms")
        first shouldBe second
        first.map(_._2) shouldBe first.map(_._2).sorted.reverse
        rare.head._id.value shouldBe "zebra"
        took should be < 15_000L
      }
    }
    "dispose the database" in {
      DB.truncate().flatMap(_ => DB.dispose).succeed
    }
  }

  object DB extends LightDB {
    override type SM = CollectionManager
    override val storeManager: CollectionManager = PostgreSQLTestSupport.storeManager
    override def name: String = "PostgreSQLLargeBestMatchSpec"
    lazy val directory: Option[Path] = None
    val pages: Collection[Page, Page.type] = store(Page)()
    override def upgrades: List[DatabaseUpgrade] = Nil
  }
}

case class Page(text: String,
                created: Timestamp = Timestamp(),
                modified: Timestamp = Timestamp(),
                _id: Id[Page] = Page.id()) extends RecordDocument[Page]

object Page extends RecordDocumentModel[Page] with JsonConversion[Page] {
  override implicit val rw: RW[Page] = RW.gen
  val text: T = field.tokenized("text", _.text)
}
