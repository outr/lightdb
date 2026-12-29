package lightdb.sql

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

/** Which stored text is worth parsing as JSON: what JSON could be, and not ordinary prose. */
class StoredTextShapeSpec extends AnyWordSpec with Matchers {
  "Stored text" should {
    "be parsed where it could be JSON" in {
      List("""{"a":1}""", " [1, 2] ", "\"text\"", "12", "-3.5E7", "true", "false", "null").filterNot(SQLStoreTransaction.mayBeJson) shouldBe Nil
    }
    "not be parsed where it is prose, a date, an id or nothing" in {
      List("", "  ", "the kiln is cold", "true enough", "null and void", "12 jars", "2026-12-28T10:00", "\"Hello\" she said", "[draft] a note", "{x", "-")
        .filter(SQLStoreTransaction.mayBeJson) shouldBe List("-")
    }
  }
}
