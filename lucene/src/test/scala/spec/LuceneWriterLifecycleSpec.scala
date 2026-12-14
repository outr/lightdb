package spec

import lightdb.lucene.LuceneDurability
import lightdb.lucene.index.Index
import org.apache.lucene.document.{Document, Field, StringField}
import org.apache.lucene.search.MatchAllDocsQuery
import org.apache.lucene.store.AlreadyClosedException
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.file.{Files, Path}
import java.util.Comparator
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/**
 * An on-disk index keeps one writer per directory: a thread interrupted while opening a searcher must not close it,
 * a writer closing on another thread must finish before a new one is opened, and a disposed index opens no writer.
 */
@EmbeddedTest
class LuceneWriterLifecycleSpec extends AnyWordSpec with Matchers {
  private val root: Path = Path.of("db", "LuceneWriterLifecycleSpec")

  private def fresh(name: String): Path = {
    val dir = root.resolve(name)
    if Files.exists(dir) then Files.walk(dir).sorted(Comparator.reverseOrder()).forEach(p => Files.delete(p))
    Files.createDirectories(dir)
  }

  private def doc(id: String): Document = {
    val d = new Document
    d.add(new StringField("_id", id, Field.Store.YES))
    d
  }

  private def add(index: Index, id: String): Unit = {
    index.beginChange()
    index.write(_.addDocument(doc(id)))
    index.transactionCommitted()
  }

  private def count(index: Index): Int = {
    val s = index.createIndexSearcher()
    try s.count(new MatchAllDocsQuery) finally index.releaseIndexSearch(s)
  }

  "an on-disk Lucene index" should {
    "keep its writer and published documents when a thread opening a searcher is interrupted" in {
      val index = Index(Some(fresh("interrupt")), LuceneDurability.Deferred(1.hour))
      add(index, "a")
      val reader = new Thread(() => {
        Thread.currentThread().interrupt()
        try index.releaseIndexSearch(index.createIndexSearcher())
        catch { case _: Throwable => () }
      })
      reader.start()
      reader.join()
      try {
        count(index) should be(1)
        add(index, "b")
        count(index) should be(2)
      } finally index.dispose()
    }

    "open no writer once disposed, so the directory can be opened again" in {
      val dir = fresh("dispose")
      val first = Index(Some(dir), LuceneDurability.Deferred(1.hour))
      add(first, "a")
      val held = first.createIndexSearcher()
      first.dispose()
      first.releaseIndexSearch(held)
      an[AlreadyClosedException] should be thrownBy first.createIndexSearcher()
      val second = Index(Some(dir), LuceneDurability.Deferred(1.hour))
      try {
        count(second) should be(1)
        add(second, "b")
        count(second) should be(2)
      } finally second.dispose()
    }

    "keep every published document while searchers are opened on interrupted threads beside writes and deferred commits" in {
      val loops = sys.env.get("LUCENE_LIFECYCLE_LOOPS").map(_.toInt).getOrElse(10)
      val writers = 4
      val perWriter = 40
      val failures = (1 to loops).flatMap { loop =>
        val index = Index(Some(fresh(s"stress-$loop")), LuceneDurability.Deferred(2.millis))
        val writeErrors = new ConcurrentLinkedQueue[Throwable]
        val running = new AtomicBoolean(true)
        val writerThreads = (1 to writers).map { w =>
          Thread.ofPlatform().start(() => {
            (1 to perWriter).foreach { i =>
              try add(index, s"$w-$i")
              catch { case t: Throwable => writeErrors.add(t) }
            }
          })
        }
        val readerThreads = (1 to 4).map { _ =>
          Thread.ofVirtual().start(() => {
            while running.get() do {
              try index.releaseIndexSearch(index.createIndexSearcher())
              catch { case _: Throwable => () }
              Thread.interrupted()
            }
          })
        }
        val interrupter = Thread.ofPlatform().start(() => {
          while running.get() do {
            readerThreads.foreach(_.interrupt())
            Thread.onSpinWait()
          }
        })
        writerThreads.foreach(_.join())
        running.set(false)
        interrupter.join()
        readerThreads.foreach(_.join())
        val found = try count(index) catch { case t: Throwable => writeErrors.add(t); -1 }
        try index.dispose() catch { case t: Throwable => writeErrors.add(t) }
        val expected = writers * perWriter
        if writeErrors.isEmpty && found == expected then None
        else Some(s"loop $loop: $found of $expected documents, errors: ${writeErrors.asScala.map(_.toString).toList.distinct.take(3).mkString("; ")}")
      }
      println(s"LuceneWriterLifecycleSpec stress: ${failures.size} of $loops loops failed, ${failures.count(_.contains("Lock held"))} with a second writer refused the lock")
      failures.take(5).foreach(println)
      failures should be(Nil)
    }
  }
}
