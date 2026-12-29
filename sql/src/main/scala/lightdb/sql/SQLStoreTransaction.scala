package lightdb.sql

import fabric.define.{DefType, Definition}
import fabric.io.{JsonFormatter, JsonParser}
import fabric.rw.*
import fabric.{Arr, Bool, Json, Null, NumDec, NumInt, Obj, Str, arr, bool, num, obj, str}
import lightdb.aggregate.{AggregateFilter, AggregateFunction, AggregateQuery, AggregateType}
import lightdb.distance.Distance
import lightdb.doc.{Document, DocumentModel, JsonConversion}
import lightdb.error.DuplicateIdException
import lightdb.facet.{FacetQuery, FacetResult, FacetResultValue, FacetValue}
import lightdb.facet.FacetComputation
import lightdb.field.Field.Tokenized
import lightdb.field.Field.FacetField
import lightdb.field.{Field, FieldAndValue, IndexingState}
import lightdb.filter.{Condition, Filter, NestedQuerySupport}
import lightdb.filter.{FilterPlanner, QueryOptimizer}
import lightdb.*
import lightdb.id.Id
import lightdb.materialized.{MaterializedAggregate, MaterializedAndDoc, MaterializedIndex}
import lightdb.spatial.{DistanceAndDoc, Geo}
import lightdb.sql.dsl.TxnSqlDsl
import lightdb.sql.query.{SQLPart, SQLQuery}
import lightdb.store.{Conversion, Store}
import lightdb.store.write.WriteOp
import lightdb.transaction.{CollectionTransaction, NestedQueryTransaction, PrefixScanningTransaction, RollbackSupport}
import lightdb.util.ActionIterator
import lightdb.{Query, SearchResults, Sort, SortDirection}
import profig.Profig
import rapid.Task

import java.sql.{PreparedStatement, ResultSet, SQLException, Types}
import scala.collection.mutable
import scala.util.Try

trait SQLStoreTransaction[Doc <: Document[Doc], Model <: DocumentModel[Doc]]
  extends CollectionTransaction[Doc, Model]
    with NestedQueryTransaction[Doc, Model]
    with PrefixScanningTransaction[Doc, Model]
    with RollbackSupport[Doc, Model] {
  override def store: SQLStore[Doc, Model]

  def state: SQLState[Doc, Model]

  private val upsertBatchMax: Int = math.max(1, Profig("lightdb.sql.batch.upsert.max").opt[Int].getOrElse(1))

  def fqn: String = store.fqn

  /** How a query's score is computed: the score expression, and any FROM sources and filter it needs. */
  protected case class BestMatchPlan(score: SQLPart,
                                     joinFromSuffix: List[SQLPart] = Nil,
                                     matchFilter: SQLPart = SQLPart.Fragment("1=1"))

  protected val scoreColumn: String = SqlIdent.quote("__score")

  /**
   * The score of each row the filter keeps, as Lucene scores the same query, so one LightDB query ranks alike on every store. A
   * tokenized `Exact`, and each token of a tokenized `Equals`, scores BM25 (see [[textTermScore]]); any other filter scores 1. A
   * `Multi` sums its `Must` and `Should` clauses, each times its boost (1 when none is given): a `Should` only where it matched, a
   * group only where the group matched. `Filter` and `MustNot` clauses do not score. A group that requires no clause (no `Must`, and
   * no `Should` it must match) adds 1 for every row it keeps, as Lucene's match-all clause does there. No filter scores every row 1.
   */
  protected def bestMatchPlan(filter: Option[Filter[Doc]]): BestMatchPlan = {
    if textTerms(filter).nonEmpty && !ranksText then throw new UnsupportedOperationException(
      s"${store.name} (${getClass.getSimpleName}) cannot rank tokenized text, so it cannot sort by best match."
    )
    val terms = textTerms(filter)
    val join = if ranksTextNatively then None else wordsJoin(terms.map(_.fieldName).distinct)
    lazy val statistics = textStatistics(terms)
    BestMatchPlan(filter.map(scorePart(_, 1.0, statistics, join.nonEmpty)).getOrElse(SQLPart.Fragment("1.0")), join.toList)
  }

  /** `filter` as a WHERE condition for a query built in [[lightdb.sql.dsl.SQLDsl]] over this store's table (see `SQLDsl.partExpr`):
    * it keeps the rows this store's own query keeps. Columns are named unqualified, so the query may alias the table. */
  def filterSQL(filter: Filter[Doc]): SQLPart = filter2Part(filter)

  /** The score Sort.BestMatch ranks `filter`'s rows by (see [[bestMatchPlan]]), for a SQLDsl query over this store's table (see
    * `SQLDsl.partValue`). Clause scores name their columns unqualified; a tokenized text term's BM25 names the table, so a query
    * scoring text must not alias it. Fails where the score needs a join of its own (SQLite's FTS5 ranking). */
  def scoreSQL(filter: Filter[Doc]): SQLPart = {
    val terms = textTerms(Some(filter))
    if terms.nonEmpty && !ranksText then bestMatchPlan(Some(filter)).score
    else if terms.nonEmpty && ranksTextNatively then throw new UnsupportedOperationException(
      s"${store.name}: this score needs a join of its own, so it cannot be embedded in another query."
    )
    else {
      lazy val statistics = textStatistics(terms)
      scorePart(filter, 1.0, statistics, joined = false)
    }
  }

  private def scorePart(f: Filter[Doc], boost: Double, statistics: => TextStatistics, joined: Boolean): SQLPart = f match {
    case m: Filter.Multi[Doc] =>
      val hasShould = m.filters.exists(c => c.condition == Condition.Should || c.condition == Condition.Filter)
      val minShouldMatch = if hasShould then m.minShould else 0
      val clauses = m.filters.flatMap { c =>
        val clauseBoost = boost * c.boost.getOrElse(1.0)
        c.condition match {
          case Condition.Must => List(scorePart(c.filter, clauseBoost, statistics, joined))
          case Condition.Should if leafTextTerms(c.filter, clauseBoost).nonEmpty => List(scorePart(c.filter, clauseBoost, statistics, joined))
          case Condition.Should => List(SQLQuery(List(
            SQLPart.Fragment("(CASE WHEN "), filter2Part(c.filter), SQLPart.Fragment(" THEN "), scorePart(c.filter, clauseBoost, statistics, joined),
            SQLPart.Fragment(" ELSE 0.0 END)")
          )))
          case _ => Nil
        }
      }
      val matchAll = if minShouldMatch <= 0 && !m.filters.exists(_.condition == Condition.Must) then List(number(boost)) else Nil
      sumParts(clauses ::: matchAll)
    case _ => leafTextTerms(f, boost) match {
      case Nil => number(boost)
      case terms => sumParts(terms.map(textTermScore(_, statistics, joined)))
    }
  }

  private def number(d: Double): SQLPart = SQLPart.Fragment(java.math.BigDecimal.valueOf(d).toPlainString)

  private def sumParts(parts: List[SQLPart]): SQLPart =
    if parts.isEmpty then SQLPart.Fragment("0.0")
    else SQLQuery(SQLPart.Fragment("(") :: parts.intersperse(SQLPart.Fragment(" + ")) ::: List(SQLPart.Fragment(")")))

  /** One query token a best-match ranking scores: the tokenized field it was asked of, its words (see [[TextWords]]), and the boost
    * of its clause. */
  protected case class TextTerm(fieldName: String, words: List[String], boost: Double)

  /** The text terms one filter scores by BM25: a tokenized `Exact`'s token, or each token of a tokenized `Equals`. */
  private def leafTextTerms(f: Filter[Doc], boost: Double): List[TextTerm] = {
    def tokenized(name: String): Boolean = store.model.fields.exists(f => f.name == name && f.isTokenized)
    def term(fieldName: String, token: String): Option[TextTerm] =
      Some(TextWords(token)).filter(_.nonEmpty).map(words => TextTerm(fieldName, words, boost))
    f match {
      case e: Filter.Exact[Doc @unchecked, _] if tokenized(e.fieldName) => term(e.fieldName, e.query).toList
      case e: Filter.Equals[Doc @unchecked, _] if e.value != null && e.value != None && tokenized(e.fieldName) =>
        e.getJson(store.model) match {
          case Str(s, _) => s.split("\\s+").toList.flatMap(t => term(e.fieldName, t))
          case _ => Nil
        }
      case _ => Nil
    }
  }

  /**
   * The text terms of `filter` that score, as Lucene scores them: a tokenized `Exact`'s token and each token of a tokenized `Equals`,
   * under `Must` and `Should` clauses (`Filter` and `MustNot` clauses do not score).
   */
  protected def textTerms(filter: Option[Filter[Doc]]): List[TextTerm] = {
    def loop(f: Filter[Doc], boost: Double): List[TextTerm] = f match {
      case m: Filter.Multi[Doc] => m.filters.flatMap { c =>
        c.condition match {
          case Condition.Must | Condition.Should => loop(c.filter, boost * c.boost.getOrElse(1.0))
          case _ => Nil
        }
      }
      case _ => leafTextTerms(f, boost)
    }
    filter.toList.flatMap(loop(_, 1.0)).distinct
  }

  /**
   * A column's text in its word form (see [[TextWords]]) as this dialect writes it, given the column (qualified as needed). `None`
   * when the dialect cannot: tokenized predicates then fall back to substring LIKE, and a best-match sort over text terms fails.
   */
  protected def wordsText(column: String): Option[String] = None

  /** Whether this dialect matches tokenized text by whole words and ranks it. */
  protected def ranksText: Boolean = wordsText("x").nonEmpty

  protected def charLengthSQL(expression: String): String = s"LENGTH($expression)"

  protected def positionSQL(needle: String, haystack: String): String = s"POSITION($needle IN $haystack)"

  protected def greatestPart(a: SQLPart, b: SQLPart): SQLPart =
    SQLQuery(List(SQLPart.Fragment("GREATEST("), a, SQLPart.Fragment(", "), b, SQLPart.Fragment(")")))

  protected def doubleType: String = "DOUBLE PRECISION"

  /** Whether `column` holds `words` as consecutive whole words. */
  protected def textMatchPart(column: String, words: List[String]): SQLPart =
    if words.isEmpty then SQLPart.Fragment("1=0")
    else withArg(s"${positionSQL("?", wordsText(column).get)} > 0", TextWords.pattern(words).json)

  /** How many times a row that matches `words` holds them, `text` being its word form. */
  protected def textFrequencyPart(text: String, words: List[String]): SQLPart = {
    val pattern = TextWords.pattern(words)
    withArg(s"((${charLengthSQL(text)} - ${charLengthSQL(s"REPLACE($text, ?, '')")}) / ${pattern.length})", pattern.json)
  }

  /** `sql` with its one `?` bound to `arg`, the rest kept as written (a dialect's text may hold what reads as a named placeholder). */
  private def withArg(sql: String, arg: Json): SQLPart = {
    val at = sql.indexOf('?')
    SQLQuery(List(SQLPart.Fragment(sql.substring(0, at)), SQLPart.Arg(arg), SQLPart.Fragment(sql.substring(at + 1))))
  }

  /** Whether the store ranks text terms with an index of its own, their clauses scoring nothing here. */
  protected def ranksTextNatively: Boolean = false

  /** A join giving each row the filter keeps the word form of its `fieldNames` ([[formColumn]]), worked out once however many terms
    * are scored. `None` where the dialect has no such join: each term's score works it out itself. */
  protected def wordsJoin(fieldNames: List[String]): Option[SQLPart] = None

  protected def formColumn(fieldName: String): String = SqlIdent.quote(s"__form_$fieldName")

  /** What BM25 weighs terms by: how many rows the table has, each field's average length in characters, and how many rows hold
    * each term's words. */
  protected case class TextStatistics(rows: Double, averages: Map[String, Double], documents: Map[(String, List[String]), Double]) {
    def inverseDocumentFrequency(t: TextTerm): Double = {
      val holding = documents.getOrElse(t.fieldName -> t.words, 0.0)
      math.log(1.0 + (rows - holding + 0.5) / (holding + 0.5))
    }
  }

  /** The table a statistics pass reads: all of it, or a sample where the dialect takes one. */
  protected def statisticsSource(): String = store.fqn

  /** Follows a subquery whose expressions are to be worked out once per row, where the dialect would otherwise inline them. */
  protected def materializedSuffix: String = ""

  /** The statistics of `terms`, read in one pass over [[statisticsSource]] that works out each row's word form once. */
  protected def textStatistics(terms: List[TextTerm]): TextStatistics = {
    import SQLPart.Fragment
    val fields = terms.map(_.fieldName).distinct
    val keys = terms.map(t => t.fieldName -> t.words).distinct
    if keys.isEmpty then TextStatistics(0.0, Map.empty, Map.empty)
    else {
      def length(field: String) = SqlIdent.quote(s"__length_$field")
      val averages = fields.map(f => Fragment(s"AVG(${length(f)})"))
      val holding = keys.map((f, words) => SQLQuery(List(Fragment("SUM(CASE WHEN "),
        withArg(s"${positionSQL("?", formColumn(f))} > 0", TextWords.pattern(words).json), Fragment(" THEN 1 ELSE 0 END)"))))
      val columns = fields.flatMap { f =>
        val column = SqlIdent.quote(f)
        List(s"CAST(${charLengthSQL(s"COALESCE($column, '')")} AS $doubleType) AS ${length(f)}", s"${wordsText(column).get} AS ${formColumn(f)}")
      }
      val query = SQLQuery(Fragment("SELECT ") :: (Fragment("COUNT(*)") :: averages ::: holding).intersperse(Fragment(", ")) :::
        List(Fragment(s" FROM (SELECT ${columns.mkString(", ")} FROM ${statisticsSource()}$materializedSuffix) AS ${SqlIdent.quote("__bm")}")))
      state.closePendingResults()
      val results = resultsFor(query)
      val rs = results.rs
      try {
        rs.next()
        TextStatistics(rs.getDouble(1), fields.zipWithIndex.map((f, i) => f -> rs.getDouble(i + 2)).toMap,
          keys.zipWithIndex.map((k, i) => k -> rs.getDouble(i + 2 + fields.size)).toMap)
      } finally {
        rs.close()
        results.release(state)
      }
    }
  }

  /**
   * One term's BM25 score (Lucene's k1 and b): where the row holds it, the term's inverse document frequency times its frequency in
   * the row, saturated, with the row's length (in characters) against the table's average ([[textStatistics]]); 0 elsewhere. The
   * row's word form is the joined one ([[wordsJoin]]) where there is one.
   */
  protected def textTermScore(t: TextTerm, statistics: => TextStatistics, joined: Boolean): SQLPart = {
    import SQLPart.Fragment
    val k1 = TextWords.K1.toString
    val b = TextWords.B.toString
    val column = s"${store.fqn}.${SqlIdent.quote(t.fieldName)}"
    val form = if joined then formColumn(t.fieldName) else wordsText(column).get
    def value(d: Double): SQLPart = SQLQuery(List(Fragment("CAST("), SQLPart.Arg(d.json), Fragment(s" AS $doubleType)")))
    val matches = if joined then withArg(s"${positionSQL("?", form)} > 0", TextWords.pattern(t.words).json) else textMatchPart(column, t.words)
    def frequency: SQLPart =
      SQLQuery(List(Fragment("CAST("), greatestPart(Fragment("1"), textFrequencyPart(form, t.words)), Fragment(s" AS $doubleType)")))
    val average = statistics.averages.getOrElse(t.fieldName, 0.0)
    val ratio = if average <= 0.0 then Fragment("1.0")
      else SQLQuery(List(Fragment(s"CAST(${charLengthSQL(s"COALESCE($column, '')")} AS $doubleType) / "), value(average)))
    SQLQuery(List(
      Fragment("(CASE WHEN "), matches, Fragment(" THEN "), number(t.boost), Fragment(" * "), value(statistics.inverseDocumentFrequency(t)),
      Fragment(" * "), frequency, Fragment(" / ("), frequency, Fragment(s" + $k1 * (1 - $b + $b * "), ratio, Fragment(")) ELSE 0.0 END)")
    ))
  }

  /**
   * Hook for backends to provide an optimized tokenized (full-text-like) equality predicate: every whitespace-separated token of
   * `value` is in the field, as whole words. Without [[wordsText]] the default falls back to token-by-token LIKE matching.
   *
   * Receives `fieldName` as a raw (unquoted) column name — implementations that emit it into
   * SQL should route through [[SqlIdent.quote]].
   */
  protected def tokenizedEqualsPart(fieldName: String, value: String): SQLPart = {
    val q = SqlIdent.quote(fieldName)
    val tokens = value.split("\\s+").toList.filter(_.nonEmpty)
    val parts = if ranksText then tokens.map(t => textMatchPart(q, TextWords(t))) else tokens.map(t => likePart(q, s"%$t%"))
    if parts.isEmpty then SQLPart.Fragment("1=1") else SQLQuery(parts.intersperse(SQLPart.Fragment(" AND ")))
  }

  /**
   * Hook for backends to provide an optimized single-token containment predicate
   * on a tokenized field — the SQL analogue of a Lucene term query, which is what
   * `Filter.Exact` means on a tokenized field: "contains this token" (its words, whole
   * and consecutive), not "the whole stored text equals this token". Without
   * [[wordsText]] the default is a LIKE on the token: substring containment, so a
   * token that is part of a longer word overmatches.
   *
   * Receives `fieldName` as a raw (unquoted) column name — see [[tokenizedEqualsPart]].
   */
  protected def tokenizedExactPart(fieldName: String, token: String): SQLPart =
    if ranksText then textMatchPart(SqlIdent.quote(fieldName), TextWords(token))
    else likePart(SqlIdent.quote(fieldName), s"%$token%")

  /**
   * Hook for dialects to rewrite a fully rendered query before it is prepared. The DSL renders
   * portable SQL that SQLite/PostgreSQL/H2/DuckDB all accept; MySQL/MariaDB differ in places the
   * DSL cannot see from the outside (`RAND()`, no `LIMIT` directly inside `IN (SELECT …)`). Applied
   * at every execution entry point, so the rewritten text is also what keys the prepared-statement
   * cache; entry points nest (`search` → `resultsFor`), so implementations must be idempotent.
   */
  protected def dialectQuery(sql: SQLQuery): SQLQuery = sql

  /**
   * Hook for backends to provide an optimized tokenized inequality predicate.
   * Default behavior is NOT(all tokens present).
   *
   * Receives `fieldName` as a raw (unquoted) column name — see [[tokenizedEqualsPart]].
   */
  protected def tokenizedNotEqualsPart(fieldName: String, value: String): SQLPart = {
    SQLQuery(List(SQLPart.Fragment("NOT("), tokenizedEqualsPart(fieldName, value), SQLPart.Fragment(")")))
  }

  /**
   * Hook for backends to provide an indexed membership predicate for array-like fields.
   * If None, default behavior uses LIKE against the stored JSON representation.
   */
  protected def arrayContainsAllParts(fieldName: String, values: List[Json]): Option[SQLPart] = None

  protected def arrayNotContainsAllParts(fieldName: String, values: List[Json]): Option[SQLPart] = None

  /**
   * Transaction-aware, type-safe SQL DSL.
   *
   * This complements `sql[V](query: String)(builder: SQLQuery => SQLQuery)` for raw ad-hoc queries.
   */
  def sql: TxnSqlDsl.Builder[Doc, Model] = TxnSqlDsl(this)

  override def jsonStream: rapid.Stream[Json] = rapid.Stream.fromIterator(Task {
    val connection = state.openConnection()
    val s = connection.createStatement()
    s.setFetchSize(1000)
    state.register(s)
    val rs = s.executeQuery(s"SELECT * FROM ${store.fqn}")
    state.register(rs)
    ActionIterator(storedRows(rs), onClose = () => {
      Try(rs.close())
      Try(s.close())
    })
  })

  override def jsonPrefixStream(prefix: String): rapid.Stream[Json] = rapid.Stream.fromIterator(Task {
    val connection = state.openConnection()
    val idCol = SqlIdent.quote(store.model._id.name)
    val ps = connection.prepareStatement(s"SELECT * FROM ${store.fqn} WHERE $idCol LIKE ? ORDER BY $idCol")
    state.register(ps)
    populate(ps, Str(s"$prefix%"), 0)
    val rs = ps.executeQuery()
    state.register(rs)
    ActionIterator(storedRows(rs), onClose = () => {
      Try(rs.close())
      Try(ps.close())
    })
  })

  /**
   * Set ONLY these columns, for these documents, in one batched statement.
   *
   * The SQL-specific half of a field-scoped re-index. The generic path upserts whole documents, which
   * for a backfill is almost entirely wasted work: every column rewritten and every index maintained
   * to populate one. Backfilling a single derived column over 1.4M rows that way was measured at 3%
   * after five hours.
   *
   * `UPDATE ... SET c = ? WHERE _id = ?` instead — one prepared statement, one round trip per batch,
   * and the write touches only the columns asked for. Values still come from the field definitions via
   * `getJson`, exactly as the upsert path binds them, so this changes how the write is issued and
   * never what is written.
   *
   * Rows that no longer exist simply update nothing; the count returned is what the database actually
   * changed rather than the number attempted.
   */
  override def updateFields(docs: List[Doc], fields: List[Field[Doc, ?]]): Task[Int] = Task {
    if (docs.isEmpty || fields.isEmpty) 0
    else {
      state.closePendingResults()
      val sets = fields.map(f => s"${SqlIdent.quote(f.name)} = ?").mkString(", ")
      val sql = s"UPDATE ${store.fqn} SET $sets WHERE ${SqlIdent.quote("_id")} = ?"
      state.withPreparedStatement(sql) { ps =>
        try {
          docs.foreach { doc =>
            // One IndexingState per document, matching the upsert path: it memoizes derived work for
            // the doc being written, so sharing one across documents would hand the second document
            // the first one's values.
            val indexingState = new IndexingState
            fields.zipWithIndex.foreach {
              case (field, index) => populate(ps, field.getJson(doc, indexingState), index)
            }
            populate(ps, Str(doc._id.value), fields.length)
            ps.addBatch()
          }
          state.markDirty()
          val counts = try ps.executeBatch() catch {
            case e: SQLException => throw store.recordWriteException(e, docs.map(_._id.value), fields.map(_.name) :+ store.idField.name)
          }
          counts.count(_ != 0)
        } finally state.returnPreparedStatement(sql, ps)
      }
    }
  }

  def populate(ps: PreparedStatement, arg: Json, index: Int): Unit = arg match {
    case Null => ps.setNull(index + 1, Types.NULL)
    case o: Obj => ps.setString(index + 1, JsonFormatter.Compact(o))
    case a: Arr => ps.setString(index + 1, JsonFormatter.Compact(a))
    case Str(s, _) => ps.setString(index + 1, s)
    case Bool(b, _) => ps.setInt(index + 1, if b then 1 else 0)
    case NumInt(l, _) => ps.setLong(index + 1, l)
    case NumDec(bd, _) => ps.setBigDecimal(index + 1, bd.bigDecimal)
  }

  override protected def _get[V](index: Field.UniqueIndex[Doc, V], value: V): Task[Option[Doc]] =
    Task(getOne(index, value, forUpdate = false))

  /** Where the store locks rows, `modify` reads the row with `FOR UPDATE`: the row lock holds until this transaction
    * commits or rolls back, so a `modify` of it from another process waits for that and then reads the committed row. */
  override protected def lockingRead(id: Id[Doc]): Task[Option[Doc]] =
    if store.supportsRowLocks then Task(getOne(store.idField, id, forUpdate = true))
    else super.lockingRead(id)

  private def getOne[V](index: Field.UniqueIndex[Doc, V], value: V, forUpdate: Boolean): Option[Doc] = {
    val b = new SQLQueryBuilder[Doc, Model](
      store = store,
      state = state,
      fields = store.fields.map(f => SQLPart.Fragment(SqlIdent.quote(f.name))),
      filters = List(filter2Part(index === value)),
      group = Nil,
      having = Nil,
      sort = Nil,
      limit = Some(1),
      offset = 0
    )
    val query = if forUpdate then SQLQuery(b.parts ::: List(SQLPart.Fragment("\nFOR UPDATE"))) else b.query
    val results = resultsFor(query)
    val rs = results.rs
    try {
      if rs.next() then {
        Some(getDoc(rs))
      } else {
        None
      }
    } finally {
      rs.close()
      results.release(state)
    }
  }

  override protected def _insert(doc: Doc): Task[Doc] = Task {
    val indexingState = new IndexingState
    state.withInsertPreparedStatement { ps =>
      store.fields.zipWithIndex.foreach {
        case (field, index) => populate(ps, field.getJson(doc, indexingState), index)
      }
      state.addInsert(doc._id.value)
      // Flush immediately so PK-violation surfaces as a DuplicateIdException at the call site.
      // For high-throughput inserts use the buffered/queued/async write handler — it batches via
      // `flushOps` below where a constraint violation also translates correctly (per-batch, not
      // per-doc).
      try state.executeInserts()
      catch {
        case e: SQLException if SQLStoreTransaction.isUniqueViolation(e) =>
          throw DuplicateIdException(store.name, doc._id)
      }
    }
    doc
  }

  override protected def _upsert(doc: Doc): Task[Doc] = Task {
    val indexingState = new IndexingState
    state.withUpsertPreparedStatement { ps =>
      state.beforeUpserts = archiveRetired
      store.fields.zipWithIndex.foreach {
        case (field, index) => populate(ps, field.getJson(doc, indexingState), index)
      }
      state.addUpsert(doc._id.value)
      if upsertBatchMax <= 1 || state.batchUpsert.get() >= upsertBatchMax then {
        state.executeUpserts()
        state.markDirty()
      }
    }
    doc
  }

  override protected def _exists(id: Id[Doc]): Task[Boolean] = get(id).map(_.nonEmpty)

  override protected def _count: Task[Int] = Task {
    val rs = executeQuery(s"SELECT COUNT(*) FROM ${store.fqn}")
    try {
      rs.next()
      rs.getInt(1)
    } finally {
      rs.close()
    }
  }

  override def _delete(id: Id[Doc]): Task[Boolean] = _deleteInternal(store.model._id, id)

  def flushOps(ops: Seq[WriteOp[Doc]]): Task[Unit] = Task {
    val inserts = mutable.ArrayBuffer.empty[Doc]
    val upserts = mutable.ArrayBuffer.empty[Doc]
    val deletes = mutable.ArrayBuffer.empty[Id[Doc]]

    ops.foreach {
      case WriteOp.Insert(doc) => inserts += doc; trackCacheWrite(doc._id, Some(doc))
      case WriteOp.Upsert(doc) => upserts += doc; trackCacheWrite(doc._id, Some(doc))
      case WriteOp.Delete(id) => deletes += id; trackCacheWrite(id, None)
    }
    // trackCacheWrite buffers into cachePending; commit's applyCachePending then
    // refreshes the store-level point cache. Without this, a cached SQL store
    // keeps returning the pre-write value after a warming read — this native
    // batch path bypasses Transaction.applyWriteOps (which tracks it generically).

    if inserts.nonEmpty then {
      state.withInsertPreparedStatement { ps =>
        inserts.foreach { doc =>
          val indexingState = new IndexingState
          store.fields.zipWithIndex.foreach {
            case (field, index) => populate(ps, field.getJson(doc, indexingState), index)
          }
          state.addInsert(doc._id.value)
        }
        try state.executeInserts()
        catch {
          case e: SQLException if SQLStoreTransaction.isUniqueViolation(e) =>
            throw DuplicateIdException(store.name, SQLStoreTransaction.failedInsertId(e, inserts.toList))
        }
      }
    }

    if upserts.nonEmpty then {
      state.withUpsertPreparedStatement { ps =>
        state.beforeUpserts = archiveRetired
        upserts.foreach { doc =>
          val indexingState = new IndexingState
          store.fields.zipWithIndex.foreach {
            case (field, index) => populate(ps, field.getJson(doc, indexingState), index)
          }
          state.addUpsert(doc._id.value)
        }
        state.executeUpserts()
        state.markDirty()
      }
    }

    if deletes.nonEmpty then {
      val connection = state.openConnection()
      val sql = SQLQuery.parse(s"DELETE FROM ${store.fqn} WHERE ${SqlIdent.quote(store.model._id.name)} = ?")
      val ps = connection.prepareStatement(sql.query)
      try {
        deletes.foreach { id =>
          sql.fillPlaceholder(store.model._id.rw.read(id)).populate(ps, this)
          ps.addBatch()
        }
        ps.executeBatch()
      } finally {
        ps.close()
      }
    }
  }

  protected def _deleteInternal[V](index: Field.UniqueIndex[Doc, V], value: V): Task[Boolean] = Task {
    val connection = state.openConnection()
    val sql = SQLQuery.parse(s"DELETE FROM ${store.fqn} WHERE ${SqlIdent.quote(index.name)} = ?")
    val ps = connection.prepareStatement(sql.query)
    try {
      sql.fillPlaceholder(index.rw.read(value)).populate(ps, this)
      ps.executeUpdate() > 0
    } finally {
      ps.close()
    }
  }

  override protected def _commit: Task[Unit] = state.commit

  override protected def _rollback: Task[Unit] = state.rollback

  override protected def _close: Task[Unit] = state.close

  override protected def _stage: Task[Unit] = Task(state.stage())

  // A failure on a joined transaction's connection is its owner's failure too: the owner aborts, and the shared
  // connection is never replaced under the owner's uncommitted writes.
  private def failed(t: Throwable): Throwable = {
    if state.isJoined then failGroup(t)
    t
  }

  def resultsFor(rendered: SQLQuery): SQLResults = {
    val sql = dialectQuery(rendered)
    if SQLStoreTransaction.LogQueries then scribe.info(s"Executing Query: ${sql.query} (${sql.args.mkString(", ")})")

    def run(): SQLResults = {
      state.closePendingResults()
      state.withPreparedStatement(sql.query) { ps =>
        sql.populate(ps, this)
        SQLResults(ps.executeQuery(), sql.query, ps)
      }
    }

    try {
      run()
    } catch {
      // PostgreSQL SQLSTATE 0A000, "cached plan must not change result type": DDL altered the result
      // shape of a statement this connection had already prepared SERVER-side. It says nothing about
      // the query -- the same SQL succeeds on any other connection -- and it is transient, appearing
      // for a few seconds around a deployment (migrations on startup, or an outgoing process still
      // serving on connections whose plans the incoming one just invalidated) and clearing as those
      // connections cycle out.
      //
      // The driver has already marked the connection broken, so ONE retry on a fresh one is the whole
      // fix. Without it every stale connection costs a real request a 500 before the pool discards it.
      case t: Throwable if SQLStoreTransaction.isStalePlan(t) && state.retryableRead =>
        scribe.warn(s"Stale cached plan (schema changed under a prepared statement); retrying on a fresh connection: ${sql.query}")
        state.discardConnection()
        try run()
        catch {
          case retried: Throwable =>
            throw new SQLException(s"Error executing query after stale-plan retry: ${sql.query} (params: ${sql.args.mkString(" | ")})", retried)
        }
      case t: Throwable => throw failed(new SQLException(s"Error executing query: ${sql.query} (params: ${sql.args.mkString(" | ")})", t))
    }
  }

  def executeUpdate(rendered: SQLQuery): Int = {
    val sql = dialectQuery(rendered)
    try {
      state.closePendingResults()
      state.withPreparedStatement(sql.query) { ps =>
        try {
          sql.populate(ps, this)
          state.markDirty()
          ps.executeUpdate()
        } finally {
          state.returnPreparedStatement(sql.query, ps)
        }
      }
    } catch {
      case t: Throwable => throw failed(new SQLException(s"Error executing update: ${sql.query} (params: ${sql.args.mkString(" | ")})", t))
    }
  }

  def queryTotal(sql: SQLQuery): Int = {
    state.closePendingResults()
    val results = resultsFor(sql)
    val rs = results.rs
    try {
      rs.next()
      rs.getInt(1)
    } finally {
      rs.close()
      results.release(state)
    }
  }

  def sql[V](query: String)
            (builder: SQLQuery => SQLQuery)
            (implicit rw: RW[V]): Task[SearchResults[Doc, Model, V]] = Task.defer {
    val sql = SQLQuery.parse(query)
    val updated = builder(sql)
    search[V](updated)
  }

  /**
   * Stream results for an arbitrary SQLQuery without forcing a Task-wrapped SearchResults.
   *
   * This is mainly used by the transaction-aware SQL DSL.
   */
  def sqlStream[V](sql: SQLQuery)(implicit rw: RW[V]): rapid.Stream[V] = {
    rapid.Stream.fromIterator[V](Task {
      val results = resultsFor(sql)
      state.register(results.rs)
      val iterator = genericIterator[V](results.rs)
      val ps = results.rs.getStatement.asInstanceOf[PreparedStatement]
      ActionIterator(iterator, onClose = () => state.returnPreparedStatement(results.sql, ps))
    })
  }

  // Row → V for arbitrary (non-Doc) result shapes: values come back typed for scalars, but complex
  // fields (List/Obj/Json) are STORED as JSON text — a Str column whose expected DefType (from V's RW
  // definition) is non-string is parsed back to JSON, so e.g. a List[String] column round-trips.
  private def genericIterator[V](rs: ResultSet)(implicit rw: RW[V]): Iterator[V] = new Iterator[V] {
    private lazy val fieldNames: List[String] = {
      val metaData = rs.getMetaData
      val count = metaData.getColumnCount
      (1 to count).toList.map { index =>
        metaData.getColumnName(index)
      }
    }
    private lazy val expected: Map[String, Definition] = rw.definition.defType match {
      case o: DefType.Obj => o.map
      case _ => Map.empty
    }
    private def jsonExpected(d: Definition): Boolean = d.defType match {
      case DefType.Opt(inner) => jsonExpected(inner)
      case _: DefType.Arr | _: DefType.Obj | DefType.Json | _: DefType.Poly => true
      case _ => false
    }

    override def hasNext: Boolean = rs.next()

    override def next(): V = {
      val fieldValues = fieldNames.map { name =>
        val obj = rs.getObject(name)
        val json = obj2Value(obj) match {
          case null => Null
          case s: String => str(s)
          case b: Boolean => bool(b)
          case i: Int => num(i)
          case l: Long => num(l)
          case f: Float => num(f)
          case d: Double => num(d)
          case bd: BigDecimal => num(bd)
          case v => throw new RuntimeException(s"Unsupported type: $v (${v.getClass.getName})")
        }
        json match {
          case Str(s, _) if expected.get(name).exists(jsonExpected) =>
            try JsonParser(s) catch { case _: Throwable => json }
          case _ => json
        }
      }
      val json = obj(fieldNames.zip(fieldValues): _*)
      json.as[V]
    }
  }

  def search[V](sql: SQLQuery)(implicit rw: RW[V]): Task[SearchResults[Doc, Model, V]] = Task {
    val results = resultsFor(sql)
    state.register(results.rs)
    val stream = rapid.Stream.fromIterator[V](Task {
      val iterator = genericIterator[V](results.rs)
      val ps = results.rs.getStatement.asInstanceOf[PreparedStatement]
      ActionIterator(iterator, onClose = () => state.returnPreparedStatement(results.sql, ps))
    })
    SearchResults(
      model = store.model,
      offset = 0,
      limit = None,
      total = None,
      streamWithScore = stream.map(v => v -> 0.0),
      facetResults = Map.empty,
      transaction = this
    )
  }

  private def execute[V](sql: SQLQuery,
                         offset: Int,
                         limit: Option[Int],
                         conversion: Conversion[Doc, V],
                         scoreColumn: Option[String] = None,
                         totalQuery: Option[SQLQuery] = None,
                         facetResults: Map[FacetField[Doc], FacetResult] = Map.empty): Task[SearchResults[Doc, Model, V]] = Task {
    // For drivers like DuckDB, ensure no pending results before new statements.
    state.closePendingResults()
    // Compute total first to avoid interfering with the main result set.
    val total = totalQuery.map { tq =>
      queryTotal(tq)
    }
    // Clear again before opening the main cursor.
    state.closePendingResults()
    val results = resultsFor(sql)
    val rs = results.rs
    state.register(rs)
    val stream = rapid.Stream.fromIterator[(V, Double)](Task {
      val iterator = scoreColumn match {
        case Some(col) =>
          new Iterator[(V, Double)] {
            override def hasNext: Boolean = rs.next()
            override def next(): (V, Double) = {
              val v = row2Value(rs, conversion)
              val score = try {
                rs.getDouble(col)
              } catch {
                case _: Throwable => 0.0
              }
              (v, score)
            }
          }
        case None =>
          rs2Iterator(rs, conversion).map(v => v -> 0.0)
      }
      val ps = rs.getStatement.asInstanceOf[PreparedStatement]
      ActionIterator(iterator, onClose = () => {
        Try(rs.close())
        state.returnPreparedStatement(results.sql, ps)
      })
    })
    SearchResults(
      model = store.model,
      offset = offset,
      limit = limit,
      total = total,
      streamWithScore = stream,
      facetResults = facetResults,
      transaction = this
    )
  }

  def toSQL[V](query: Query[Doc, Model, V]): SQLQueryBuilder[Doc, Model] = {
    var extraFields = List.empty[SQLPart]
    var bestMatch: Option[BestMatchPlan] = None
    val fields = query.conversion match {
      case Conversion.Value(field) => List(field)
      case Conversion.Doc() => store.fields
      case Conversion.Converted(_) => store.fields
      case Conversion.Materialized(fields) => fields
      case Conversion.DocAndIndexes() => if store.storeMode.isIndexes then {
        store.fields.filter(_.indexed)
      } else {
        store.fields
      }
      case Conversion.Json(fields) => fields
      case d: Conversion.Distance[Doc, _] =>
        extraFields = extraFields ::: extraFieldsForDistance(d)
        store.fields
      case _: Conversion.DocWithInnerHits[_, _] =>
        // SQL backends have no inner_hits / highlight primitive — load the full doc; the row
        // converter wraps it in an empty DocWithInnerHits below.
        store.fields
    }

    // Vector KNN: inject the per-row distance expression (bound to the query vector) as an extra
    // SELECT column so ORDER BY can reference it by alias (see sortByVectorDistance).
    query.sort.foreach {
      case s: Sort.ByVectorDistance[_] =>
        extraFields = extraFields ::: extraFieldsForVectorDistance(s.asInstanceOf[Sort.ByVectorDistance[Doc]])
      case _ => ()
    }

    val bestMatchDirectionOpt: Option[SortDirection] = query.sort.collectFirst {
      case Sort.BestMatch(direction) => direction
    }
    bestMatch = Option.when(bestMatchDirectionOpt.nonEmpty || query.scoreDocs)(bestMatchPlan(query.filter))
    def scoreSort(direction: SortDirection): SQLPart =
      SQLPart.Fragment(s"$scoreColumn ${if direction == SortDirection.Descending then "DESC" else "ASC"}")
    // Scores asked for and no order given: best first, as Lucene orders them.
    val defaultScoreSort = Option.when(query.scoreDocs && query.sort.isEmpty)(scoreSort(SortDirection.Descending)).toList

    val baseFieldParts: List[SQLPart] = if bestMatch.exists(_.joinFromSuffix.nonEmpty) then {
      // When joining auxiliary tables (e.g., FTS), disambiguate base-table columns and keep stable column labels.
      fields.map { f =>
        val q = SqlIdent.quote(f.name)
        SQLPart.Fragment(s"${store.fqn}.$q AS $q")
      }
    } else {
      fields.map(f => fieldPart(f))
    }

    SQLQueryBuilder(
      store = store,
      state = state,
      fields = baseFieldParts ::: extraFields ::: bestMatch.toList.map(p => SQLQuery(List(p.score, SQLPart.Fragment(s" AS $scoreColumn")))),
      filters = query.filter.map(filter2Part).toList ::: bestMatch.toList.map(_.matchFilter),
      group = Nil,
      having = Nil,
      sort = defaultScoreSort ::: query.sort.flatMap {
        case Sort.BestMatch(direction) => List(scoreSort(direction))
        case Sort.ByField(index, direction) =>
          val dir = if direction == SortDirection.Descending then "DESC" else "ASC"
          List(SQLPart.Fragment(s"${SqlIdent.quote(index.name)} $dir"))
        case Sort.ByDistance(field, _, direction) => List(sortByDistance(field, direction))
        case Sort.ByVectorDistance(field, _, _, direction) => List(sortByVectorDistance(field, direction))
        case _ => Nil
      },
      limit = query.limit.orElse(query.pageSize),
      offset = query.offset,
      fromSuffix = bestMatch.toList.flatMap(_.joinFromSuffix)
    )
  }

  private def doSearchDirect[V](query: Query[Doc, Model, V]): Task[SearchResults[Doc, Model, V]] = Task.defer {
    val b = toSQL[V](query)
    val facetResults = if query.facets.nonEmpty then {
      computeFacets(b, query.facets)
    } else {
      Task.pure(Map.empty[FacetField[Doc], FacetResult])
    }
    facetResults.flatMap { fr =>
      val scoreCol = if query.scoreDocs || query.sort.exists(_.isInstanceOf[Sort.BestMatch]) then {
        Some("__score")
      } else {
        None
      }
      execute[V](b.query, b.offset, b.limit, query.conversion, scoreCol, if query.countTotal then Some(b.totalQuery) else None, fr)
    }
  }

  override def doSearch[V](query: Query[Doc, Model, V]): Task[SearchResults[Doc, Model, V]] = {
    if NestedQuerySupport.containsNested(query.filter) then {
      doSearchWithNestedFallback(query)
    } else {
      doSearchDirect(query)
    }
  }

  /**
   * Streams the query from one statement, so its rows are those of one snapshot: the statement applies the query's
   * offset and limit, and the driver fetches its rows `FetchSize` at a time (PostgreSQL through a portal, inside the
   * transaction). A nested filter streams its broad query the same way and keeps the documents that match.
   */
  override def streamScored[V](query: Query[Doc, Model, V]): rapid.Stream[(V, Double)] = {
    val single = query.copy(pageSize = None, countTotal = false, facets = Nil)
    if NestedQuerySupport.containsNested(query.filter) then {
      val matches = nestedMatches(single).drop(single.offset)
      single.limit.fold(matches)(matches.take).map {
        case (doc, score) => convertDoc(doc, single.conversion) -> score
      }
    } else {
      rapid.Stream.force(doSearchDirect(single).map(_.streamWithScore))
    }
  }

  /** The documents matching a nested filter, in the query's order: its broad query, from one statement, filtered here. */
  private def nestedMatches[V](query: Query[Doc, Model, V]): rapid.Stream[(Doc, Double)] = rapid.Stream.force(Task.defer {
    NestedQuerySupport.validateFallbackCompatible(query.filter)
    val broadQuery = Query[Doc, Model, Doc](this, Conversion.Doc()).copy(
      filter = NestedQuerySupport.stripNested(query.filter),
      sort = query.sort,
      offset = 0,
      limit = None,
      pageSize = None,
      countTotal = false,
      scoreDocs = query.scoreDocs || query.sort.exists(_.isInstanceOf[Sort.BestMatch]) || query.minDocScore.nonEmpty,
      minDocScore = query.minDocScore,
      facets = Nil,
      optimize = query.optimize
    )
    doSearchDirect(broadQuery).map(_.streamWithScore.filter {
      case (doc, _) => query.filter.forall(f => NestedQuerySupport.eval(f, store.model, doc))
    })
  })

  private def doSearchWithNestedFallback[V](query: Query[Doc, Model, V]): Task[SearchResults[Doc, Model, V]] = {
    val includeFacets = query.facets.nonEmpty
    if query.limit.isEmpty && query.pageSize.isEmpty && !query.countTotal && !includeFacets then {
      Task.error(new UnsupportedOperationException(
        s"SQL nested fallback requires limit or pageSize to keep memory bounded for store '${store.name}'."
      ))
    } else {
      val requestedLimit = query.limit.orElse(query.pageSize).getOrElse(Int.MaxValue)
      val end = math.min(Int.MaxValue.toLong, query.offset.toLong + requestedLimit).toInt
      // Without a total or facets only the matches up to the page's end are read.
      val matches = if query.countTotal || includeFacets then nestedMatches(query) else nestedMatches(query).take(end)
      Task.defer {
        var matched = 0
        val collected = Vector.newBuilder[(V, Double)]
        val facetDocs = Vector.newBuilder[Doc]
        matches.foreach {
          case (doc, score) =>
            if includeFacets then facetDocs += doc
            if matched >= query.offset && matched < end then collected += (convertDoc(doc, query.conversion) -> score)
            matched += 1
        }.count.map { _ =>
          SearchResults(
            model = store.model,
            offset = query.offset,
            limit = query.limit,
            total = if query.countTotal then Some(matched) else None,
            streamWithScore = rapid.Stream.emits(collected.result()),
            facetResults =
              if includeFacets then FacetComputation.fromDocs(facetDocs.result(), query.facets, store.model)
              else Map.empty[FacetField[Doc], FacetResult],
            transaction = this
          )
        }
      }
    }
  }

  override def distinct[F](query: Query[Doc, Model, _],
                           field: Field[Doc, F],
                           pageSize: Int): rapid.Stream[F] = {
    if pageSize <= 0 then {
      rapid.Stream.empty
    } else if NestedQuerySupport.containsNested(query.filter) then {
      // SQL DISTINCT translation bypasses nested fallback. For nested filters, evaluate using
      // nested fallback search and distinct values in-process.
      rapid.Stream.force {
        val resolveExistsChild = !store.supportsNativeExistsChild
        FilterPlanner.resolve(query.filter, store.model, resolveExistsChild = resolveExistsChild).flatMap { resolved =>
          val optimizedFilter = if query.optimize then resolved.map(QueryOptimizer.optimize) else resolved
          val docsQ: Query[Doc, Model, Doc] = Query(this, Conversion.Doc()).copy(
            filter = optimizedFilter,
            sort = Nil,
            offset = 0,
            limit = None,
            pageSize = Some(math.max(1000, pageSize)),
            countTotal = false,
            scoreDocs = false,
            minDocScore = None,
            facets = Nil,
            optimize = false
          )
          doSearchWithNestedFallback(docsQ).flatMap(_.stream.toList).map { docs =>
            val seen = scala.collection.mutable.LinkedHashSet.empty[F]
            val state = new IndexingState
            docs.foreach { doc =>
              val value = field.get(doc, field, state)
              value match {
                case None => // skip missing/null option values
                case _ => seen += value
              }
            }
            rapid.Stream.emits(seen.toList)
          }
        }
      }
    } else {
      // Streaming DISTINCT with paging.
      //
      // Notes:
      // - This is exact.
      // - Missing/null values are excluded (matches OpenSearch composite agg semantics).
      // - We intentionally ignore Sort / offset / limit from the incoming query; distinct has its own paging.
      rapid.Stream.force {
        val resolveExistsChild = !store.supportsNativeExistsChild
        FilterPlanner.resolve(query.filter, store.model, resolveExistsChild = resolveExistsChild).map { resolved =>
          val optimizedFilter = if query.optimize then resolved.map(QueryOptimizer.optimize) else resolved

          // Build a base query so we can reuse existing SQL filter translation.
          val baseQ: Query[Doc, Model, F] = Query(this, Conversion.Value(field))
            .copy(
              filter = optimizedFilter,
              sort = Nil,
              offset = 0,
              limit = None,
              pageSize = None,
              countTotal = false,
              scoreDocs = false,
              minDocScore = None,
              facets = Nil,
              optimize = false // already applied above
            )

          rapid.Stream(
            Task.defer {
              val lock = new AnyRef

              var offset: Int = 0
              var emittedThisPage: Int = 0
              var currentPull: rapid.Pull[F] = rapid.Pull.fromList(Nil)
              var currentPullInitialized: Boolean = false
              var done: Boolean = false

              def closeCurrentPull(): Unit = {
                try currentPull.close.handleError(_ => Task.unit).sync()
                catch { case _: Throwable => () }
              }

              def nextPageStream(): rapid.Stream[F] = {
                val qPage = baseQ.copy(offset = offset, limit = Some(pageSize))
                val b0 = toSQL(qPage)

                // Replace SELECT list with DISTINCT(field) and add NOT NULL constraint.
                val q = SqlIdent.quote(field.name)
                val distinctField = SQLPart.Fragment(s"DISTINCT $q AS $q")
                val notNull = SQLPart.Fragment(s"$q IS NOT NULL")

                val b = b0.copy(
                  fields = List(distinctField),
                  filters = b0.filters ::: List(notNull),
                  // Stable paging order.
                  sort = List(SQLPart.Fragment(s"$q ASC")),
                  limit = Some(pageSize),
                  offset = offset
                )

                rapid.Stream.fromIterator(Task {
                  val results = resultsFor(b.query)
                  val rs = results.rs
                  val it = rs2Iterator(rs, Conversion.Value(field))
                  ActionIterator(it, onClose = () => {
                    Try(rs.close())
                    results.release(state)
                  })
                })
              }

              def fetchNextPull(): Unit = {
                closeCurrentPull()
                emittedThisPage = 0
                val stream = nextPageStream()
                currentPull = rapid.Stream.task(stream).sync()
                currentPullInitialized = true
              }

              val pullTask: Task[rapid.Step[F]] = Task {
                lock.synchronized {
                  @annotation.tailrec
                  def loop(): rapid.Step[F] = {
                    if done then {
                      rapid.Step.Stop
                    } else {
                      if !currentPullInitialized then {
                        fetchNextPull()
                      }

                      currentPull.pull.sync() match {
                        case e @ rapid.Step.Emit(_) =>
                          emittedThisPage += 1
                          e
                        case rapid.Step.Skip =>
                          loop()
                        case rapid.Step.Concat(inner) =>
                          currentPull = inner
                          loop()
                        case rapid.Step.Stop =>
                          // Page drained.
                          closeCurrentPull()
                          if emittedThisPage < pageSize then {
                            done = true
                            rapid.Step.Stop
                          } else {
                            offset += pageSize
                            currentPullInitialized = false
                            loop()
                          }
                      }
                    }
                  }
                  loop()
                }
              }

              val closeTask: Task[Unit] = Task {
                lock.synchronized {
                  done = true
                  closeCurrentPull()
                }
              }

              Task.pure(rapid.Pull(pullTask, closeTask))
            }
          )
        }
      }
    }
  }

  /**
   * Generic (portable) facet implementation for SQL stores.
   *
   * Notes:
   * - This computes facets by scanning matching rows and parsing the stored facet JSON.
   * - This matches Lucene semantics used by AbstractFacetSpec (including "$ROOT$" handling for hierarchical facets).
   * - Performance is acceptable for test/small datasets; for large datasets we should add backend-specific GROUP BY / JSON explode.
   */
  private def computeFacets(base: SQLQueryBuilder[Doc, Model],
                            facetQueries: List[FacetQuery[Doc]]): Task[Map[FacetField[Doc], FacetResult]] = Task {
    val facetFields: List[FacetField[Doc]] = facetQueries.map(_.field).distinct
    if facetFields.isEmpty then {
      Map.empty[FacetField[Doc], FacetResult]
    } else {
      // Build a "no paging" query that only selects the facet columns.
      val facetSelect = base.copy(
        fields = facetFields.map(ff => SQLPart.Fragment(SqlIdent.quote(ff.name))),
        // IMPORTANT:
        // Lucene tie-breaks facet values (when counts are equal) by taxonomy ord, which corresponds closely to
        // "first seen while indexing". For SQL we approximate this by using the database's natural scan order.
        //
        // Do NOT force an ORDER BY here (like _id ASC) because ids aren't guaranteed to reflect insertion order
        // (e.g. random UUIDs), and that breaks AbstractFacetSpec expectations.
        sort = Nil,
        limit = None,
        offset = 0
      )
      val results = resultsFor(facetSelect.query)
      val rs = results.rs
      try {
        // Per facet field, count child labels (including "$ROOT$").
        val countsByField = mutable.HashMap.empty[FacetField[Doc], mutable.HashMap[String, Int]]
        facetFields.foreach { ff =>
          countsByField.put(ff, mutable.HashMap.empty[String, Int])
        }

        def bump(ff: FacetField[Doc], key: String): Unit = {
          val map = countsByField(ff)
          map.updateWith(key) {
            case Some(v) => Some(v + 1)
            case None => Some(1)
          }
        }

        // Precompute path per field from facetQueries (last one wins, matching SearchResults map semantics).
        val queryByField: Map[FacetField[Doc], FacetQuery[Doc]] =
          facetQueries.foldLeft(Map.empty[FacetField[Doc], FacetQuery[Doc]]) {
            case (m, fq) => m.updated(fq.field, fq)
          }

        while rs.next() do {
          facetFields.foreach { ff =>
            val fq = queryByField(ff)
            val jsonStr = rs.getString(ff.name)
            val values: List[FacetValue] = Option(jsonStr) match {
              case None => Nil
              case Some(s) if s.isEmpty => Nil
              case Some(s) =>
                // stored as JSON (List[FacetValue])
                JsonParser(s).as[List[FacetValue]]
            }

            // A missing facet list is treated as "$ROOT$" for hierarchical facets at the requested path.
            if values.isEmpty then {
              if ff.hierarchical && fq.path.isEmpty then bump(ff, "$ROOT$")
            } else {
              values.foreach { fv =>
                val path = fv.path
                if ff.hierarchical then {
                  if path.startsWith(fq.path) then {
                    val child = if path.length == fq.path.length then "$ROOT$" else path(fq.path.length)
                    bump(ff, child)
                  }
                } else {
                  val child = path.headOption.getOrElse("$ROOT$")
                  bump(ff, child)
                }
              }
            }
          }
        }

        // Materialize results
        queryByField.map { case (ff, fq) =>
          val counts = countsByField(ff).toMap
          val childrenLimit = fq.childrenLimit.getOrElse(Int.MaxValue)
          val sorted = counts.iterator
            .filter(_._1 != "$ROOT$")
            .toList
            // Deterministic ordering across backends:
            // - count desc
            // - value asc
            .sortBy { case (value, count) => (-count, value) }
          val top = sorted.take(childrenLimit).map { case (value, count) => FacetResultValue(value, count) }
          val totalCount = top.map(_.count).sum
          val childCount = counts.keySet.size
          ff -> FacetResult(top, childCount = childCount, totalCount = totalCount)
        }
      } finally {
        Try(rs.close())
        results.release(state)
      }
    }
  }

  override def doUpdate[V](query: Query[Doc, Model, V], updates: List[FieldAndValue[Doc, _]]): Task[Int] = Task {
    val b = toSQL[V](query).copy(
      limit = query.limit     // Fix arbitrary limits for normal queries
    )
    val q = b.updateQuery(updates)
    executeUpdate(q)
  }

  override def doDelete[V](query: Query[Doc, Model, V]): Task[Int] = Task {
    val b = toSQL[V](query).copy(
      limit = query.limit     // Fix arbitrary limits for normal queries
    )
    val q = b.deleteQuery
    executeUpdate(q)
  }

  override def aggregate(query: AggregateQuery[Doc, Model]): rapid.Stream[MaterializedAggregate[Doc, Model]] = {
    val b = aggregate2SQLQuery(query)
    val results = resultsFor(b.query)
    val rs = results.rs
    state.register(rs)

    def createStream[R](f: ResultSet => R): rapid.Stream[R] = rapid.Stream.fromIterator(Task {
      val iterator = new Iterator[R] {
        private var checkedNext = false
        private var nextValue = false

        override def hasNext: Boolean = {
          if !checkedNext then {
            nextValue = rs.next()
            checkedNext = true
          }
          nextValue
        }

        override def next(): R = {
          if !checkedNext then {
            rs.next()
          }
          checkedNext = false
          f(rs)
        }
      }
      iterator
    })

    createStream[MaterializedAggregate[Doc, Model]] { rs =>
      val json = obj(query.functions.map { f =>
        val o = rs.getObject(f.name)
        val json = if f.`type` == AggregateType.Concat then {
          arr(o.toString.split(";;").toList.map(s => toJson(s, f.rw)): _*)
        } else if f.`type` == AggregateType.ConcatDistinct then {
          arr(o.toString.split(",").toList.map(s => toJson(s, f.rw)): _*)
        } else {
          toJson(o, f.tRW)
        }
        f.name -> json
      }: _*)
      MaterializedAggregate[Doc, Model](json, store.model)
    }
  }

  private def aggregate2SQLQuery(query: AggregateQuery[Doc, Model]): SQLQueryBuilder[Doc, Model] = {
    val fields = query.functions.map { f =>
      val fieldName = aggExpr(f.`type`, SqlIdent.quote(f.field.name))
      SQLPart.Fragment(s"$fieldName AS ${SqlIdent.quote(f.name)}")
    }
    val filters = query.query.filter.map(filter2Part).toList
    val group = query.functions.filter(_.`type` == AggregateType.Group).map(_.name).distinct
      .map(s => SQLPart.Fragment(SqlIdent.quote(s)))
    val having = query.filter.map(af2Part).toList
    val sort = (query.sort ::: query.query.sort).map {
      case Sort.ByField(field, direction) =>
        val dir = if direction == SortDirection.Descending then "DESC" else "ASC"
        SQLPart.Fragment(s"${SqlIdent.quote(field.name)} $dir")
      case (AggregateFunction(name, _, _, _), direction: SortDirection) =>
        val dir = if direction == SortDirection.Descending then "DESC" else "ASC"
        SQLPart.Fragment(s"${SqlIdent.quote(name)} $dir")
      case t => throw new UnsupportedOperationException(s"Unsupported sort: $t")
    }
    SQLQueryBuilder(
      store = store,
      state = state,
      fields = fields,
      filters = filters,
      group = group,
      having = having,
      sort = sort,
      limit = query.query.limit.orElse(query.query.pageSize),
      offset = query.query.offset
    )
  }

  override def aggregateCount(query: AggregateQuery[Doc, Model]): Task[Int] = Task {
    val b = aggregate2SQLQuery(query)
    queryTotal(b.totalQuery)
  }

  override def truncate: Task[Int] = Task {
    state.closePendingResults()
    val connection = state.openConnection()
    val ps = connection.prepareStatement(s"DELETE FROM ${store.fqn}")
    try {
      ps.executeUpdate()
    } finally {
      ps.close()
    }
  }

  // The `*Part` helpers below take `name` as **already-rendered SQL** (a quoted column
  // identifier or a function call like `LOWER("table"."col")`). Callers that have a raw
  // column name should route through [[SqlIdent.quote]] before invoking these.

  protected def regexpPart(name: String, expression: String): SQLPart = SQLQuery(List(
    SQLPart.Fragment(s"$name REGEXP "), SQLPart.Arg(expression.json)
  ))

  protected def likePart(name: String, pattern: String): SQLPart =
    SQLPart(s"$name LIKE ?", pattern.json)

  protected def notLikePart(name: String, pattern: String): SQLPart =
    SQLPart(s"$name NOT LIKE ?", pattern.json)

  private def af2Part(f: AggregateFilter[Doc]): SQLPart = f match {
    case f: AggregateFilter.Equals[Doc, _] =>
      val q = SqlIdent.quote(f.name)
      SQLQuery(List(SQLPart.Fragment(s"$q = "), SQLPart.Arg(f.field.rw.read(f.value))))
    case f: AggregateFilter.NotEquals[Doc, _] =>
      val q = SqlIdent.quote(f.name)
      SQLQuery(List(SQLPart.Fragment(s"$q != "), SQLPart.Arg(f.field.rw.read(f.value))))
    case f: AggregateFilter.Regex[Doc, _] => regexpPart(SqlIdent.quote(f.name), f.expression)
    case f: AggregateFilter.In[Doc, _] =>
      SQLQuery(
        SQLPart.Fragment(s"${SqlIdent.quote(f.name)} IN (") ::
          f.values.toList.map[SQLPart](v => SQLPart.Arg(f.field.rw.read(v))).intersperse(SQLPart.Fragment(", ")) :::
          List(SQLPart.Fragment(")"))
      )
    case f: AggregateFilter.Combined[Doc] =>
      val parts = f.filters.map(f => af2Part(f))
      SQLQuery(parts.intersperse(SQLPart.Fragment(" AND ")))
    case f: AggregateFilter.RangeLong[Doc] =>
      val q = SqlIdent.quote(f.name)
      (f.from, f.to) match {
        case (Some(from), Some(to)) => SQLPart(s"$q BETWEEN ? AND ?", from.json, to.json)
        case (None, Some(to)) => SQLPart(s"$q <= ?", to.json)
        case (Some(from), None) => SQLPart(s"$q >= ?", from.json)
        case _ => throw new UnsupportedOperationException(s"Invalid: $f")
      }
    case f: AggregateFilter.RangeDouble[_] =>
      val q = SqlIdent.quote(f.name)
      (f.from, f.to) match {
        case (Some(from), Some(to)) => SQLPart(s"$q BETWEEN ? AND ?", from.json, to.json)
        case (None, Some(to)) => SQLPart(s"$q <= ?", to.json)
        case (Some(from), None) => SQLPart(s"$q >= ?", from.json)
        case _ => throw new UnsupportedOperationException(s"Invalid: $f")
      }
    case AggregateFilter.StartsWith(name, _, query) => SQLPart(s"${SqlIdent.quote(name)} LIKE ?", s"$query%".json)
    case AggregateFilter.EndsWith(name, _, query) => SQLPart(s"${SqlIdent.quote(name)} LIKE ?", s"%$query".json)
    case AggregateFilter.Contains(name, _, query) => SQLPart(s"${SqlIdent.quote(name)} LIKE ?", s"%$query%".json)
    case AggregateFilter.Exact(name, _, query) => SQLPart(s"${SqlIdent.quote(name)} LIKE ?", query.json)
    case f: AggregateFilter.Distance[_] => throw new UnsupportedOperationException("Distance not supported in SQL!")
  }

  /** Copies each value a retired column holds on the rows `ids` into the store's retired archive
    * ([[SQLStore.retiredArchive]]): run just before a batch of upserts of those rows clears the retired columns. */
  private def archiveRetired(ids: List[String]): Unit = {
    val retired = store.retiredColumns
    if retired.nonEmpty && ids.nonEmpty then {
      val connection = state.openConnection()
      val idColumn = SqlIdent.quote(store.model._id.name)
      val columns = retired.map(SqlIdent.quote)
      val held = ids.distinct.grouped(500).flatMap { chunk =>
        val sql = s"SELECT $idColumn, ${columns.mkString(", ")} FROM ${store.fqn} WHERE $idColumn IN (${chunk.map(_ => "?").mkString(", ")})" +
          s" AND (${columns.map(c => s"$c IS NOT NULL").mkString(" OR ")})"
        val ps = connection.prepareStatement(sql)
        try {
          chunk.zipWithIndex.foreach((id, index) => ps.setString(index + 1, id))
          val rs = ps.executeQuery()
          try {
            val values = List.newBuilder[(String, String, Json)]
            while rs.next() do {
              val id = rs.getString(1)
              retired.zipWithIndex.foreach { (column, index) =>
                Option(rs.getObject(index + 2)).foreach(v => values += ((id, column, retiredValue(v))))
              }
            }
            values.result()
          } finally rs.close()
        } finally ps.close()
      }.toList
      if held.nonEmpty then store.archiveRetired(held, connection)
    }
  }

  /** Each row as stored: its declared fields, and each of the store's retired columns ([[SQLStore.retiredColumns]]) that
    * holds a value on it, read as JSON. */
  private def storedRows(rs: ResultSet): Iterator[Json] = {
    val retired = store.retiredColumns
    val declared = Conversion.Json[Doc](store.fields)
    new Iterator[Json] {
      override def hasNext: Boolean = rs.next()
      override def next(): Json = {
        val row = row2Value(rs, declared)
        if retired.isEmpty then row
        else {
          val kept = retired.flatMap(c => Option(rs.getObject(c)).map(v => c -> retiredValue(v)))
          if kept.isEmpty then row else Obj(row.asObj.value ++ kept)
        }
      }
    }
  }

  private def retiredValue(value: Any): Json = try toJson(value, fabric.rw.valueRW) catch {
    case _: RuntimeException => str(value.toString)
  }

  private def rs2Iterator[V](rs: ResultSet, conversion: Conversion[Doc, V]): Iterator[V] = new Iterator[V] {
    override def hasNext: Boolean = rs.next()
    override def next(): V = row2Value(rs, conversion)
  }

  private def row2Value[V](rs: ResultSet, conversion: Conversion[Doc, V]): V = {
    lazy val record = recordFields(rs)
    def jsonFromFields(fields: List[Field[Doc, _]]): Json =
      obj(fields.map(f => f.name -> toJson(rs.getObject(f.name), f.rw, record.get(f.name))): _*)

    conversion match {
      case Conversion.Value(field) => toJson(rs.getObject(field.name), field.rw, record.get(field.name)).as[V](field.rw)
      case Conversion.Doc() => getDoc(rs).asInstanceOf[V]
      case Conversion.Converted(c) => c(getDoc(rs))
      case Conversion.Materialized(fields) =>
        val json = jsonFromFields(fields)
        MaterializedIndex[Doc, Model](json, store.model).asInstanceOf[V]
      case Conversion.DocAndIndexes() =>
        val json = jsonFromFields(store.fields.filter(_.indexed))
        val doc = getDoc(rs)
        MaterializedAndDoc[Doc, Model](json, store.model, doc).asInstanceOf[V]
      case Conversion.Json(fields) =>
        jsonFromFields(fields).asInstanceOf[V]
      case Conversion.Distance(field, _, _, _) =>
        val fieldName = s"${field.name}Distance"
        val distances = JsonParser(rs.getString(fieldName)).as[List[Double]].map(d => Distance(d))
        val doc = getDoc(rs)
        DistanceAndDoc(doc, distances).asInstanceOf[V]
      case _: Conversion.DocWithInnerHits[_, _] =>
        // SQL has no inner_hits / highlight primitive — return the doc with empty payloads.
        val doc = getDoc(rs)
        lightdb.query.DocWithInnerHits[Doc, Model](doc = doc).asInstanceOf[V]
    }
  }

  /**
   * A column registered for a field the model does not declare is typed as JSON, and a `String`
   * value is written to it as its text, so text that parses as JSON is not told apart from stored
   * JSON by the column. The record's own definition is: for a polymorphic root, the subtype the
   * row's `type` discriminator names. This maps each of the record's fields to its definition for
   * this row, or is empty when the row carries no discriminator a polymorphic root can resolve.
   */
  private def recordFields(rs: ResultSet): Map[String, Definition] =
    if store.recordFieldsByType.isEmpty then store.recordFields
    else {
      val typeName = try Option(rs.getString("type")) catch { case _: SQLException => None }
      typeName.flatMap(store.recordFieldsByType.get).getOrElse(Map.empty)
    }

  protected def toJson(value: Any, rw: RW[_]): Json = toJson(value, rw, None)

  protected def toJson(value: Any, rw: RW[_], recordField: Option[Definition]): Json = obj2Value(value) match {
    case null => Null
    case s: String if isStringField(rw) || recordField.exists(d => isStringDefinition(d.defType)) => str(s)
    case s: String if !SQLStoreTransaction.mayBeJson(s) => str(s)
    case s: String => try {
      JsonParser(s) match {
        // A parsed object/array is unambiguously stored JSON — return it
        // directly. The byte-exact round-trip check below must NOT gate these:
        // serialization normalization (e.g. fabric renders 1E-7 as 1.0E-7) makes
        // `Compact(parsed) == s` a false negative that would demote a
        // legitimately-stored object/array to a raw String.
        case o: Obj => o
        case a: Arr => a
        // Scalar that merely *looks* like JSON: keep the round-trip check to
        // distinguish genuine JSON from a raw string value.
        case parsed if JsonFormatter.Compact(parsed) == s => parsed
        case _ => str(s)
      }
    } catch {
      case _: Throwable => str(s)
    }
    case b: Boolean => bool(b)
    case i: Int => num(i)
    case l: Long => num(l)
    case f: Float => num(f.toDouble)
    case d: Double => num(d)
    case bd: BigDecimal => num(bd)
    case b: Byte => num(b)
    case v => throw new RuntimeException(s"Unsupported type: $v (${v.getClass.getName})")
  }

  private def isStringField(rw: RW[_]): Boolean = isStringDefinition(rw.definition.defType)

  private def isStringDefinition(dt: DefType): Boolean = dt match {
    case DefType.Str => true
    case DefType.Opt(inner) => isStringDefinition(inner.defType)
    case _ => false
  }

  protected def obj2Value(obj: Any): Any = obj match {
    case null => null
    case s: String => s
    case b: java.lang.Boolean => b.booleanValue()
    case i: java.lang.Integer => i.intValue()
    case l: java.lang.Long => l.longValue()
    case f: java.lang.Float => f.doubleValue()
    case d: java.lang.Double => d.doubleValue()
    case bi: java.math.BigInteger => BigDecimal(bi)
    case bd: java.math.BigDecimal => BigDecimal(bd)
    case b: java.lang.Byte => b.byteValue()
    case _ => throw new RuntimeException(s"Unsupported object: $obj (${obj.getClass.getName})")
  }

  private def getDoc(rs: ResultSet): Doc = store.model match {
    case _ if store.storeMode.isIndexes =>
      val id = Id[Doc](rs.getString("_id"))
      parent.get(id).sync()
    case c: SQLConversion[Doc] => c.convertFromSQL(rs)
    case c: JsonConversion[Doc] =>
      val record = recordFields(rs)
      val values = store.fields.map { field =>
        try {
          // Tokenized fields are STORED as a plain String in the base table; tokenization is a
          // query-time concern handled by the search side (e.g. SQLite's FTS5 virtual table).
          // Read the column verbatim so the value round-trips back into the case class's
          // `String` field — the previous "split on space → Arr" path broke fabric decode for
          // any caller that hit `get(_id)` / `stream` against a Tokenized field.
          val json = toJson(rs.getObject(field.name), field.rw, record.get(field.name))
          field.name -> json
        } catch {
          case t: Throwable =>
            val columnNames = getColumnNames(rs).mkString(", ")
            throw new RuntimeException(s"Unable to get ${store.fqn}.${field.name} from [$columnNames]", t)
        }
      }
      c.convertFromJson(obj(values: _*))
    case _ =>
      val map = store.fields.map { field =>
        field.name -> obj2Value(rs.getObject(field.name))
      }.toMap
      store.model.map2Doc(map)
  }

  private def getColumnNames(rs: ResultSet): List[String] = {
    val meta = rs.getMetaData
    val count = meta.getColumnCount
    (1 to count).toList.map(index => meta.getColumnName(index))
  }

  protected[sql] def filterToSQLPart(f: Filter[Doc]): SQLPart = filter2Part(f)

  // Keep the original helper for existing SQL translation logic.
  private def filter2Part(f: Filter[Doc]): SQLPart = filter2PartOn(f, store)

  private def filter2PartOn[C <: Document[C]](f: Filter[C], targetStore: SQLStore[C, _ <: DocumentModel[C]]): SQLPart = {
    val fields = f.fields(targetStore.model)
    f match {
      case _: Filter.MatchNone[C] => SQLPart.Fragment("1=0")
      case _: Filter.ExistsChild[_] =>
        throw new UnsupportedOperationException("ExistsChild should have been resolved before SQL translation")
      case f: Filter.Nested[C] =>
        throw new UnsupportedOperationException(
          s"Nested filter translation is not supported for direct SQL parts (path='${f.path}'). " +
            s"Execute through query.search so nested fallback/native planning can apply."
        )
      case f: Filter.DrillDownFacetFilter[C] =>
        // Facets are stored as JSON (List[FacetValue]) in a single column.
        // We implement drill-down by matching the "path" JSON substring.
        // - showOnlyThisLevel: require exact path array match (no deeper segments)
        // - otherwise: prefix match
        val q = SqlIdent.quote(f.fieldName)
        val pathJson = JsonFormatter.Compact(f.path.json)
        if f.showOnlyThisLevel then {
          likePart(q, s"%\"path\":$pathJson%")
        } else if f.path.isEmpty then {
          // Drill down to "any value in this dimension" - best effort
          likePart(q, s"%\"path\":%")
        } else {
          // Prefix match: drop trailing ']' to avoid matching only exact
          val prefix = pathJson.stripSuffix("]")
          likePart(q, s"%\"path\":$prefix%")
        }
      // Tokenized fields: equality is interpreted as matching all whitespace-separated tokens (AND semantics)
      case f: Filter.Equals[C, _] if f.value != null && f.value != None && f.field(targetStore.model).isTokenized =>
        f.getJson(targetStore.model) match {
          case Str(s, _) =>
            tokenizedEqualsPart(f.fieldName, s)
          case _ => throw new UnsupportedOperationException(s"Unsupported tokenized equality value for ${f.fieldName}")
        }
      case f: Filter.Equals[C, _] if f.field(targetStore.model).isArr =>
        val q = SqlIdent.quote(f.fieldName)
        val values = f.getJson(targetStore.model).asVector
        arrayContainsAllParts(f.fieldName, values.toList).getOrElse {
          val parts = values.toList.map { json =>
            val jsonString = JsonFormatter.Compact(json)
            likePart(q, s"%$jsonString%")
          }
          SQLQuery(parts.intersperse(SQLPart.Fragment(" AND ")))
        }
      case f: Filter.Equals[C, _] if f.value == null | f.value == None => SQLPart(s"${SqlIdent.quote(f.fieldName)} IS NULL")
      case f: Filter.Equals[C, _] => SQLPart(s"${SqlIdent.quote(f.fieldName)} = ?", f.field(targetStore.model).rw.read(f.value))
      // Tokenized fields: not equals is interpreted as NOT(all tokens present)
      case f: Filter.NotEquals[C, _] if f.value != null && f.value != None && f.field(targetStore.model).isTokenized =>
        f.getJson(targetStore.model) match {
          case Str(s, _) =>
            tokenizedNotEqualsPart(f.fieldName, s)
          case _ => throw new UnsupportedOperationException(s"Unsupported tokenized inequality value for ${f.fieldName}")
        }
      case f: Filter.NotEquals[C, _] if f.field(targetStore.model).isArr =>
        val q = SqlIdent.quote(f.fieldName)
        val values = f.getJson(targetStore.model).asVector
        arrayNotContainsAllParts(f.fieldName, values.toList).getOrElse {
          val parts = values.toList.map { json =>
            val jsonString = JsonFormatter.Compact(json)
            notLikePart(q, s"%$jsonString%")
          }
          SQLQuery(parts.intersperse(SQLPart.Fragment(" AND ")))
        }
      case f: Filter.NotEquals[C, _] if f.value == null | f.value == None => SQLPart(s"${SqlIdent.quote(f.fieldName)} IS NOT NULL")
      case f: Filter.NotEquals[C, _] => SQLPart(s"${SqlIdent.quote(f.fieldName)} != ?", f.field(targetStore.model).rw.read(f.value))
      case f: Filter.Regex[C, _] => regexpPart(SqlIdent.quote(f.fieldName), f.expression)
      // TODO: Support fieldName = ANY (?::text[])
      case f: Filter.In[C, _] => SQLPart(s"${SqlIdent.quote(f.fieldName)} IN (${f.values.map(_ => "?").mkString(", ")})", f.values.toList.map(v => f.field(targetStore.model).rw.read(v)): _*)
      case f: Filter.RangeLong[C] =>
        val q = SqlIdent.quote(f.fieldName)
        (f.from, f.to) match {
          case (Some(from), Some(to)) => SQLPart(s"$q BETWEEN ? AND ?", from.json, to.json)
          case (None, Some(to)) => SQLPart(s"$q <= ?", to.json)
          case (Some(from), None) => SQLPart(s"$q >= ?", from.json)
          case _ => throw new UnsupportedOperationException(s"Invalid: $f")
        }
      case f: Filter.RangeDouble[C] =>
        val q = SqlIdent.quote(f.fieldName)
        (f.from, f.to) match {
          case (Some(from), Some(to)) => SQLPart(s"$q BETWEEN ? AND ?", from.json, to.json)
          case (None, Some(to)) => SQLPart(s"$q <= ?", to.json)
          case (Some(from), None) => SQLPart(s"$q >= ?", from.json)
          case _ => throw new UnsupportedOperationException(s"Invalid: $f")
        }
      case Filter.StartsWith(fieldName, query) if fields.head.isArr => likePart(SqlIdent.quote(fieldName), s"%\"$query%")
      case Filter.StartsWith(fieldName, query) => likePart(SqlIdent.quote(fieldName), s"$query%")
      case Filter.EndsWith(fieldName, query) if fields.head.isArr => likePart(SqlIdent.quote(fieldName), s"%$query\"%")
      case Filter.EndsWith(fieldName, query) => likePart(SqlIdent.quote(fieldName), s"%$query")
      case Filter.Contains(fieldName, query) => likePart(SqlIdent.quote(fieldName), s"%$query%")
      case Filter.Exact(fieldName, query) if fields.head.isArr => likePart(SqlIdent.quote(fieldName), s"%\"$query\"%")
      // Tokenized fields: Exact is token containment (a term query), not whole-string equality
      case Filter.Exact(fieldName, query) if fields.head.isTokenized => tokenizedExactPart(fieldName, query)
      case Filter.Exact(fieldName, query) => likePart(SqlIdent.quote(fieldName), s"$query")
      case f: Filter.Distance[C] =>
        if targetStore eq store then {
          distanceFilter(f.asInstanceOf[Filter.Distance[Doc]])
        } else {
          throw new UnsupportedOperationException("Distance filtering not supported on related child store")
        }
      case f: Filter.SpatialContains[C] =>
        if targetStore eq store then {
          spatialContainsFilter(f.asInstanceOf[Filter.SpatialContains[Doc]])
        } else {
          throw new UnsupportedOperationException("SpatialContains filtering not supported on related child store")
        }
      case f: Filter.SpatialIntersects[C] =>
        if targetStore eq store then {
          spatialIntersectsFilter(f.asInstanceOf[Filter.SpatialIntersects[Doc]])
        } else {
          throw new UnsupportedOperationException("SpatialIntersects filtering not supported on related child store")
        }
      case f: Filter.Multi[C] =>
        // As Lucene matches: `Must` and `Filter` clauses are required, `MustNot` excluded, and at least `minShould` of the `Should`
        // clauses must match (none when it is 0). A boost changes the score only (see bestMatchPlan).
        val shoulds = f.filters.collect { case fc if fc.condition == Condition.Should => filter2PartOn(fc.filter, targetStore) }
        val shouldParts =
          if shoulds.isEmpty || f.minShould <= 0 then Nil
          else if f.minShould == 1 then
            List(SQLQuery(SQLPart.Fragment("(") :: shoulds.intersperse(SQLPart.Fragment(" OR ")) ::: List(SQLPart.Fragment(")"))))
          else {
            val matched = shoulds.map(p => SQLQuery(List(SQLPart.Fragment("(CASE WHEN "), p, SQLPart.Fragment(" THEN 1 ELSE 0 END)"))))
            List(SQLQuery(SQLPart.Fragment("((") :: matched.intersperse(SQLPart.Fragment(" + ")) ::: List(SQLPart.Fragment(s") >= ${f.minShould})"))))
          }
        val parts: List[SQLPart] = f.filters.flatMap { fc =>
          fc.condition match {
            case Condition.Must | Condition.Filter => List(filter2PartOn(fc.filter, targetStore))
            case Condition.MustNot =>
              val p = filter2PartOn(fc.filter, targetStore)
              // Create a proper SQLQuery for NOT conditions to avoid flattening issues
              List(SQLQuery(List(SQLPart.Fragment("NOT("), p, SQLPart.Fragment(")"))))
            case Condition.Should => Nil
          }
        }
        // Filter out any empty or invalid parts before creating the SQL
        val validParts = (parts ::: shouldParts).filter {
          case SQLPart.Fragment("") => false
          case _ => true
        }
        if validParts.isEmpty then {
          SQLPart.Fragment("1=1") // Always true condition as fallback
        } else {
          SQLQuery(validParts.intersperse(SQLPart.Fragment(" AND ")))
        }
    }
  }

  private def convertDoc[V](doc: Doc, conversion: Conversion[Doc, V]): V = conversion match {
    case Conversion.Doc() =>
      doc.asInstanceOf[V]
    case Conversion.Value(field) =>
      field.get(doc, field, new IndexingState).asInstanceOf[V]
    case Conversion.Converted(c) =>
      c(doc)
    case Conversion.Materialized(fields) =>
      val state = new IndexingState
      val json = obj(fields.map(f => f.name -> f.getJson(doc, state)): _*)
      lightdb.materialized.MaterializedIndex[Doc, Model](json, store.model).asInstanceOf[V]
    case Conversion.DocAndIndexes() =>
      val state = new IndexingState
      val json = obj(store.fields.filter(_.indexed).map(f => f.name -> f.getJson(doc, state)): _*)
      lightdb.materialized.MaterializedAndDoc[Doc, Model](json, store.model, doc).asInstanceOf[V]
    case Conversion.Json(fields) =>
      val state = new IndexingState
      obj(fields.map(f => f.name -> f.getJson(doc, state)): _*).asInstanceOf[V]
    case Conversion.Distance(field, from, _, _) =>
      val state = new IndexingState
      val distance = field.get(doc, field, state).map(g => lightdb.spatial.Spatial.distance(from, g))
      DistanceAndDoc(doc, distance).asInstanceOf[V]
    case _: Conversion.DocWithInnerHits[_, _] =>
      lightdb.query.DocWithInnerHits[Doc, Model](doc = doc).asInstanceOf[V]
  }

  private def rewriteFilterFieldsForNestedPath[C <: Document[C]](path: String, filter: Filter[C]): Filter[C] = {
    val prefix = s"$path."
    def qualify(fieldName: String): String =
      if fieldName.startsWith(prefix) then fieldName else s"$prefix$fieldName"

    filter match {
      case f: Filter.Equals[C, _] => f.copy(fieldName = qualify(f.fieldName))
      case f: Filter.NotEquals[C, _] => f.copy(fieldName = qualify(f.fieldName))
      case f: Filter.Regex[C, _] => f.copy(fieldName = qualify(f.fieldName))
      case f: Filter.In[C, _] => f.copy(fieldName = qualify(f.fieldName))
      case f: Filter.RangeLong[C] => f.copy(fieldName = qualify(f.fieldName))
      case f: Filter.RangeDouble[C] => f.copy(fieldName = qualify(f.fieldName))
      case f: Filter.StartsWith[C, _] => f.copy(fieldName = qualify(f.fieldName))
      case f: Filter.EndsWith[C, _] => f.copy(fieldName = qualify(f.fieldName))
      case f: Filter.Contains[C, _] => f.copy(fieldName = qualify(f.fieldName))
      case f: Filter.Exact[C, _] => f.copy(fieldName = qualify(f.fieldName))
      case f: Filter.Distance[C] => f.copy(fieldName = qualify(f.fieldName))
      case f: Filter.SpatialContains[C] => f.copy(fieldName = qualify(f.fieldName))
      case f: Filter.SpatialIntersects[C] => f.copy(fieldName = qualify(f.fieldName))
      case f: Filter.DrillDownFacetFilter[C] => f.copy(fieldName = qualify(f.fieldName))
      case f: Filter.Multi[C] =>
        f.copy(filters = f.filters.map(clause => clause.copy(filter = rewriteFilterFieldsForNestedPath(path, clause.filter))))
      case f: Filter.Nested[C] =>
        val nestedPath = if f.path.startsWith(prefix) then f.path else s"$prefix${f.path}"
        f.copy(path = nestedPath, filter = rewriteFilterFieldsForNestedPath(nestedPath, f.filter))
      case other =>
        other
    }
  }

  private def executeQuery(sql: String): ResultSet = {
    val connection = state.openConnection()
    val s = connection.createStatement()
    state.register(s)
    s.executeQuery(sql)
  }

  protected def sortByDistance[G <: Geo](field: Field[_, List[G]], direction: SortDirection): SQLPart = {
    val dir = if direction == SortDirection.Descending then "DESC" else "ASC"
    // Distance pseudo-columns are emitted as bare identifiers in the SELECT list (see
    // dialect-specific extraFieldsForDistance / GEO_DISTANCE_*); quote consistently here.
    SQLPart.Fragment(s"${SqlIdent.quote(s"${field.name}Distance")} $dir")
  }

  protected def fieldPart[V](field: Field[Doc, V]): SQLPart = SQLPart.Fragment(SqlIdent.quote(field.name))

  protected def concatPrefix: String = "GROUP_CONCAT"

  /**
   * SQL expression for an aggregate function over the given (already-quoted) column. Dialects
   * override to adjust syntax — e.g. MySQL needs `GROUP_CONCAT(... SEPARATOR x)` and an explicit
   * double cast for `AVG` precision. `Concat`/`ConcatDistinct` use the `;;` / `,,` separators the
   * result parser splits on (see `aggregate`).
   */
  protected def aggExpr(`type`: AggregateType, column: String): String = `type` match {
    case AggregateType.Max => s"MAX($column)"
    case AggregateType.Min => s"MIN($column)"
    case AggregateType.Avg => s"AVG($column)"
    case AggregateType.Sum => s"SUM($column)"
    case AggregateType.Count => s"COUNT($column)"
    case AggregateType.CountDistinct => s"COUNT(DISTINCT $column)"
    case AggregateType.Concat => s"$concatPrefix($column, ';;')"
    case AggregateType.ConcatDistinct => s"$concatPrefix(DISTINCT $column)"
    case AggregateType.Group => column
  }

  protected def distanceFilter(f: Filter.Distance[Doc]): SQLPart =
    throw new UnsupportedOperationException("Distance filtering not supported in SQL!")

  protected def spatialContainsFilter(f: Filter.SpatialContains[Doc]): SQLPart =
    throw new UnsupportedOperationException("SpatialContains filtering not supported in SQL!")

  protected def spatialIntersectsFilter(f: Filter.SpatialIntersects[Doc]): SQLPart =
    throw new UnsupportedOperationException("SpatialIntersects filtering not supported in SQL!")

  protected def extraFieldsForDistance(conversion: Conversion.Distance[Doc, _]): List[SQLPart] =
    throw new UnsupportedOperationException("Distance conversions not supported")

  /**
   * ORDER BY part for a vector KNN sort. Orders by the distance pseudo-column emitted by
   * [[extraFieldsForVectorDistance]] (referenced by its alias), so dialects only need to override the
   * latter. Ascending = nearest first.
   */
  protected def sortByVectorDistance(field: Field[_, List[Double]], direction: SortDirection): SQLPart = {
    val dir = if direction == SortDirection.Descending then "DESC" else "ASC"
    SQLPart.Fragment(s"${SqlIdent.quote(s"${field.name}VectorDistance")} $dir")
  }

  /**
   * Extra SELECT field(s) computing the per-row vector distance for a KNN sort, bound to the query
   * vector and aliased `${field.name}VectorDistance`. Only meaningful on backends with native vector
   * support (e.g. PostgreSQL + pgvector); the default rejects vector sorts.
   */
  protected def extraFieldsForVectorDistance(sort: Sort.ByVectorDistance[Doc]): List[SQLPart] =
    throw new UnsupportedOperationException("Vector distance sort not supported in this SQL backend")
}

object SQLStoreTransaction {
  var LogQueries: Boolean = false
  var FetchSize: Int = 1_000

  /** Whether `s` could be JSON a column stores, by how it begins and ends: most text is told from it without a parse. A scalar
    * counts only as JSON writes it. */
  private[lightdb] def mayBeJson(s: String): Boolean = {
    val from = s.indexWhere(!_.isWhitespace)
    if from < 0 then false
    else {
      val last = s.charAt(s.lastIndexWhere(!_.isWhitespace))
      s.charAt(from) match {
        case '{' => last == '}'
        case '[' => last == ']'
        case '"' => last == '"' && s.length > 1
        case c if c == '-' || c.isDigit => s.forall(ch => ch.isDigit || ch == '-' || ch == '+' || ch == '.' || ch == 'e' || ch == 'E')
        case _ => s == "true" || s == "false" || s == "null"
      }
    }
  }

  /** PostgreSQL's SQLSTATE for `cached plan must not change result type`. */
  private val StalePlanSQLState = "0A000"

  /**
   * Whether this failure is a server-side prepared statement whose cached plan was invalidated by
   * DDL, anywhere in the cause chain.
   *
   * Matched on SQLSTATE rather than message text so it still holds against a server running with a
   * localized `lc_messages`. Depth-bounded because a self-referencing cause would otherwise spin.
   */
  private[sql] def isStalePlan(t: Throwable): Boolean = {
    var current = t
    var found = false
    var depth = 0
    while (!found && current != null && depth < 16) {
      found = current match {
        case e: SQLException => e.getSQLState == StalePlanSQLState
        case _ => false
      }
      current = current.getCause
      depth += 1
    }
    found
  }

  /**
   * SQLState class `23` is "integrity constraint violation" per ANSI SQL — covers PK/UNIQUE
   * violations across SQLite (23000), H2 (23505), DuckDB (23000/23505), PostgreSQL (23505), etc.
   * `BatchUpdateException` chains the underlying cause, so check the chained `getNextException`
   * too.
   */
  private[sql] def isUniqueViolation(e: SQLException): Boolean = {
    def matches(ex: SQLException): Boolean =
      ex.isInstanceOf[java.sql.SQLIntegrityConstraintViolationException] ||
        Option(ex.getSQLState).exists(_.startsWith("23"))

    var cur: SQLException = e
    while (cur != null) {
      if (matches(cur)) return true
      cur = cur match {
        case r: RecordWriteException => r.getCause match {
          case s: SQLException => s
          case _ => null
        }
        case b: java.sql.BatchUpdateException => b.getNextException
        case other => other.getNextException
      }
    }
    false
  }

  /**
   * Best-effort: when a batch insert fails with a unique-violation, take the record a
   * [[RecordWriteException]] names, else walk the JDBC update counts (Statement.EXECUTE_FAILED = -3)
   * to identify the offending row's _id. Falls back to the first doc in the batch when the driver
   * doesn't report row-level statuses.
   */
  private[sql] def failedInsertId[Doc <: Document[Doc]](e: SQLException, docs: List[Doc]): Id[Doc] = {
    val named = e match {
      case r: RecordWriteException => r.id.flatMap(id => docs.find(_._id.value == id))
      case _ => None
    }
    val counts: Option[Array[Int]] = e match {
      case r: RecordWriteException => r.getCause match {
        case b: java.sql.BatchUpdateException => Option(b.getUpdateCounts)
        case _ => None
      }
      case b: java.sql.BatchUpdateException => Option(b.getUpdateCounts)
      case _ => None
    }
    val idx = counts.flatMap { arr =>
      val i = arr.indexWhere(_ == java.sql.Statement.EXECUTE_FAILED)
      if (i >= 0 && i < docs.length) Some(i) else None
    }
    named.map(_._id).getOrElse(docs(idx.getOrElse(0))._id)
  }
}