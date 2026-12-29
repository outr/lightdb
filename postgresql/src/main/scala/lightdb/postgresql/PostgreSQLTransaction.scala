package lightdb.postgresql

import fabric.*
import fabric.rw.*
import fabric.io.JsonFormatter
import lightdb.{ListExtras, Sort, SortDirection}
import lightdb.doc.{Document, DocumentModel}
import lightdb.field.Field
import lightdb.filter.Filter
import lightdb.spatial.Geo
import lightdb.sql.query.{SQLPart, SQLQuery}
import lightdb.sql.{SQLState, SQLStoreTransaction, SqlIdent, TextWords}
import lightdb.store.Conversion
import lightdb.transaction.Transaction
import lightdb.vector.VectorMetric

import java.sql.PreparedStatement

case class PostgreSQLTransaction[Doc <: Document[Doc], Model <: DocumentModel[Doc]](
  store: PostgreSQLStore[Doc, Model],
  state: SQLState[Doc, Model],
  parent: Option[Transaction[Doc, Model]],
  writeHandlerFactory: Transaction[Doc, Model] => lightdb.transaction.WriteHandler[Doc, Model]
) extends SQLStoreTransaction[Doc, Model] {
  override lazy val writeHandler: lightdb.transaction.WriteHandler[Doc, Model] = writeHandlerFactory(this)

  override protected def regexpPart(name: String, expression: String): SQLPart =
    SQLPart(s"$name ~ ?", expression.json)

  override protected def concatPrefix: String = "STRING_AGG"

  override protected def likePart(name: String, pattern: String): SQLPart =
    SQLPart(s"$name ILIKE ?", pattern.json)

  override protected def notLikePart(name: String, pattern: String): SQLPart =
    SQLPart(s"$name NOT ILIKE ?", pattern.json)

  // [[:alnum:]] follows the database's character classification: under a UTF-8 locale it is every letter and digit, as
  // TextWords.Separator has it; under the C locale only the ASCII ones are.
  override protected def wordsText(column: String): Option[String] =
    Some(s"(' ' || regexp_replace(lower(COALESCE($column, '')), '[^[:alnum:]_]+', '  ', 'g') || ' ')")

  // The ILIKE on the longest word comes first: the tokenized field's trigram index answers it, and only the rows it keeps have
  // their word form computed.
  override protected def textMatchPart(column: String, words: List[String]): SQLPart =
    if words.isEmpty then super.textMatchPart(column, words)
    else SQLQuery(List(
      SQLPart(s"($column ILIKE ? AND ", TextWords.containsLike(words.maxBy(_.length)).json),
      super.textMatchPart(column, words),
      SQLPart.Fragment(")")
    ))

  // OFFSET 0 keeps the planner from inlining the word form into each place it is read.
  override protected def materializedSuffix: String = " OFFSET 0"

  override protected def wordsJoin(fieldNames: List[String]): Option[SQLPart] = Option.when(fieldNames.nonEmpty) {
    val forms = fieldNames.map(f => s"${wordsText(s"${store.fqn}.${SqlIdent.quote(f)}").get} AS ${formColumn(f)}")
    SQLPart.Fragment(s" CROSS JOIN LATERAL (SELECT ${forms.mkString(", ")}$materializedSuffix) AS ${SqlIdent.quote("__bm")}")
  }

  // A term's weight needs no exact count: past PostgreSQLTransaction.StatisticsRows, by the planner's estimate of the table's size,
  // the statistics are those of a sample about that large, the same rows each time.
  override protected def statisticsSource(): String = {
    val results = resultsFor(SQLQuery(List(SQLPart("SELECT reltuples FROM pg_class WHERE oid = to_regclass(?)", store.fqn.json))))
    val rows = try {
      if results.rs.next() then results.rs.getDouble(1) else 0.0
    } finally {
      results.rs.close()
      results.release(state)
    }
    val wanted = PostgreSQLTransaction.StatisticsRows.toDouble
    if rows <= wanted then store.fqn
    else s"${store.fqn} TABLESAMPLE BERNOULLI (${java.math.BigDecimal.valueOf(math.max(0.0001, 100.0 * wanted / rows)).toPlainString}) REPEATABLE (1)"
  }

  // Array membership of scalar values is jsonb containment of the compact-JSON text column, which the list's jsonb index answers
  // (PostgreSQLStore.additionalIndexSQL) and which matches a value exactly, as Lucene's term does. An object is not a scalar:
  // containment would also match a larger object holding it, so a list of objects keeps the boundary patterns below.
  private def scalar(json: Json): Boolean = json match {
    case _: Str | _: NumInt | _: NumDec | _: Bool => true
    case _ => false
  }

  // A value is written into these as JSON text, which escapes a NUL, so it is cleaned first as the stored list was.
  private def containsPart(fieldName: String, values: List[Json]): SQLPart =
    SQLPart(
      s"${PostgreSQLStore.jsonb(SqlIdent.quote(fieldName))} @> ?::jsonb",
      JsonFormatter.Compact(PostgreSQLText.clean(Arr(values.toVector))).json
    )

  // An element is bounded by `[`/`,` on the left and `,`/`]` on the right, so anchoring on those boundaries gives exact matches
  // (no `42` matching `420`) while remaining LIKE-based, so the pg_trgm GIN index applies.
  private def arrayBoundaryPatterns(json: Json): List[String] = {
    val v = JsonFormatter.Compact(PostgreSQLText.clean(json))
    List(s"%[$v,%", s"%,$v,%", s"%,$v]%", s"%[$v]%")
  }

  override protected def arrayContainsAllParts(fieldName: String, values: List[Json]): Option[SQLPart] =
    if (values.isEmpty) None
    else if (values.forall(scalar)) Some(containsPart(fieldName, values))
    else Some {
      val q = SqlIdent.quote(fieldName)
      val (clauses, args) = values.map { json =>
        val patterns = arrayBoundaryPatterns(json)
        (s"(${patterns.map(_ => s"$q ILIKE ?").mkString(" OR ")})", patterns.map(_.json))
      }.unzip
      SQLPart(clauses.mkString(" AND "), args.flatten*)
    }

  // None of the values: each one's containment negated.
  override protected def arrayNotContainsAllParts(fieldName: String, values: List[Json]): Option[SQLPart] =
    if (values.isEmpty) None
    else if (values.forall(scalar)) Some(SQLQuery(values.map[SQLPart] { v =>
      SQLQuery(List(SQLPart.Fragment("NOT ("), containsPart(fieldName, List(v)), SQLPart.Fragment(")")))
    }.intersperse(SQLPart.Fragment(" AND "))))
    else Some {
      val q = SqlIdent.quote(fieldName)
      val (clauses, args) = values.map { json =>
        val patterns = arrayBoundaryPatterns(json)
        (s"(${patterns.map(_ => s"$q NOT ILIKE ?").mkString(" AND ")})", patterns.map(_.json))
      }.unzip
      SQLPart(clauses.mkString(" AND "), args.flatten*)
    }

  // Every value this store binds passes here, written or filtered by, so each string in it is made one PostgreSQL can hold
  // (PostgreSQLText): a filter's value is cleaned as the stored value was, and still finds it.
  override def populate(ps: PreparedStatement, arg: Json, index: Int): Unit = PostgreSQLText.clean(arg) match {
    case Bool(b, _) => ps.setBoolean(index + 1, b)
    case cleaned => super.populate(ps, cleaned, index)
  }

  // pgvector columns surface through JDBC as a PGobject whose text value is the vector literal
  // (e.g. "[1,2,3]"). Unwrap it to the String so the generic row→doc path parses it back into a List.
  override protected def obj2Value(obj: Any): Any = obj match {
    case pg: org.postgresql.util.PGobject => pg.getValue
    case _ => super.obj2Value(obj)
  }

  // KNN distance pseudo-column, bound to the query vector and ordered by alias (see sortByVectorDistance).
  override protected def extraFieldsForVectorDistance(sort: Sort.ByVectorDistance[Doc]): List[SQLPart] = {
    val col = SqlIdent.quote(sort.field.name)
    val alias = SqlIdent.quote(s"${sort.field.name}VectorDistance")
    val op = sort.metric match {
      case VectorMetric.Cosine => "<=>"
      case VectorMetric.Euclidean => "<->"
      case VectorMetric.DotProduct => "<#>"
    }
    List(SQLPart(s"$col $op ?::vector AS $alias", sort.vector.json))
  }

  // Spatial distance/relations via PostGIS (functions created in PostgreSQLStore.initConnection when
  // a Geo field is present). The geo column holds the GeoJSON (a single geometry or an array); the
  // `?` bind is the query geometry's GeoJSON.
  override protected def extraFieldsForDistance(d: Conversion.Distance[Doc, _]): List[SQLPart] = {
    val col = SqlIdent.quote(d.field.name)
    val aliasJson = SqlIdent.quote(s"${d.field.name}Distance")
    val aliasMin = SqlIdent.quote(s"${d.field.name}DistanceMin")
    List(
      SQLPart(s"public.ldb_geo_distance_json($col, ?) AS $aliasJson", d.from.json),
      SQLPart(s"public.ldb_geo_distance_min($col, ?) AS $aliasMin", d.from.json)
    )
  }

  override protected def distanceFilter(f: Filter.Distance[Doc]): SQLPart =
    SQLPart(s"public.ldb_geo_distance_min(${SqlIdent.quote(f.fieldName)}, ?) <= ?", f.from.json, f.radius.valueInMeters.json)

  override protected def spatialContainsFilter(f: Filter.SpatialContains[Doc]): SQLPart =
    SQLPart(s"public.ldb_geo_spatial_contains(${SqlIdent.quote(f.fieldName)}, ?) = 1", f.geo.toJson)

  override protected def spatialIntersectsFilter(f: Filter.SpatialIntersects[Doc]): SQLPart =
    SQLPart(s"public.ldb_geo_spatial_intersects(${SqlIdent.quote(f.fieldName)}, ?) = 1", f.geo.toJson)

  // Order by the per-row minimum distance pseudo-column emitted by extraFieldsForDistance.
  override protected def sortByDistance[G <: Geo](field: Field[_, List[G]], direction: SortDirection): SQLPart = {
    val dir = if (direction == SortDirection.Descending) "DESC" else "ASC"
    SQLPart.Fragment(s"${SqlIdent.quote(s"${field.name}DistanceMin")} $dir")
  }
}
object PostgreSQLTransaction {
  /** The rows the statistics of a best-match ranking are read from at most, about: a larger table is sampled. */
  var StatisticsRows: Int = 5_000
}
