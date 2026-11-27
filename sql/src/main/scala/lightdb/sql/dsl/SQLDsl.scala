package lightdb.sql.dsl

import fabric.Json
import fabric.io.JsonFormatter
import lightdb.ListExtras
import lightdb.doc.{Document, DocumentModel}
import lightdb.field.Field
import lightdb.sql.{SQLStore, SqlIdent}
import lightdb.store.{Collection, Store}
import lightdb.sql.query.{SQLPart, SQLQuery}

/**
 * A minimal, structural SQL DSL that builds parameterized queries (via [[SQLPart.Arg]])
 * and renders to [[lightdb.sql.query.SQLQuery]].
 *
 * This is intended for ad-hoc SQL where building giant SQL strings is undesirable.
 * It is complementary to [[lightdb.sql.SQLQueryBuilder]], which is store/query-aware.
 */
object SQLDsl {
  // ----------------------------
  // Identifiers
  // ----------------------------
  sealed trait Ident {
    def value: String
  }

  object Ident {
    /**
     * Table reference. `name` is the raw (unquoted) table name, `schema` an optional raw
     * schema name. Both get ANSI-quoted at render time via [[SqlIdent]] so identifiers like
     * `order` or `user` don't collide with reserved words. `alias`, when present, is rendered
     * after a space (`"users" u`) and is the canonical [[ref]] used as a column qualifier.
     */
    final case class Table(name: String, schema: Option[String] = None, alias: Option[String] = None) extends Ident {
      override def value: String = {
        val tableRef = schema match {
          case Some(s) => SqlIdent.qualified(s, name)
          case None => SqlIdent.quote(name)
        }
        alias match {
          case Some(a) => s"$tableRef ${SqlIdent.quote(a)}"
          case None => tableRef
        }
      }
      def as(a: String): Table = copy(alias = Some(a))
      /** Raw qualifier used in column references — alias if set, else the unqualified name. */
      def ref: String = alias.getOrElse(name)
    }

    /**
     * Column reference. `name` and (optional) `qualifier` are raw, ANSI-quoted at render time.
     * `qualifier` is typically a [[Table.ref]] (alias or raw table name).
     */
    final case class Column(name: String, qualifier: Option[String] = None) extends Ident {
      override def value: String = qualifier match {
        case Some(q) => SqlIdent.qualified(q, name)
        case None => SqlIdent.quote(name)
      }
    }

    def table(name: String): Table = Table(name)
    def col(name: String): Column = Column(name)
    def col(qualifier: String, name: String): Column = Column(name = name, qualifier = Some(qualifier))
  }

  // ----------------------------
  // Expressions (WHERE / HAVING)
  // ----------------------------
  sealed trait Expr {
    def and(other: Expr): Expr = Expr.And(this, other)
    def or(other: Expr): Expr = Expr.Or(this, other)
    def not: Expr = Expr.Not(this)

    private[dsl] def render: SQLQuery
  }

  object Expr {
    final case class Raw(sql: String) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(SQLPart.Fragment(sql)))
    }

    /** SQL rendered elsewhere, with its arguments: a LightDB filter as SQLStoreTransaction.filterSQL renders it. */
    final case class Part(part: SQLPart) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(part))
    }

    sealed trait Term {
      def renderAsPart: SQLPart
    }

    object Term {
      final case class V(value: Value) extends Term {
        override def renderAsPart: SQLPart = value.render
      }
      final case class C(column: Ident.Column) extends Term {
        override def renderAsPart: SQLPart = SQLPart.Fragment(column.value)
      }
      def value(v: Value): Term = V(v)
      def col(c: Ident.Column): Term = C(c)
    }

    final case class Eq(left: Ident.Column, right: Term) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(
        SQLPart.Fragment(left.value),
        SQLPart.Fragment(" = "),
        right.renderAsPart
      ))
    }

    final case class Neq(left: Ident.Column, right: Term) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(
        SQLPart.Fragment(left.value),
        SQLPart.Fragment(" <> "),
        right.renderAsPart
      ))
    }

    final case class Lt(left: Ident.Column, right: Term) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(
        SQLPart.Fragment(left.value),
        SQLPart.Fragment(" < "),
        right.renderAsPart
      ))
    }

    final case class Lte(left: Ident.Column, right: Term) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(
        SQLPart.Fragment(left.value),
        SQLPart.Fragment(" <= "),
        right.renderAsPart
      ))
    }

    final case class Gt(left: Ident.Column, right: Term) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(
        SQLPart.Fragment(left.value),
        SQLPart.Fragment(" > "),
        right.renderAsPart
      ))
    }

    final case class Gte(left: Ident.Column, right: Term) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(
        SQLPart.Fragment(left.value),
        SQLPart.Fragment(" >= "),
        right.renderAsPart
      ))
    }

    /** A general comparison between two arbitrary values (function/cast results, columns, args). */
    final case class Compare(left: Value, op: String, right: Value) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(left.render, SQLPart.Fragment(s" $op "), right.render))
    }

    final case class Like(left: Ident.Column, pattern: Value) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(
        SQLPart.Fragment(left.value),
        SQLPart.Fragment(" LIKE "),
        pattern.render
      ))
    }

    /** PostgreSQL pg_trgm similarity, `col % ?`: the whole value is trigram-similar to the column (threshold
      * `pg_trgm.similarity_threshold`, 0.3 by default). Answered from a GIN or GiST trigram index on the column. */
    final case class TrigramSimilar(left: Ident.Column, value: Value) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(SQLPart.Fragment(left.value), SQLPart.Fragment(" % "), value.render))
    }

    /** PostgreSQL pg_trgm word similarity, `? <% col`: the value is trigram-similar to some run of words in the column
      * (threshold `pg_trgm.word_similarity_threshold`, 0.6 by default) - a typed fragment, misspelled, against a longer
      * title. Answered from a GIN or GiST trigram index on the column. */
    final case class TrigramWordSimilar(value: Value, right: Ident.Column) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(value.render, SQLPart.Fragment(" <% "), SQLPart.Fragment(right.value)))
    }

    final case class IsNull(col: Ident.Column) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(
        SQLPart.Fragment(col.value),
        SQLPart.Fragment(" IS NULL")
      ))
    }

    final case class IsNotNull(col: Ident.Column) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(
        SQLPart.Fragment(col.value),
        SQLPart.Fragment(" IS NOT NULL")
      ))
    }

    final case class In(col: Ident.Column, values: List[Value]) extends Expr {
      override private[dsl] def render: SQLQuery = {
        val rendered = values.map(_.render)
        val inner: List[SQLPart] =
          if rendered.isEmpty then List(SQLPart.Fragment("NULL"))
          else rendered.intersperse(SQLPart.Fragment(", "))

        SQLQuery(
          List(
            SQLPart.Fragment(col.value),
            SQLPart.Fragment(" IN (")
          ) ::: inner ::: List(SQLPart.Fragment(")"))
        )
      }
    }

    /** `[NOT] EXISTS (subquery)` — the subquery's WHERE may reference outer columns (correlated). */
    final case class Exists(select: Select, negate: Boolean = false) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(
        SQLPart.Fragment(if (negate) "NOT EXISTS (" else "EXISTS (") :: select.toSQLQuery :: List(SQLPart.Fragment(")"))
      )
    }

    /** `col [NOT] IN (subquery)` — renders the FULL subquery, so an ORDER BY + LIMIT (top-N
      * membership) is honored rather than silently dropped. */
    final case class InSubquery(col: Ident.Column, select: Select, negate: Boolean = false) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(
        SQLPart.Fragment(col.value) :: SQLPart.Fragment(if (negate) " NOT IN (" else " IN (") :: select.toSQLQuery :: List(SQLPart.Fragment(")"))
      )
    }

    /** `col IN (SELECT … UNION SELECT …)`.
      *
      * Distinct from [[InSubquery]] because OR-ing two membership tests as separate `IN` clauses
      * defeats the planner — it can no longer use a single hash semi-join and falls back to scanning.
      * Expressing the alternatives as ONE subquery keeps it a single semi-join, which is what the
      * shape actually means: membership in the union of two sets.
      */
    final case class InUnion(col: Ident.Column, union: Union, negate: Boolean = false) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(
        SQLPart.Fragment(col.value) :: SQLPart.Fragment(if (negate) " NOT IN (" else " IN (") :: union.toSQLQuery :: List(SQLPart.Fragment(")"))
      )
    }

    final case class And(left: Expr, right: Expr) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(
        SQLPart.Fragment("("),
        left.render,
        SQLPart.Fragment(" AND "),
        right.render,
        SQLPart.Fragment(")")
      ))
    }

    final case class Or(left: Expr, right: Expr) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(
        SQLPart.Fragment("("),
        left.render,
        SQLPart.Fragment(" OR "),
        right.render,
        SQLPart.Fragment(")")
      ))
    }

    final case class Not(expr: Expr) extends Expr {
      override private[dsl] def render: SQLQuery = SQLQuery(List(
        SQLPart.Fragment("NOT("),
        expr.render,
        SQLPart.Fragment(")")
      ))
    }
  }

  // ----------------------------
  // Values
  // ----------------------------
  sealed trait Value {
    private[dsl] def render: SQLPart
  }

  object Value {
    final case class Arg(value: Any) extends Value {
      override private[dsl] def render: SQLPart = SQLPart.Arg(SQLQuery.toJson(value))
    }

    final case class Raw(sql: String) extends Value {
      override private[dsl] def render: SQLPart = SQLPart.Fragment(sql)
    }

    /** SQL rendered elsewhere, with its arguments: a score as SQLStoreTransaction.scoreSQL renders it. */
    final case class Part(part: SQLPart) extends Value {
      override private[dsl] def render: SQLPart = part
    }

    /** A column referenced as a value (e.g. as a function argument or comparison operand). */
    final case class Col(column: Ident.Column) extends Value {
      override private[dsl] def render: SQLPart = SQLPart.Fragment(column.value)
    }

    /** A SQL function call: `name(arg1, arg2, ...)`. */
    final case class Func(name: String, args: List[Value]) extends Value {
      override private[dsl] def render: SQLPart =
        SQLQuery(SQLPart.Fragment(s"$name(") :: args.map(_.render).intersperse(SQLPart.Fragment(", ")) ::: List(SQLPart.Fragment(")")))
    }

    /** A cast: `CAST(value AS sqlType)`. */
    final case class Cast(value: Value, sqlType: String) extends Value {
      override private[dsl] def render: SQLPart =
        SQLQuery(List(SQLPart.Fragment("CAST("), value.render, SQLPart.Fragment(s" AS $sqlType)")))
    }

    /** A scalar subquery used as a value: `(SELECT ...)` — e.g. a correlated count in a projection. */
    final case class Subquery(select: Select) extends Value {
      override private[dsl] def render: SQLPart =
        SQLQuery(SQLPart.Fragment("(") :: select.toSQLQuery :: List(SQLPart.Fragment(")")))
    }

    /** The `*` wildcard, for `count(*)` and similar — keeps such expressions fragment-free. */
    case object Star extends Value {
      override private[dsl] def render: SQLPart = SQLPart.Fragment("*")
    }

    /** SQL `NULL` (wrap in [[Cast]] for a typed null, e.g. across a UNION). */
    case object Null extends Value {
      override private[dsl] def render: SQLPart = SQLPart.Fragment("NULL")
    }

    /** A SQL array literal: `ARRAY[a, b, …]` (each element parameterized). */
    final case class Arr(values: List[Value]) extends Value {
      override private[dsl] def render: SQLPart =
        SQLQuery(SQLPart.Fragment("ARRAY[") :: values.map(_.render).intersperse(SQLPart.Fragment(", ")) ::: List(SQLPart.Fragment("]")))
    }
  }

  // ----------------------------
  // SELECT query
  // ----------------------------
  /** Order by any [[Value]] — a column, or an expression like `random()` / `COALESCE(...)`. */
  final case class OrderBy(value: Value, direction: SortDirection)
  object OrderBy {
    def apply(col: Ident.Column, direction: SortDirection): OrderBy = OrderBy(Value.Col(col), direction)
  }

  sealed trait SortDirection { def sql: String }
  object SortDirection {
    case object Asc extends SortDirection { override val sql: String = "ASC" }
    case object Desc extends SortDirection { override val sql: String = "DESC" }
  }

  sealed trait JoinType { def sql: String }
  object JoinType {
    case object Inner extends JoinType { override val sql: String = "JOIN" }
    case object Left extends JoinType { override val sql: String = "LEFT JOIN" }
    case object Right extends JoinType { override val sql: String = "RIGHT JOIN" }
    case object Full extends JoinType { override val sql: String = "FULL JOIN" }
    case object Cross extends JoinType { override val sql: String = "CROSS JOIN" }
  }

  final case class Join(joinType: JoinType, table: Ident.Table, on: Option[Expr])

  sealed trait Projection {
    private[dsl] def render: SQLPart
  }
  object Projection {
    final case class Col(column: Ident.Column) extends Projection {
      override private[dsl] def render: SQLPart = SQLPart.Fragment(column.value)
    }
    final case class Aliased(value: Value, alias: String) extends Projection {
      override private[dsl] def render: SQLPart = SQLQuery(List(value.render, SQLPart.Fragment(s" AS ${SqlIdent.quote(alias)}")))
    }
    /** `*` or `qualifier.*` — project one side of a join without the other's columns colliding. */
    final case class Star(qualifier: Option[String]) extends Projection {
      override private[dsl] def render: SQLPart =
        SQLPart.Fragment(qualifier.map(q => s"${SqlIdent.quote(q)}.*").getOrElse("*"))
    }
  }

  final case class Select(
    projections: List[Projection] = Nil,
    from: Option[Ident.Table] = None,
    joins: List[Join] = Nil,
    where: Option[Expr] = None,
    groupBy: List[Ident.Column] = Nil,
    having: Option[Expr] = None,
    orderBy: List[OrderBy] = Nil,
    limit: Option[Int] = None,
    offset: Option[Int] = None
  ) {
    def select(cols: Projection*): Select = copy(projections = cols.toList)
    def from(table: Ident.Table): Select = copy(from = Some(table))
    def groupBy(cols: Ident.Column*): Select = copy(groupBy = cols.toList)
    def having(expr: Expr): Select = copy(having = Some(expr))

    /** Apply a builder transform, keeping the immutable flow (e.g. for conditional clauses). */
    def modify(f: Select => Select): Select = f(this)
    /** Apply `f` only when `condition`, else leave unchanged — clean conditional `WHERE`/joins. */
    def modifyIf(condition: Boolean)(f: Select => Select): Select = if (condition) f(this) else this
    /** Apply `f` with the value only when the option is defined — clean optional clauses. */
    def modifyWith[T](option: Option[T])(f: (Select, T) => Select): Select = option.fold(this)(f(this, _))

    def join(table: Ident.Table, on: Expr): Select =
      copy(joins = joins :+ Join(JoinType.Inner, table, Some(on)))
    def leftJoin(table: Ident.Table, on: Expr): Select =
      copy(joins = joins :+ Join(JoinType.Left, table, Some(on)))
    def rightJoin(table: Ident.Table, on: Expr): Select =
      copy(joins = joins :+ Join(JoinType.Right, table, Some(on)))
    def fullJoin(table: Ident.Table, on: Expr): Select =
      copy(joins = joins :+ Join(JoinType.Full, table, Some(on)))
    def crossJoin(table: Ident.Table): Select =
      copy(joins = joins :+ Join(JoinType.Cross, table, None))

    def where(expr: Expr): Select = copy(where = Some(expr))
    def andWhere(expr: Expr): Select = copy(where = Some(where.map(_.and(expr)).getOrElse(expr)))
    def orWhere(expr: Expr): Select = copy(where = Some(where.map(_.or(expr)).getOrElse(expr)))
    def orderBy(cols: OrderBy*): Select = copy(orderBy = cols.toList)
    def limit(n: Int): Select = copy(limit = Some(n))
    def offset(n: Int): Select = copy(offset = Some(n))

    private[dsl] def coreParts: List[SQLPart] = {
      val cols: List[SQLPart] =
        if projections.isEmpty then List(SQLPart.Fragment("*"))
        else projections.map(_.render).intersperse(SQLPart.Fragment(", "))

      val fromPart: List[SQLPart] = from match {
        case Some(t) => List(SQLPart.Fragment(" FROM "), SQLPart.Fragment(t.value))
        case None => throw new RuntimeException("SELECT requires FROM(...)")
      }

      val joinPart: List[SQLPart] = joins.flatMap { j =>
        val base: List[SQLPart] = List(
          SQLPart.Fragment(" "),
          SQLPart.Fragment(j.joinType.sql),
          SQLPart.Fragment(" "),
          SQLPart.Fragment(j.table.value)
        )
        j.on match {
          case Some(onExpr) =>
            base ::: List(SQLPart.Fragment(" ON "), onExpr.render)
          case None =>
            base
        }
      }

      val wherePart: List[SQLPart] = where match {
        case Some(w) => List(SQLPart.Fragment(" WHERE "), w.render)
        case None => Nil
      }

      val groupByPart: List[SQLPart] =
        if (groupBy.isEmpty) Nil
        else SQLPart.Fragment(" GROUP BY ") :: groupBy.map(c => SQLPart.Fragment(c.value): SQLPart).intersperse(SQLPart.Fragment(", "))

      val havingPart: List[SQLPart] = having match {
        case Some(h) => List(SQLPart.Fragment(" HAVING "), h.render)
        case None => Nil
      }

      List(SQLPart.Fragment("SELECT ")) ::: cols ::: fromPart ::: joinPart ::: wherePart ::: groupByPart ::: havingPart
    }

    def toSQLQuery: SQLQuery = SQLQuery(coreParts ::: renderOrderBy(orderBy) ::: renderLimit(limit) ::: renderOffset(offset))
  }

  final case class Union(selects: List[Select], all: Boolean = true,
                         orderBy: List[OrderBy] = Nil, limit: Option[Int] = None, offset: Option[Int] = None) {
    def orderBy(cols: OrderBy*): Union = copy(orderBy = cols.toList)
    def limit(n: Int): Union = copy(limit = Some(n))
    def offset(n: Int): Union = copy(offset = Some(n))

    def toSQLQuery: SQLQuery = {
      val sep = SQLPart.Fragment(if all then " UNION ALL " else " UNION ")
      // Each branch is wrapped as an aliased FROM-subquery rather than a bare parenthesized SELECT:
      // SQLite rejects `(SELECT … ORDER BY … LIMIT …) UNION …` outright, and PostgreSQL requires the
      // alias — `SELECT * FROM (…) uN` keeps per-branch ORDER BY/LIMIT portable across both.
      val bodies: List[SQLPart] = selects.zipWithIndex
        .map { case (s, i) =>
          SQLQuery(SQLPart.Fragment("SELECT * FROM (") ::
            (s.coreParts ::: renderOrderBy(s.orderBy) ::: renderLimit(s.limit) ::: renderOffset(s.offset)) :::
            List(SQLPart.Fragment(s") ${SqlIdent.quote(s"u$i")}")))
        }
        .intersperse(sep)
      SQLQuery(bodies ::: renderOrderBy(orderBy) ::: renderLimit(limit) ::: renderOffset(offset))
    }
  }

  // ----------------------------
  // Convenience constructors
  // ----------------------------
  given columnToProjection: Conversion[Ident.Column, Projection] = Projection.Col(_)

  def select(cols: Projection*): Select = Select(projections = cols.toList)

  def litAs(value: Any, alias: String): Projection = Projection.Aliased(Value.Arg(value), alias)
  def colAs(column: Ident.Column, alias: String): Projection = Projection.Aliased(Value.Col(column), alias)
  /** Project an arbitrary [[Value]] (function, cast, scalar subquery, …) under an alias. */
  def valueAs(value: Value, alias: String): Projection = Projection.Aliased(value, alias)

  def union(selects: Select*): Union = Union(selects.toList, all = false)
  def unionAll(selects: Select*): Union = Union(selects.toList, all = true)

  def star: Projection = Projection.Star(None)
  def star(qualifier: String): Projection = Projection.Star(Some(qualifier))

  def arrayContains(col: Ident.Column, value: Json): Expr = {
    val j = JsonFormatter.Compact(value)
    List(s"%[$j,%", s"%,$j,%", s"%,$j]%", s"%[$j]%").map(p => Expr.Like(col, Value.Arg(p))).reduce(_ or _)
  }

  private def renderOrderBy(orderBy: List[OrderBy]): List[SQLPart] =
    if orderBy.isEmpty then Nil
    else {
      val parts: List[SQLPart] = orderBy.map { ob =>
        SQLQuery(List(ob.value.render, SQLPart.Fragment(" "), SQLPart.Fragment(ob.direction.sql)))
      }
      SQLPart.Fragment(" ORDER BY ") :: parts.intersperse(SQLPart.Fragment(", "))
    }

  private def renderLimit(limit: Option[Int]): List[SQLPart] =
    limit.map(l => List(SQLPart.Fragment(" LIMIT "), SQLPart.Arg(SQLQuery.toJson(l)))).getOrElse(Nil)

  private def renderOffset(offset: Option[Int]): List[SQLPart] =
    offset.map(o => List(SQLPart.Fragment(" OFFSET "), SQLPart.Arg(SQLQuery.toJson(o)))).getOrElse(Nil)

  def table(name: String): Ident.Table = Ident.table(name)
  def table(store: Store[?, ?]): Ident.Table = store match {
    case sql: SQLStore[?, ?] =>
      val schema = if sql.supportsSchemas then Some(sql.lightDB.name) else None
      Ident.Table(name = sql.name, schema = schema)
    case other => Ident.Table(other.name)
  }
  def table(collection: Collection[?, ?]): Ident.Table = table(collection.asInstanceOf[Store[?, ?]])

  def col(name: String): Ident.Column = Ident.col(name)
  def col(qualifier: String, name: String): Ident.Column = Ident.col(qualifier, name)
  def col[Doc <: Document[Doc], V](field: Field[Doc, V]): Ident.Column = Ident.col(field.name)
  def col[Doc <: Document[Doc], V](qualifier: String, field: Field[Doc, V]): Ident.Column = Ident.col(qualifier, field.name)

  def arg(value: Any): Value = Value.Arg(value)
  def rawValue(sql: String): Value = Value.Raw(sql)
  def rawExpr(sql: String): Expr = Expr.Raw(sql)

  def partExpr(part: SQLPart): Expr = Expr.Part(part)

  def partValue(part: SQLPart): Value = Value.Part(part)

  /** A SQL function call value: `func("split_part", col.asValue, arg("/"), arg(2))`. */
  def func(name: String, args: Value*): Value = Value.Func(name, args.toList)
  /** A cast value: `cast(func(...), "INTEGER")` → `CAST(... AS INTEGER)`. */
  def cast(value: Value, sqlType: String): Value = Value.Cast(value, sqlType)
  /** A scalar subquery as a value (e.g. a correlated count in a SELECT projection). */
  def subValue(select: Select): Value = Value.Subquery(select)

  // Typed scalar/aggregate function helpers — keep computed columns (sort keys, semi-joins)
  // fragment-free and refactor-safe instead of hand-written SQL strings.
  /** `COALESCE(a, b, …)` — first non-null. */
  def coalesce(values: Value*): Value = Value.Func("COALESCE", values.toList)
  /** `GREATEST(a, b, …)`. */
  def greatest(values: Value*): Value = Value.Func("GREATEST", values.toList)
  /** `LEAST(a, b, …)`. */
  def least(values: Value*): Value = Value.Func("LEAST", values.toList)
  /** `MAX(col)` as a value (e.g. inside a scalar subquery). */
  def max(column: Ident.Column): Value = Value.Func("MAX", List(Value.Col(column)))
  /** `MIN(col)` as a value. */
  def min(column: Ident.Column): Value = Value.Func("MIN", List(Value.Col(column)))
  /** `count(*)` as a value. */
  def countStar: Value = Value.Func("count", List(Value.Star))
  /** A typed SQL `NULL`: `CAST(NULL AS sqlType)` — use to line up columns across a UNION. */
  def nullAs(sqlType: String): Value = Value.Cast(Value.Null, sqlType)
  /** A SQL array literal `ARRAY[…]` of parameterized values. */
  def arrayOf(values: Any*): Value = Value.Arr(values.toList.map(Value.Arg(_)))
  /** `array_position(array, element)` — 1-based index of `element` in `array` (NULL if absent). */
  def arrayPosition(array: Value, element: Value): Value = Value.Func("array_position", List(array, element))

  /** `EXISTS (subquery)` / `NOT EXISTS (subquery)` — correlate the subquery's WHERE to outer columns. */
  def exists(select: Select): Expr = Expr.Exists(select)
  def notExists(select: Select): Expr = Expr.Exists(select, negate = true)
  def count(alias: String): Projection = Projection.Aliased(countStar, alias)

  def asc(col: Ident.Column): OrderBy = OrderBy(col, SortDirection.Asc)
  def desc(col: Ident.Column): OrderBy = OrderBy(col, SortDirection.Desc)
  def asc(value: Value): OrderBy = OrderBy(value, SortDirection.Asc)
  def desc(value: Value): OrderBy = OrderBy(value, SortDirection.Desc)
  /** `random()` as a sort value: `orderBy(asc(random))` shuffles the result set server-side. */
  def random: Value = Value.Func("random", Nil)

  implicit final class TableOps(private val t: Ident.Table) extends AnyVal {
    /** Qualified column using this table's alias if present, otherwise its name. */
    def col[Doc <: Document[Doc], V](field: Field[Doc, V]): Ident.Column = Ident.col(t.ref, field.name)
    def col(name: String): Ident.Column = Ident.col(t.ref, name)
  }

  // Column ops
  implicit final class ColumnOps(private val c: Ident.Column) extends AnyVal {
    def ===(value: Any): Expr = Expr.Eq(c, Expr.Term.value(Value.Arg(value)))
    def ===(other: Ident.Column): Expr = Expr.Eq(c, Expr.Term.col(other))
    def =!=(value: Any): Expr = Expr.Neq(c, Expr.Term.value(Value.Arg(value)))
    def =!=(other: Ident.Column): Expr = Expr.Neq(c, Expr.Term.col(other))
    def <(value: Any): Expr = Expr.Lt(c, Expr.Term.value(Value.Arg(value)))
    def <(other: Ident.Column): Expr = Expr.Lt(c, Expr.Term.col(other))
    def <=(value: Any): Expr = Expr.Lte(c, Expr.Term.value(Value.Arg(value)))
    def <=(other: Ident.Column): Expr = Expr.Lte(c, Expr.Term.col(other))
    def >(value: Any): Expr = Expr.Gt(c, Expr.Term.value(Value.Arg(value)))
    def >(other: Ident.Column): Expr = Expr.Gt(c, Expr.Term.col(other))
    def >=(value: Any): Expr = Expr.Gte(c, Expr.Term.value(Value.Arg(value)))
    def >=(other: Ident.Column): Expr = Expr.Gte(c, Expr.Term.col(other))
    def like(pattern: Any): Expr = Expr.Like(c, Value.Arg(pattern))
    /** PostgreSQL only: trigram-similar to `value` as a whole (`col % ?`). */
    def similarTo(value: Any): Expr = Expr.TrigramSimilar(c, Value.Arg(value))
    /** PostgreSQL only: `value` is trigram-similar to some run of words in this column (`? <% col`), for fuzzy search. */
    def wordSimilarTo(value: Any): Expr = Expr.TrigramWordSimilar(Value.Arg(value), c)
    def isNull: Expr = Expr.IsNull(c)
    def isNotNull: Expr = Expr.IsNotNull(c)
    def in(values: Any*): Expr = Expr.In(c, values.toList.map(Value.Arg))
    def inSelect(select: Select): Expr = Expr.InSubquery(c, select)
    def notInSelect(select: Select): Expr = Expr.InSubquery(c, select, negate = true)
    def inUnion(union: Union): Expr = Expr.InUnion(c, union)
    def notInUnion(union: Union): Expr = Expr.InUnion(c, union, negate = true)
    /** This column as a [[Value]] (for use as a function argument or value comparison operand). */
    def asValue: Value = Value.Col(c)
  }

  // Value ops: compare arbitrary values (function/cast results, columns) to each other.
  implicit final class ValueOps(private val v: Value) extends AnyVal {
    def ===(other: Value): Expr = Expr.Compare(v, "=", other)
    def =!=(other: Value): Expr = Expr.Compare(v, "<>", other)
    def <(other: Value): Expr = Expr.Compare(v, "<", other)
    def <=(other: Value): Expr = Expr.Compare(v, "<=", other)
    def >(other: Value): Expr = Expr.Compare(v, ">", other)
    def >=(other: Value): Expr = Expr.Compare(v, ">=", other)
  }
}


