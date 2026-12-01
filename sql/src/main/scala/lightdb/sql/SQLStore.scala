package lightdb.sql

import fabric.define.{DefType, Definition}
import lightdb.*
import lightdb.doc.{Document, DocumentModel}
import lightdb.field.Field
import lightdb.field.Field.*
import lightdb.sql.connect.ConnectionManager
import lightdb.store.*
import lightdb.store.nested.NestedQueryStore
import lightdb.store.prefix.PrefixScanningStore
import lightdb.transaction.batch.BatchConfig
import lightdb.store.write.WriteOp
import lightdb.transaction.{Transaction, WriteHandler}
import lightdb.transaction.handler.QueuedWriteHandler
import rapid.Task

import java.nio.file.Path
import java.sql.{BatchUpdateException, Connection, DatabaseMetaData, SQLException, Statement}
import scala.language.implicitConversions
import scala.util.Try

abstract class SQLStore[Doc <: Document[Doc], Model <: DocumentModel[Doc]](name: String,
                                                                           path: Option[Path],
                                                                           model: Model,
                                                                           lightDB: LightDB,
                                                                           storeManager: StoreManager)
  extends Collection[Doc, Model](name, path, model, lightDB, storeManager)
    with PrefixScanningStore[Doc, Model]
    with NestedQueryStore[Doc, Model] {
  override type TX <: SQLStoreTransaction[Doc, Model]

  override def defaultBatchConfig: BatchConfig = BatchConfig.StoreNative

  override protected def defaultSharedTransactions: Int = 4

  override protected def flushOps(transaction: Transaction[Doc, Model], ops: Seq[WriteOp[Doc]]): Task[Unit] =
    transaction.asInstanceOf[TX].flushOps(ops)

  override protected def createNativeWriteHandler(transaction: Transaction[Doc, Model]): WriteHandler[Doc, Model] = {
    val maxBatch = math.max(1, Store.MaxInsertBatch)
    new QueuedWriteHandler(maxBatch, ops => flushOps(transaction, ops), chunkSize = maxBatch)
  }

  /** A SQL transaction's writes wait on its connection until COMMIT, so a group commit is a bound on them and the
    * connection's rollback discards them. */
  override def supportsGroupCommit: Boolean = true

  /** A transaction here joins an owner on the same connection manager by borrowing the owner's connection. */
  override protected def joinRefusal(owner: Transaction[?, ?]): Option[String] = owner match {
    case o: SQLStoreTransaction[?, ?] if o.state.connectionManager eq connectionManager => None
    case o: SQLStoreTransaction[?, ?] => Some(s"${o.store.name} uses a different connection manager than $name")
    case o => Some(s"the owner's store ${o.store.name} is not a SQL store")
  }

  override protected def joinTransaction(transaction: TX, owner: Transaction[?, ?]): Unit =
    transaction.state.joinTo(owner.asInstanceOf[SQLStoreTransaction[?, ?]].state)

  override def supportsNativeExistsChild: Boolean = false

  def supportsSchemas: Boolean = false

  /** Whether the database locks a row read with `SELECT ... FOR UPDATE` until the reading transaction ends, so
    * [[lightdb.transaction.Transaction.modify]] also excludes other processes using the same database. */
  def supportsRowLocks: Boolean = false

  /**
   * Quoted, fully-qualified table reference, e.g. `"my_schema"."Users"` or `"Users"`. Always
   * quoted so user-provided table names that collide with SQL reserved words (`order`, `user`,
   * etc.) parse correctly. See [[SqlIdent]] for the rationale.
   */
  lazy val fqn: String = if supportsSchemas then {
    SqlIdent.qualified(lightDB.name, name)
  } else {
    SqlIdent.quote(name)
  }

  private lazy val recordDefinition: Option[Definition] = Try(model.rw.definition).toOption

  /** Each field of the model's record and its definition, when the record is not polymorphic. */
  private[sql] lazy val recordFields: Map[String, Definition] = recordDefinition.map(_.defType) match {
    case Some(DefType.Obj(map)) => map
    case _ => Map.empty
  }

  /** For a polymorphic root, each subtype's fields and their definitions, by the discriminator naming the subtype. */
  private[sql] lazy val recordFieldsByType: Map[String, Map[String, Definition]] = {
    def subtypes(d: Definition): Map[String, Map[String, Definition]] = d.defType match {
      case DefType.Poly(values, _) => values.flatMap {
        case (typeName, sub) => sub.defType match {
          case DefType.Obj(map) => Map(typeName -> map)
          case _: DefType.Poly => subtypes(sub)
          case _ => Map.empty
        }
      }
      case _ => Map.empty
    }
    recordDefinition.map(subtypes).getOrElse(Map.empty)
  }

  protected def connectionManager: ConnectionManager

  private lazy val viewExecutor: lightdb.view.NativeViewExecutor = new SqlViewExecutor(this, connectionManager)

  override def nativeViewExecutor: Option[lightdb.view.NativeViewExecutor] = Some(viewExecutor)

  override protected def initialize(): Task[Unit] = super.initialize().next(Task.next {
    transaction(initTransaction)
  })

  override protected def maximumConcurrency: Int = 1

  protected def createSchema(tx: TX): Unit = {
    executeUpdate(s"CREATE SCHEMA IF NOT EXISTS ${SqlIdent.quote(lightDB.name)}", tx)
  }

  protected def createTable(tx: TX): Unit = {
    val entries = fields.collect {
      case field if !field.rw.definition.className.contains("lightdb.spatial.GeoPoint") =>
        if field == model._id then {
          // a keyless model (see KeylessModel) has the column and no key
          s"${SqlIdent.quote("_id")} VARCHAR NOT NULL${if model.isInstanceOf[KeylessModel] then "" else " PRIMARY KEY"}"
        } else {
          val t = columnType(field)
          s"${SqlIdent.quote(field.name)} $t"
        }
    }.mkString(", ")
    executeUpdate(s"CREATE TABLE IF NOT EXISTS $fqn($entries)", tx)
  }

  /**
   * SQL column type for a field. Defaults to [[def2Type]] over the field's serialized definition;
   * dialects override to emit type that depends on field metadata rather than just its `DefType`
   * (e.g. PostgreSQL emits `vector(N)` for a [[lightdb.field.Field.VectorIndex]]).
   */
  protected def columnType(field: Field[Doc, _]): String = def2Type(field.name, field.rw.definition)

  protected def def2Type(name: String, d: Definition): String = d.defType match {
    case DefType.Str | DefType.Json | DefType.Obj(_) | DefType.Arr(_) | DefType.Poly(_, _) =>
      "VARCHAR"
    case DefType.Int => "BIGINT"
    case DefType.Bool => "TINYINT"
    case DefType.Dec => "DOUBLE"
    case DefType.Opt(inner) => def2Type(name, inner)
    case dt => throw new UnsupportedOperationException(s"$name has an unsupported type: $dt")
  }

  protected def addColumn(field: Field[Doc, _], tx: TX): Unit = {
    scribe.info(s"Adding column $fqn.${field.name}")
    executeUpdate(s"ALTER TABLE $fqn ADD COLUMN ${SqlIdent.quote(field.name)} ${columnType(field)}", tx)
  }

  /** Whether this backend supports `ALTER COLUMN ... TYPE`. SQLite (dynamically
    * typed, no column-type ALTER) overrides this to `false`. */
  protected def supportsAlterColumnType: Boolean = true

  /** SQL to change an existing column's type. Standard form; PostgreSQL overrides
    * to append the `USING <col>::<type>` cast it requires for incompatible types. */
  protected def alterColumnTypeSQL(fieldName: String, newType: String): String =
    s"ALTER TABLE $fqn ALTER COLUMN ${SqlIdent.quote(fieldName)} TYPE $newType"

  /** Coarse category of a JDBC type code ([[java.sql.Types]]); `None` when
    * unknown/unhandled. Deliberately coarse so harmless variations (VARCHAR vs
    * TEXT, BIGINT vs INTEGER) never trigger a migration — only a cross-category
    * change (e.g. a column that was string-typed but whose field is now numeric). */
  protected def jdbcTypeCategory(jdbcType: Int): Option[String] = jdbcType match {
    case java.sql.Types.CHAR | java.sql.Types.VARCHAR | java.sql.Types.LONGVARCHAR |
         java.sql.Types.NCHAR | java.sql.Types.NVARCHAR | java.sql.Types.LONGNVARCHAR |
         java.sql.Types.CLOB | java.sql.Types.NCLOB => Some("string")
    case java.sql.Types.SMALLINT | java.sql.Types.INTEGER | java.sql.Types.BIGINT => Some("integer")
    case java.sql.Types.FLOAT | java.sql.Types.REAL | java.sql.Types.DOUBLE |
         java.sql.Types.NUMERIC | java.sql.Types.DECIMAL => Some("decimal")
    // lightdb's base `def2Type` represents Bool as TINYINT (PostgreSQL overrides to
    // BOOLEAN), so TINYINT must categorize as boolean — never integer — to avoid a
    // spurious migration of a fresh Bool column.
    case java.sql.Types.TINYINT | java.sql.Types.BIT | java.sql.Types.BOOLEAN => Some("boolean")
    case _ => None
  }

  /** Coarse category expected for a field from its serialized definition; mirrors
    * [[def2Type]] at category granularity. `None` for types we don't migrate. */
  protected def defTypeCategory(d: Definition): Option[String] = d.defType match {
    case DefType.Str | DefType.Json | DefType.Obj(_) | DefType.Arr(_) | DefType.Poly(_, _) => Some("string")
    case DefType.Int => Some("integer")
    case DefType.Dec => Some("decimal")
    case DefType.Bool => Some("boolean")
    case DefType.Opt(inner) => defTypeCategory(inner)
    case _ => None
  }

  /** Column name (real catalog case) → JDBC type code, read from the result-set
    * metadata (portable across backends, no rows required). */
  protected def columnTypes(connection: Connection): Map[String, Int] = {
    val ps = connection.prepareStatement(s"SELECT * FROM $fqn LIMIT 1")
    try {
      val rs = ps.executeQuery()
      val meta = rs.getMetaData
      (1 to meta.getColumnCount).map(i => meta.getColumnName(i) -> meta.getColumnType(i)).toMap
    } finally {
      ps.close()
    }
  }

  protected def migrateColumnType(field: Field[Doc, _], tx: TX): Unit = {
    val newType = columnType(field)
    scribe.warn(s"Migrating column type $fqn.${field.name} -> $newType")
    executeUpdate(alterColumnTypeSQL(field.name, newType), tx)
  }

  protected def initConnection(connection: Connection): Unit = {}

  protected def initTransaction(tx: TX): Task[Unit] = Task {
    connectionManager.active()
    val connection = tx.state.openConnection()
    initConnection(connection)
    if supportsSchemas then {
      createSchema(tx)
    }
    val existingTables = tables(connection)
    if !existingTables.contains(name.toLowerCase) then {
      createTable(tx)
    }

    val fieldNames = fields.map(_.name.toLowerCase).toSet
    val declaredIndexNames = (model.compositeIndexes.map(i => s"${name}_${i.name}_idx") ++ backendIndexNames)
      .map(_.toLowerCase).toSet

    // Remove LightDB-generated indexes that no longer correspond to a model field. The naming
    // convention is `${storeName}_${columnName}_idx` (or just `${columnName}_idx` for some
    // older entries). Anything that doesn't match either pattern is left alone — those are
    // backend-managed indexes (H2's `primary_key_*`, SQLite's `sqlite_autoindex_*`, etc.) and
    // dropping them would break the schema. Composite and backend-specific indexes follow the
    // same convention with an index name in the column position (`${storeName}_${indexName}_idx`),
    // so they are recognised by their declared full name before the column rule is applied.
    val CN1 = """.+_(.+)_idx""".r
    val CN2 = """(.+)_idx""".r
    val existingIndexes = indexes(connection)
    existingIndexes.filterNot(_.toLowerCase.contains("autoindex")).foreach { indexName =>
      val lower = indexName.toLowerCase
      val columnNameOpt: Option[String] = lower match {
        case CN1(n) => Some(n)
        case CN2(n) => Some(n)
        case _ => None
      }
      columnNameOpt.foreach { columnName =>
        val exists = declaredIndexNames.contains(lower) || fieldNames.contains(columnName)
        if !exists then {
          scribe.info(s"Removing unused index: $indexName")
          executeUpdate(dropIndexSQL(indexName), tx)
        }
      }
    }
    connection.commit()

    // Add columns; keep the ones no field declares. `existingColumns` carries the catalog's real column case — ADD and
    // DROP statements quote their identifiers, so they must reference that exact case. Membership tests are
    // case-insensitive (Postgres folds unquoted identifiers); they run against `existingColumnsLower`.
    val existingColumns = columns(connection)
    val existingColumnsLower = existingColumns.map(_.toLowerCase)
    // A column no field declares holds what an earlier model stored: opening the store never drops data, so it stays
    // until dropRetiredColumns removes it.
    val retired = existingColumns.toList.filterNot(c => fieldNames.contains(c.toLowerCase)).sorted
    if retired.nonEmpty then {
      scribe.info(s"Keeping column(s) of $fqn that no field declares: ${retired.mkString(", ")} (dropRetiredColumns removes them)")
    }
    retire(retired)
    fields.foreach { field =>
      val name = field.name
      if !existingColumnsLower.contains(name.toLowerCase) then {
        addColumn(field, tx)
      }
    }

    // Migrate CHANGED column types. The add/drop above reconciles columns by NAME
    // only; a field whose serialized type changed (e.g. a timestamp that moved
    // from a string-serialized wrapper to a numeric `Long`) keeps its original SQL
    // column type, so typed/range queries against it fail at runtime
    // (`operator does not exist: character varying >= bigint`). Compare the
    // catalog's actual type category to the model's expected category for each
    // pre-existing column and `ALTER` any cross-category mismatch.
    if supportsAlterColumnType then {
      val actualByLower = columnTypes(connection).map { case (n, t) => n.toLowerCase -> t }
      fields.foreach { field =>
        val key = field.name.toLowerCase
        if existingColumnsLower.contains(key) then {
          val expected = defTypeCategory(field.rw.definition)
          val actual = actualByLower.get(key).flatMap(jdbcTypeCategory)
          (expected, actual) match {
            case (Some(e), Some(a)) if e != a =>
              scribe.warn(s"Column type drift on $fqn.${field.name}: actual=$a, expected=$e — migrating")
              migrateColumnType(field, tx)
            case _ => // matching, or unknown on either side — leave alone
          }
        }
      }
      connection.commit()
    }

    // Add indexes
    fields.foreach {
      case index: UniqueIndex[Doc, _] if index.name == "_id" => // Ignore _id
      case index: UniqueIndex[Doc, _] => executeUpdate(createUniqueIndexSQL(index), tx)
      case index: Indexed[Doc, _] =>
        executeUpdate(createIndexSQL(index), tx)
        additionalIndexSQL(index).foreach(executeUpdate(_, tx))
      case _: Field[Doc, _] => // Nothing to do
    }

    // Add composite indexes
    model.compositeIndexes.foreach { compositeIndex =>
      executeUpdate(createCompositeIndexSQL(compositeIndex), tx)
    }
  }

  protected def createUniqueIndexSQL(index: UniqueIndex[Doc, _]): String =
    s"CREATE UNIQUE INDEX IF NOT EXISTS ${SqlIdent.quote(s"${name}_${index.name}_idx")} ON $fqn(${SqlIdent.quote(index.name)})"

  protected def createIndexSQL(index: Indexed[Doc, _]): String =
    s"CREATE INDEX IF NOT EXISTS ${SqlIdent.quote(s"${name}_${index.name}_idx")} ON $fqn(${SqlIdent.quote(index.name)})"

  /** Indexes this backend builds for a field beside its own (PostgreSQL's jsonb index for a list, for example). Each must create
    * only if missing, and be named so the startup sweep keeps it: outside the `_idx` convention, or listed in [[backendIndexNames]]. */
  protected def additionalIndexSQL(index: Indexed[Doc, _]): List[String] = Nil

  protected def createCompositeIndexSQL(compositeIndex: CompositeIndex[Doc]): String = {
    val include = compositeIndex.include match {
      case Nil => ""
      case list => s" INCLUDE(${list.map(f => SqlIdent.quote(f.name)).mkString(", ")})"
    }
    s"CREATE INDEX IF NOT EXISTS ${SqlIdent.quote(s"${name}_${compositeIndex.name}_idx")} ON $fqn(${compositeIndex.fields.map(f => SqlIdent.quote(f.name)).mkString(", ")})$include"
  }

  /** Names of the indexes this backend creates beyond one per indexed field (PostgreSQL's trigram
    * index for a tokenized field, for example). The startup sweep keeps them. */
  protected def backendIndexNames: Set[String] = Set.empty

  /** Indexes are created quoted, so they are dropped quoted, by the catalog's real-case name. */
  protected def dropIndexSQL(indexName: String): String = {
    val qualified = if supportsSchemas then SqlIdent.qualified(lightDB.name, indexName) else SqlIdent.quote(indexName)
    s"DROP INDEX IF EXISTS $qualified"
  }

  protected def tables(connection: Connection): Set[String]

  /** The table's column names from the catalog, with their real case
    * preserved. The case MUST NOT be folded here: LightDB quotes every
    * identifier it emits (`SqlIdent.quote`), so a `DROP COLUMN` /
    * `ADD COLUMN` built from one of these names must use the exact
    * stored case or the quoted identifier won't match. Case-insensitive
    * comparison (Postgres folds unquoted identifiers) is the caller's
    * job — see `initTransaction`. */
  private def columns(connection: Connection): Set[String] = {
    val ps = connection.prepareStatement(s"SELECT * FROM $fqn LIMIT 1")
    try {
      val rs = ps.executeQuery()
      val meta = rs.getMetaData
      (1 to meta.getColumnCount).map { index =>
        meta.getColumnName(index)
      }.toSet
    } finally {
      ps.close()
    }
  }

  /** The table's index names from the catalog, with their real case preserved: the drop built from
    * one of them is quoted, so it must use the exact stored case (see `columns`). */
  protected def indexes(connection: Connection): Set[String] = {
    val meta = connection.getMetaData
    val schema = if supportsSchemas then {
      lightDB.name
    } else {
      null
    }
    val rs = meta.getIndexInfo(null, schema, name, false, false)
    try {
      var set = Set.empty[String]
      while rs.next() do {
        val indexName = rs.getString("INDEX_NAME")
        val indexType = rs.getShort("TYPE")
        val isStatistic = indexType == DatabaseMetaData.tableIndexStatistic
        if indexName != null && !isStatistic then {
          set += indexName
        }
      }
      set
    } finally {
      rs.close()
    }
  }

  protected def field2Value(field: Field[Doc, _]): String = "?"

  protected def insertPrefix: String = "INSERT"

  protected def upsertPrefix: String = "INSERT OR REPLACE"

  protected def createInsertSQL(): String = {
    val values = fields.map(field2Value)
    s"$insertPrefix INTO $fqn(${fields.map(f => SqlIdent.quote(f.name)).mkString(", ")}) VALUES(${values.mkString(", ")})"
  }

  /** The upsert statement. A document holds none of the [[retiredColumns]], so a write of it leaves each NULL, as it
    * would leave a field the document lacks; every dialect's statement clears them, and the transaction keeps what they
    * held in the retired archive ([[retiredArchive]]) first. */
  protected def createUpsertSQL(): String = {
    val names = fields.map(f => SqlIdent.quote(f.name)) ++ retiredColumns.map(SqlIdent.quote)
    val values = fields.map(field2Value) ++ retiredColumns.map(_ => "NULL")
    s"$upsertPrefix INTO $fqn(${names.mkString(", ")}) VALUES(${values.mkString(", ")})"
  }

  /** `column = NULL` for each of the [[retiredColumns]]: what an upsert's update clause appends. */
  protected def retiredColumnsCleared: List[String] = retiredColumns.map(c => s"${SqlIdent.quote(c)} = NULL")

  @volatile private var writeStatements: Option[(String, String)] = None

  private def statements: (String, String) = writeStatements.getOrElse {
    val built = (createInsertSQL(), createUpsertSQL())
    writeStatements = Some(built)
    built
  }

  private[sql] def insertSQL: String = statements._1
  private[sql] def upsertSQL: String = statements._2

  /** What the driver's exception says about a failed write batch of `batchSize` statements. A driver that runs on past a failed
    * statement marks it `EXECUTE_FAILED`; one that stops there reports the counts of the statements before it. */
  protected def writeFailure(e: SQLException, batchSize: Int): WriteFailure = {
    val entry = e match {
      case b: BatchUpdateException if b.getUpdateCounts != null =>
        val counts = b.getUpdateCounts
        val failed = counts.indexWhere(_ == Statement.EXECUTE_FAILED)
        if failed >= 0 then Some(failed)
        else if counts.length < batchSize then Some(counts.length)
        else None
      case _ => None
    }
    val reason = Option(Option(e.getNextException).getOrElse(e).getMessage).map(_.linesIterator.next()).getOrElse(e.toString)
    WriteFailure(if batchSize == 1 then Some(0) else entry, None, None, reason)
  }

  /** A failed write batch of the records `ids`, whose statements bind `columns` in parameter order, as the record it failed on. */
  def recordWriteException(e: SQLException, ids: Seq[String], columns: Seq[String]): RecordWriteException = {
    val failure = writeFailure(e, ids.size)
    val column = failure.column.orElse(failure.parameter.flatMap(p => columns.lift(p - 1)))
    new RecordWriteException(name, failure.entry.flatMap(ids.lift), ids.size, column, failure.parameter, failure.reason, e)
  }

  @volatile private var _retiredColumns: List[String] = Nil

  /**
   * The table's columns that no field of the model declares, by their names in the catalog: what an earlier version of
   * the model stored in fields it has since removed. Opening the store adds a column for each new field and never drops
   * one, so these keep their values on every row not written since, and the transaction's `jsonStream` reads them back
   * beside the declared fields (where not NULL) for code that carries such values forward. A document written to the
   * store holds none of them, so the write leaves each NULL on its row, keeping each value it clears in the retired
   * archive ([[retiredArchive]]). They are removed only by [[dropRetiredColumns]].
   */
  def retiredColumns: List[String] = _retiredColumns

  private def retire(columns: List[String]): Unit = {
    _retiredColumns = columns
    writeStatements = None
  }

  /**
   * Drops the named [[retiredColumns]] and their values from the table, returning the columns dropped (a name that is
   * not a retired column is ignored; names match without regard to case). Refuses a column a field declares, and,
   * unless `discardValues`, any of them that still holds a value on some row: then none is dropped, and the failure
   * names each such column. The retired archive keeps what writes cleared from them before; dropping a column leaves it.
   * For a caller that has carried every value it needs out of them; run it while nothing writes
   * to the store, since a transaction already open may hold a statement naming the column.
   */
  def dropRetiredColumns(names: List[String], discardValues: Boolean = false): Task[List[String]] = transaction { tx =>
    Task {
      val declared = fields.map(_.name.toLowerCase).toSet
      names.find(n => declared.contains(n.toLowerCase)).foreach { n =>
        throw new IllegalArgumentException(s"$fqn.$n is declared by a field of ${model.getClass.getSimpleName}, not retired")
      }
      val dropping = _retiredColumns.filter(c => names.exists(_.equalsIgnoreCase(c)))
      if !discardValues then {
        val populated = dropping.filter(c => holdsValue(c, tx))
        if populated.nonEmpty then throw new IllegalStateException(
          s"$fqn: retired column(s) ${populated.mkString(", ")} still hold values; none dropped (discardValues drops them anyway)")
      }
      dropping.foreach { c =>
        scribe.info(s"Dropping retired column $fqn.$c")
        executeUpdate(s"ALTER TABLE $fqn DROP COLUMN ${SqlIdent.quote(c)}", tx)
      }
      retire(_retiredColumns.filterNot(dropping.contains))
      dropping
    }
  }

  /** The table keeping what writes cleared from retired columns: `<name>_retired`, in this store's schema. */
  lazy val retiredArchiveFqn: String =
    if supportsSchemas then SqlIdent.qualified(lightDB.name, s"${name}_retired") else SqlIdent.quote(s"${name}_retired")

  private def archiveTextType: String = def2Type("value", fabric.rw.stringRW.definition)

  private def archiveExists(connection: Connection): Boolean = tables(connection).contains(s"${name}_retired".toLowerCase)

  /** Keeps `values` (row id, retired column, value) in the retired archive, creating it when it does not exist yet. */
  private[sql] def archiveRetired(values: List[(String, String, fabric.Json)], connection: Connection): Unit = {
    if !archiveExists(connection) then {
      val s = connection.createStatement()
      try s.executeUpdate(s"CREATE TABLE IF NOT EXISTS $retiredArchiveFqn(row_id $archiveTextType NOT NULL, " +
        s"column_name $archiveTextType NOT NULL, value $archiveTextType, archived_at BIGINT NOT NULL)")
      finally s.close()
    }
    val at = System.currentTimeMillis()
    val ps = connection.prepareStatement(s"INSERT INTO $retiredArchiveFqn(row_id, column_name, value, archived_at) VALUES(?, ?, ?, ?)")
    try {
      values.foreach { (id, column, value) =>
        ps.setString(1, id)
        ps.setString(2, column)
        ps.setString(3, fabric.io.JsonFormatter.Compact(value))
        ps.setLong(4, at)
        ps.addBatch()
      }
      ps.executeBatch()
    } finally ps.close()
    scribe.info(s"Kept ${values.size} value(s) of retired column(s) of $fqn in $retiredArchiveFqn before a write cleared them")
  }

  /**
   * What writes have cleared from this table's [[retiredColumns]], oldest first: a write of a row leaves its retired
   * columns NULL, so each value one held is kept here first, with its row and when the write ran. Only of `rowId` when
   * given. Empty when no write has cleared a value.
   */
  def retiredArchive(rowId: Option[String] = None): Task[List[RetiredValue]] = transaction { tx =>
    Task {
      val connection = tx.state.openConnection()
      if !archiveExists(connection) then Nil
      else {
        val ps = connection.prepareStatement(s"SELECT row_id, column_name, value, archived_at FROM $retiredArchiveFqn" +
          rowId.fold("")(_ => " WHERE row_id = ?") + " ORDER BY archived_at")
        try {
          rowId.foreach(ps.setString(1, _))
          val rs = ps.executeQuery()
          try {
            val values = List.newBuilder[RetiredValue]
            while rs.next() do values += RetiredValue(rs.getString(1), rs.getString(2),
              Option(rs.getString(3)).fold[fabric.Json](fabric.Null)(fabric.io.JsonParser(_)), rs.getLong(4))
            values.result()
          } finally rs.close()
        } finally ps.close()
      }
    }
  }

  /** Whether any row holds a value (not NULL) in `column`. */
  private def holdsValue(column: String, tx: TX): Boolean = {
    val ps = tx.state.openConnection().prepareStatement(s"SELECT 1 FROM $fqn WHERE ${SqlIdent.quote(column)} IS NOT NULL LIMIT 1")
    try ps.executeQuery().next()
    finally ps.close()
  }

  protected def executeUpdate(sql: String, tx: TX): Unit = {
    val state = tx.state
    val connection = state.openConnection()
    val s = connection.createStatement()
    try {
      s.executeUpdate(sql)
    } catch {
      case t: Throwable => throw new RuntimeException(s"Failed to execute update: $sql", t)
    } finally {
      s.close()
    }
  }

  override protected def doDispose(): Task[Unit] = super.doDispose().next(connectionManager.release())
}