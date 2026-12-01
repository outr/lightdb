package lightdb.sql

import fabric.Json

/**
 * A value a retired column held on a row when a write of that row cleared it, kept in the store's retired archive
 * ([[SQLStore.retiredArchive]]).
 *
 * @param rowId      the id of the row the value was on
 * @param column     the retired column, by its name in the catalog
 * @param value      the value, read as the store reads a retired column
 * @param archivedAt when the write that cleared it ran, in epoch milliseconds
 */
case class RetiredValue(rowId: String, column: String, value: Json, archivedAt: Long)
