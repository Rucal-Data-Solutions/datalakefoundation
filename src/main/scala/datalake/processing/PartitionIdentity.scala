package datalake.processing

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** With `move_keys` false a row is its key and its partition, so that a slice never changes the row
  * of another partition, one that the slice has too included. Without columns a row is its key.
  *
  * A delete record often carries little more than the key. A partition column that it lacks matches
  * any value, the columns that it has must be equal.
  *
  * @param columns
  *   the partition columns, with their type in the destination when it has them
  * @param deleted
  *   the column that marks a delete record
  */
private[processing] final case class PartitionIdentity(
    columns: Seq[(String, Option[DataType])],
    deleted: String
) {
  import HistoricClassification.quoted

  def nonEmpty: Boolean = columns.nonEmpty

  /** Per partition column, whether the source row leaves it free. */
  val free: Seq[String] = columns.indices.map(i => s"__dlf_f$i")

  /** Per partition column its value, empty when it is free. */
  val values: Seq[String] = columns.indices.map(i => s"__dlf_p$i")

  /** The columns that carry the identity next to the key. */
  val names: Seq[String] = free ++ values

  private def of(alias: Option[String], name: String): Column =
    col(alias.fold("")(_ + ".") + quoted(name))

  private def lacks(value: Column): Column =
    value.isNull || coalesce(value.cast(StringType) === "", lit(false))

  // As it is stored: in the type of the destination, an empty text as no value.
  private def stored(value: Column, dataType: Option[DataType]): Column =
    dataType.fold(value)(t => when(!lacks(value), value).try_cast(t))

  // Whether a row of the slice is a delete that does not have this partition value.
  private def isFree(alias: Option[String], name: String): Column =
    coalesce(of(alias, deleted) <=> lit(true), lit(false)) && lacks(of(alias, name))

  /** The values of `names` for a row of the slice. */
  def slice: Seq[Column] =
    columns.map { case (name, _) => isFree(None, name) } ++
      columns.map { case (name, t) => when(!isFree(None, name), stored(of(None, name), t)) }

  /** The same, named. */
  def sliceColumns: Seq[Column] = slice.zip(names).map { case (value, name) => value.as(name) }

  /** The values of `names` for a stored row. */
  def storedColumns(alias: String): Seq[Column] =
    free.map(lit(false).as(_)) ++
      columns.zip(values).map { case ((column, _), name) => of(Some(alias), column).as(name) }

  /** The warning for delete records that can only be looked for in the empty partition: the slice
    * has no value at all for a partition column of the identity.
    *
    * @param deletes
    *   the number of delete records, only counted when the slice has such a column
    */
  def unreachableDeletes(partitions: Seq[PartitionValues], deletes: => Long): Option[String] = {
    val empty = columns.map(_._1).filter { column =>
      partitions.exists(p => p.column == column && p.values.forall(_.toString.isEmpty))
    }
    if (empty.isEmpty) None
    else
      Some(deletes).filter(_ > 0).map { n =>
        s"$n delete record(s) of the slice have no value for partition column(s) " +
          s"${empty.mkString(", ")}, and neither has any other record of the slice. With " +
          "\"move_keys\" false only the empty partition is searched for them, so rows in other " +
          "partitions are not deleted."
      }
  }

  /** Whether a stored row is one that a slice row is about, for the statement of a Merge. */
  def matches(source: String, target: String): Option[Column] =
    columns.map { case (name, t) =>
      isFree(Some(source), name) ||
      of(Some(target), name) <=> stored(of(Some(source), name), t)
    }.reduceOption(_ && _)

  /** The same for a source that carries `names`. */
  def matchesStaged(source: String, target: String): Option[Column] =
    columns.indices.map { i =>
      of(Some(source), free(i)) ||
      of(Some(target), columns(i)._1) <=> of(Some(source), values(i))
    }.reduceOption(_ && _)
}

private[processing] object PartitionIdentity {

  /** The identity of the rows of a load: with a partition only when `move_keys` is false and a key
    * can be in more than one partition.
    */
  def apply(
      moveKeys: Boolean,
      partitions: Seq[PartitionValues],
      businessKeys: Seq[String],
      keyDelivered: Boolean,
      silver: StructType,
      deleted: String
  ): PartitionIdentity = {
    val columns =
      if (moveKeys || !MovedKeys.canMove(partitions, businessKeys, keyDelivered)) Nil
      else
        partitions.map { p =>
          p.column -> silver.fields.find(_.name.equalsIgnoreCase(p.column)).map(_.dataType)
        }
    PartitionIdentity(columns, deleted)
  }
}
