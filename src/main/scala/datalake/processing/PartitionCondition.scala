package datalake.processing

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions.{ col, lit }
import org.apache.spark.sql.types.StructType

/** The distinct values a slice holds in one partition column.
  *
  * @param values    the values in the types of the slice, without nulls
  * @param holdsNull whether a row of the slice is stored in the null partition
  */
private[processing] case class PartitionValues(
    column: String,
    values: Seq[Any],
    holdsNull: Boolean
) {

  def plus(other: PartitionValues): PartitionValues =
    copy(values = (values ++ other.values).distinct, holdsNull = holdsNull || other.holdsNull)
}

private[processing] object PartitionCondition {

  /** Limits the destination to the partitions of the slice, so that the others are not read.
    *
    * Returns None without values, which is the case for an empty slice.
    *
    * @param target the schema of the destination
    * @param alias  the name of the destination in the statement
    */
  def apply(
      partitions: Seq[PartitionValues],
      target: StructType,
      alias: String = "target"
  ): Option[Column] =
    partitions
      .filter(p => p.values.nonEmpty || p.holdsNull)
      .map { partition =>
        val column = col(s"$alias.`${partition.column.replace("`", "``")}`")
        // The values take the type of the destination, a cast on the column would be in the way
        // of skipping partitions. A value that has no such type matches no stored row.
        val dataType =
          target.fields.find(_.name.equalsIgnoreCase(partition.column)).map(_.dataType)
        val values = partition.values.map(v => dataType.fold(lit(v))(lit(v).try_cast(_)))
        val listed = if (values.isEmpty) None else Some(column.isin(values: _*))
        val inNull = if (partition.holdsNull) Some(column.isNull) else None
        (listed ++ inNull).reduce(_ || _)
      }
      .reduceOption(_ && _)
}
