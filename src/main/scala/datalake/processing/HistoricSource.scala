package datalake.processing

import org.apache.logging.log4j.Level
import org.apache.spark.sql.{ Column, DataFrame }
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

import datalake.core.DatalakeException

/** Makes the source of the Historic merge: only the rows that have something to do. */
private[processing] object HistoricSource {

  import HistoricClassification._

  val Role = "__dlf_role"
  val MergeKey = "__dlf_merge_key"

  // Roles of source rows, next to NEW, CHANGED and UNCHANGED.
  val Version = "VERSION" // a new version of a known key
  val Close = "CLOSE" // closes the rows of a key that has too many
  val Move = "MOVE" // closes the rows of a key in other partitions

  private def find(fields: Array[StructField], name: String): Option[StructField] =
    fields.find(_.name.equalsIgnoreCase(name))

  /** Without schema evolution the slice needs every column and nested field of the destination: a
    * field that is left empty would pass for a value that was removed.
    */
  def requireColumns(slice: StructType, silver: StructType, destination: Any): Unit = {
    val absent = lacking(slice, silver, "")
    if (absent.nonEmpty)
      throw new DatalakeException(
        s"The slice lacks the column(s) ${absent.mkString(", ")} of $destination. " +
          "Nothing was written.",
        Level.ERROR
      )
  }

  private def lacking(from: DataType, to: DataType, path: String): Seq[String] =
    (from, to) match {
      case (source: StructType, target: StructType) =>
        target.fields.toSeq.flatMap { field =>
          val name = if (path.isEmpty) field.name else s"$path.${field.name}"
          find(source.fields, field.name)
            .fold(Seq(name))(f => lacking(f.dataType, field.dataType, name))
        }
      case (source: ArrayType, target: ArrayType) =>
        lacking(source.elementType, target.elementType, path)
      case (source: MapType, target: MapType) =>
        lacking(source.valueType, target.valueType, path)
      case _ => Nil
    }

  /** The source of the merge. A row has all columns that are written, a `MergeKey` that matches it
    * to the current rows of the destination, and a `Role`. A changed key has two rows: one without
    * a `MergeKey` that adds the new version, and one with only key and hash that closes the old
    * one.
    *
    * @param keyValue
    *   the key of a slice row as it is compared, in the type of the destination
    * @param allKeys
    *   whether every key of the slice has to be there, or only keys with work
    * @param identity
    *   the source carries its columns, for the merge to match on
    */
  def apply(
      slice: DataFrame,
      silver: StructType,
      classification: Classification,
      keyValue: Column,
      hash: String,
      evolves: Boolean,
      allKeys: Boolean,
      broadcastRows: Long,
      identity: PartitionIdentity
  ): DataFrame = {
    // Without schema evolution a new column is left out, at every depth.
    val columns: Seq[StructField] =
      slice.schema.fields.toSeq.filter(f => evolves || find(silver.fields, f.name).isDefined)
    val values: Seq[Column] = columns.map { f =>
      val value = col(quoted(f.name))
      find(silver.fields, f.name) match {
        case Some(t) if !evolves => conform(value, f.dataType, t.dataType).as(f.name)
        case _                   => value
      }
    }
    val types = slice.select(values: _*).schema

    val tally = classification.counts
    val wide = wideRows(slice, classification, keyValue, values, broadcastRows, identity)

    val narrowRoles =
      Seq(Changed, Repair, Moved, MovedRepair) ++ (if (allKeys) Seq(Unchanged) else Nil)
    // Typed empty values, but for key and hash.
    val narrow =
      if (tally.keys(narrowRoles: _*) == 0) None
      else
        Some(
          classification.rows
            .where(col(Kind).isin(narrowRoles: _*))
            .select(
              types.fields.toSeq.map { f =>
                if (f.name.equalsIgnoreCase(hash)) col(SliceHash).cast(f.dataType).as(f.name)
                else lit(null).cast(f.dataType).as(f.name)
              } ++ Seq(
                col(Key).as(MergeKey),
                when(col(Kind) === Changed, Changed)
                  .when(col(Kind) === Unchanged, Unchanged)
                  .when(col(Kind) === Repair, Close)
                  .otherwise(Move)
                  .as(Role)
              ) ++ identity.names.map(col(_)): _*
            )
        )

    // A slice with rows has keys, so at least one of the two exists.
    Seq(wide, narrow).flatten.reduce(_ unionByName _)
  }

  // The rows of the slice that are written.
  private def wideRows(
      slice: DataFrame,
      classification: Classification,
      keyValue: Column,
      values: Seq[Column],
      broadcastRows: Long,
      identity: PartitionIdentity
  ): Option[DataFrame] = {
    val tally = classification.counts
    val versioned = Seq(Changed, Repair, Moved, MovedRepair)
    val written = New +: versioned
    val work = tally.keys(written: _*)
    val idle = tally.keys(Unchanged)
    val versions = tally.keys(versioned: _*)

    def keysOf(roles: Seq[String]) =
      classification.rows
        .where(col(Kind).isin(roles: _*))
        .select(Seq(col(Key), col(Kind).as(Role)) ++ identity.names.map(col(_)): _*)
    val onKey = identity.slice.zip(identity.names).foldLeft(keyValue <=> col(Key)) {
      case (on, (value, name)) => on && value <=> col(name)
    }

    if (work == 0) None
    else {
      // Broadcast whichever is smaller: the keys that need work, or the unchanged rows and the
      // versions.
      val exclude =
        idle <= broadcastRows && versions <= broadcastRows && idle + versions < work
      val joined =
        if (exclude) {
          val some =
            if (idle == 0) slice
            else slice.join(broadcast(keysOf(Seq(Unchanged))).drop(Role), onKey, "left_anti")
          if (versions == 0) some.withColumn(Role, lit(New))
          else
            some
              .join(broadcast(keysOf(versioned)), onKey, "left_outer")
              .withColumn(Role, coalesce(col(Role), lit(New)))
        } else {
          val needed = keysOf(written)
          slice.join(if (work <= broadcastRows) broadcast(needed) else needed, onKey, "inner")
        }
      Some(
        joined.select(
          values ++ Seq(
            when(col(Role) === New, keyValue).as(MergeKey),
            when(col(Role) === New, New).otherwise(Version).as(Role)
          ) ++ identity.sliceColumns: _*
        )
      )
    }
  }

  // Struct fields by name, so that a field that the destination does not have is left out.
  private def conform(value: Column, from: DataType, to: DataType): Column =
    (from, to) match {
      case (source: StructType, target: StructType) if source != target =>
        // Every field of the destination is there, requireColumns saw to that.
        val fields = target.fields.toSeq.flatMap { field =>
          find(source.fields, field.name)
            .map(f => conform(value.getField(f.name), f.dataType, field.dataType).as(field.name))
        }
        when(value.isNotNull, struct(fields: _*))
      case (source: ArrayType, target: ArrayType) if source != target =>
        transform(value, v => conform(v, source.elementType, target.elementType))
      case (source: MapType, target: MapType) if source != target =>
        transform_values(value, (_, v) => conform(v, source.valueType, target.valueType))
      case _ => value // Delta casts on assignment
    }
}
