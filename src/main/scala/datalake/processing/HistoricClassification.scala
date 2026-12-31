package datalake.processing

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{ Column, DataFrame }
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel

import scala.util.control.NonFatal

/** Tells per primary key what a Historic load has to do, from the keys and hashes of the slice and
  * of the current rows of the destination.
  */
private[processing] object HistoricClassification {

  /** The largest number of rows or keys that is broadcast. */
  val BroadcastKeys: Long = 1000000L

  // The columns of the classification, prefixed so that no partition column has their name.
  val Key = "__dlf_k"
  val SliceHash = "__dlf_sh"
  val StoredHash = "__dlf_dh"
  val Kind = "__dlf_kind" // the role of a key
  val Rows = "__dlf_ns" // rows of the slice
  val Deletable = "__dlf_nw" // current rows within the delete window

  val New = "NEW"
  val Changed = "CHANGED"
  val Unchanged = "UNCHANGED"
  val Missing = "MISSING" // not in the slice, to be deleted
  val Repair = "REPAIR" // more than one current row
  val Moved = "MOVED" // current row in a partition that the slice does not have
  val MovedRepair = "MOVEDREPAIR" // more than one of those

  /** @param keys
    *   keys that have the role
    * @param sliceRows
    *   rows of the slice that have such a key
    * @param deleted
    *   current rows that are to be deleted
    * @param repeated
    *   keys that have more than one row in the slice
    */
  final case class Count(
      keys: Long = 0,
      sliceRows: Long = 0,
      deleted: Long = 0,
      repeated: Long = 0
  )

  final case class Counts(roles: Map[String, Count]) {
    private def of(role: String): Count = roles.getOrElse(role, Count())

    def keys(names: String*): Long = names.map(of(_).keys).sum
    def sliceRows(names: String*): Long = names.map(of(_).sliceRows).sum
    def deleted: Long = roles.values.map(_.deleted).sum

    /** Keys of which the slice holds more than one row, while the destination holds the key. */
    def repeatedKeys: Long = roles.collect {
      case (role, count) if role != New && role != Missing => count.repeated
    }.sum
  }

  /** @param rows
    *   per key the columns `Key`, `SliceHash`, `Rows`, `Deletable` and `Kind`
    * @param moved
    *   the partitions that hold current rows of moved keys
    */
  final case class Classification(
      rows: DataFrame,
      counts: Counts,
      moved: Seq[PartitionValues] = Nil
  ) {
    def release(): Unit = HistoricClassification.release(rows)
  }

  def quoted(name: String): String = s"`${name.replace("`", "``")}`"

  // Lineage is cut, so that a write to the destination can never make Spark compute the
  // classification again with other data, as it does with a cached plan.
  private def materialized(df: DataFrame): DataFrame =
    df.localCheckpoint(false, StorageLevel.MEMORY_AND_DISK)

  // Best effort: a Spark Connect session has no RDDs, and frees the blocks itself.
  private def release(df: DataFrame): Unit = {
    def walk(rdd: RDD[_]): Unit =
      if (rdd.getStorageLevel != StorageLevel.NONE) {
        rdd.unpersist(false)
        ()
      } else rdd.dependencies.foreach(d => walk(d.rdd))
    try walk(df.rdd)
    catch {
      case NonFatal(_) => ()
    }
  }

  private def counted(rows: DataFrame): Counts =
    Counts(
      rows
        .groupBy(col(Kind))
        .agg(
          count(lit(1)),
          sum(col(Rows)),
          // A row without a key never matches the slice, so it is deleted whatever the slice holds.
          sum(when(col(Key).isNull || col(Kind) === Missing, col(Deletable)).otherwise(lit(0L))),
          count(when(col(Rows) > 1, lit(1)))
        )
        .collect()
        .filterNot(_.isNullAt(0))
        .map(r => r.getString(0) -> Count(r.getLong(1), r.getLong(2), r.getLong(3), r.getLong(4)))
        .toMap
    )

  /** Compares the slice with the current rows in its partitions.
    *
    * @param sliceKeys
    *   `Key` (in the type of the destination) and `SliceHash` of every row of the slice
    * @param current
    *   the current rows in the partitions of the slice, aliased `target`
    * @param window
    *   which of those may be deleted when the slice does not have them
    * @param differs
    *   whether `StoredHash` and `SliceHash` of a key differ
    */
  def classify(
      sliceKeys: DataFrame,
      sliceRows: Long,
      current: DataFrame,
      key: String,
      hash: String,
      window: Option[Column],
      differs: Column,
      broadcastRows: Long
  ): Classification = {
    val rows = current.select(
      col(s"target.${quoted(key)}").as(Key),
      col(s"target.${quoted(hash)}").as(StoredHash),
      window.fold(lit(false))(w => coalesce(w, lit(false))).as(Deletable)
    )
    // A small slice is broadcast, so that only the rows it needs are shuffled.
    val stored =
      if (sliceRows > broadcastRows) rows
      else if (window.isDefined)
        rows
          .join(
            broadcast(sliceKeys.select(col(Key), lit(true).as("__dlf_hit")).distinct()),
            Seq(Key),
            "left_outer"
          )
          .where(col("__dlf_hit").isNotNull || col(Deletable))
          .drop("__dlf_hit")
      else rows.join(broadcast(sliceKeys.select(Key)), Seq(Key), "left_semi")

    // A delivered hash can have any type, and the destination can hold it in another one.
    val sliceType = sliceKeys.schema(SliceHash).dataType
    val storedType = rows.schema(StoredHash).dataType
    val both = sliceKeys
      .select(
        col(Key),
        col(SliceHash),
        lit(null).cast(storedType).as(StoredHash),
        lit(1L).as("__dlf_s"),
        lit(0L).as("__dlf_d"),
        lit(0L).as(Deletable)
      )
      .unionByName(
        stored.select(
          col(Key),
          lit(null).cast(sliceType).as(SliceHash),
          col(StoredHash),
          lit(0L).as("__dlf_s"),
          lit(1L).as("__dlf_d"),
          col(Deletable).cast(LongType).as(Deletable)
        )
      )

    val classified = materialized(
      both
        .groupBy(Key)
        .agg(
          sum("__dlf_s").as(Rows),
          sum("__dlf_d").as("__dlf_nd"),
          sum(Deletable).as(Deletable),
          first(SliceHash, ignoreNulls = true).as(SliceHash),
          first(StoredHash, ignoreNulls = true).as(StoredHash)
        )
        .select(
          col(Key),
          col(SliceHash),
          col(Rows),
          col(Deletable),
          // A null key never matches, so its rows are new.
          when(col(Rows) > 0 && (col(Key).isNull || col("__dlf_nd") === 0), New)
            .when(col(Rows) > 0 && col("__dlf_nd") > 1, Repair)
            .when(col(Rows) > 0, when(differs, Changed).otherwise(Unchanged))
            .when(col(Deletable) > 0, Missing)
            .as(Kind)
        )
    )
    try Classification(classified, counted(classified))
    catch {
      case e: Throwable =>
        release(classified)
        throw e
    }
  }

  /** Looks up the keys that seem new in the partitions that the slice does not have. Releases
    * everything when it fails.
    *
    * @param elsewhere
    *   the current rows outside the partitions of the slice, aliased `target`
    */
  def findMoved(
      classification: Classification,
      elsewhere: DataFrame,
      key: String,
      partitions: Seq[String],
      broadcastRows: Long
  ): Classification = {
    var held = List.empty[DataFrame]
    try {
      val newKeys =
        classification.rows.where(col(Kind) === New).select(col(Key).as("__dlf_new"))
      val small =
        if (classification.counts.keys(New) <= broadcastRows) broadcast(newKeys) else newKeys
      val found = materialized(
        elsewhere
          .select(
            col(s"target.${quoted(key)}").as(Key) +:
              partitions.map(p => col(s"target.${quoted(p)}").as(p)): _*
          )
          .join(small, col(Key) === col("__dlf_new"), "left_semi")
      )
      held ::= found

      val old = partitions.map { p =>
        val values = found.select(col(quoted(p))).distinct().collect()
        PartitionValues(
          p,
          values.toSeq.filterNot(_.isNullAt(0)).map(_.get(0)),
          values.exists(_.isNullAt(0))
        )
      }
      if (old.forall(p => p.values.isEmpty && !p.holdsNull)) {
        release(found)
        classification
      } else {
        val moved = found
          .groupBy(col(Key).as("__dlf_moved"))
          .agg(when(count(lit(1)) > 1, MovedRepair).otherwise(Moved).as("__dlf_moved_kind"))
        val all = materialized(
          classification.rows
            .join(moved, col(Key) === col("__dlf_moved"), "left_outer")
            .select(
              col(Key),
              col(SliceHash),
              col(Rows),
              col(Deletable),
              coalesce(col("__dlf_moved_kind"), col(Kind)).as(Kind)
            )
        )
        held ::= all
        // Counting materializes all of it, after which it no longer needs what it was made of.
        val counts = counted(all)
        release(found)
        classification.release()
        Classification(all, counts, old)
      }
    } catch {
      case e: Throwable =>
        held.foreach(release)
        classification.release()
        throw e
    }
  }
}
