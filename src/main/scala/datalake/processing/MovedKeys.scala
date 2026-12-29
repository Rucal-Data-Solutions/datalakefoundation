package datalake.processing

import org.apache.spark.sql.{ Column, DataFrame, Row }
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StringType
import org.apache.spark.storage.StorageLevel

/** Keys of a slice whose row is stored in a partition that the slice does not have. */
private[processing] object MovedKeys {

  import HistoricClassification.quoted

  /** @param partitions
    *   the partitions of the slice and of the rows of the moved keys
    * @param kept
    *   keys, as text, with a row in the partitions of the slice and another one in `partitions`
    *   outside those. That other row is not theirs to match.
    * @param repeated
    *   the number of keys that have no row in the partitions of the slice and several outside them.
    *   With any of those the load has to stop, and `kept` is not looked up.
    */
  final case class Found(
      partitions: Seq[PartitionValues],
      kept: Set[String],
      repeated: Long = 0
  )

  /** A key can only have rows elsewhere when its partition can change while the key stays. */
  def canMove(
      partitions: Seq[PartitionValues],
      businessKeys: Seq[String],
      keyDelivered: Boolean
  ): Boolean =
    partitions.nonEmpty && (keyDelivered ||
      !partitions.forall(p => businessKeys.exists(_.equalsIgnoreCase(p.column))))

  /** Looks for the keys that the partitions of the slice do not have in the other partitions. Those
    * are not read when the slice partitions have every key.
    *
    * @param keys
    *   the key column of every row of the slice
    * @param table
    *   the destination
    * @param here
    *   the partitions of the slice, over the alias `target`
    * @param sameKey
    *   how `source` and `target` keys are compared
    */
  def find(
      keys: DataFrame,
      keyCount: Long,
      table: DataFrame,
      key: String,
      partitions: Seq[PartitionValues],
      here: Column,
      sameKey: Column,
      broadcastRows: Long
  ): Option[Found] = {
    val elsewhere = not(coalesce(here, lit(false)))
    // Without files outside the slice there is nothing to find, which the log of the table tells.
    // A destination that lists no files at all is searched.
    if (table.as("target").where(elsewhere).inputFiles.isEmpty && table.inputFiles.nonEmpty)
      None
    else search(keys, keyCount, table, key, partitions, here, elsewhere, sameKey, broadcastRows)
  }

  private def search(
      keys: DataFrame,
      keyCount: Long,
      table: DataFrame,
      key: String,
      partitions: Seq[PartitionValues],
      here: Column,
      elsewhere: Column,
      sameKey: Column,
      broadcastRows: Long
  ): Option[Found] = {
    val source = keys.as("source")
    val columns = (key +: partitions.map(_.column)).distinct.map(c => col(s"target.${quoted(c)}"))
    def rows(where: Column): DataFrame = table.as("target").where(where).select(columns: _*)
    val small = keyCount <= broadcastRows
    def hint(df: DataFrame): DataFrame = if (small) broadcast(df) else df
    // The rows that have a key of the slice.
    def ofSlice(stored: DataFrame): DataFrame =
      stored.as("target").join(hint(keys).as("source"), sameKey, "left_semi")

    val unseen = source.join(hint(ofSlice(rows(here))).as("target"), sameKey, "left_anti")
    // An empty broadcast lets AQE drop the read of the other partitions. A shuffle join reads
    // both sides, so a large slice counts first, and so does a session without AQE.
    val countFirst =
      !small || !table.sparkSession.conf.get("spark.sql.adaptive.enabled", "true").toBoolean
    if (countFirst) unseen.persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val unseenCount = if (countFirst) unseen.count() else keyCount
      val few = unseenCount <= broadcastRows
      // Most loads bring new keys and move none. One row is enough to tell, and it saves the
      // shuffles of the count below. A large lookup shuffles anyway and goes straight to it.
      def noneStored: Boolean = rows(elsewhere)
        .as("target")
        .join(broadcast(unseen).as("source"), sameKey, "left_semi")
        .limit(1)
        .collect()
        .isEmpty
      if (unseenCount == 0 || (few && noneStored)) None
      else {
        // A delivered key can be in the slice more than once, its stored rows count once.
        val once   = unseen.distinct()
        val lookup = if (few) broadcast(once) else once
        val partition = struct(partitions.map(p => col(s"target.${quoted(p.column)}")): _*)
        // Per key its number of rows and, when that is one, the partition of the row. Then per
        // partition, so that the driver gets no list of keys.
        val stored = rows(elsewhere)
          .as("target")
          .join(lookup.as("source"), sameKey)
          .groupBy(col(s"source.${quoted(key)}"))
          .agg(count(lit(1)).as("__dlf_rows"), first(partition).as("__dlf_partition"))
          .groupBy("__dlf_partition")
          .agg(count(when(col("__dlf_rows") > 1, lit(1))).as("__dlf_repeated"))
          .select(col("__dlf_partition.*"), col("__dlf_repeated"))
          .collect()
        val repeated = stored.map(_.getLong(partitions.size)).sum
        if (stored.isEmpty) None
        else if (repeated > 0) Some(Found(partitions, Set.empty, repeated))
        else {
          val found = values(partitions, stored)
          val widened = partitions.zip(found).map { case (slice, old) => slice.plus(old) }
          val inReach = PartitionCondition(widened, table.schema).fold(elsewhere)(elsewhere && _)
          // A moved key has no row here, so a key found on both sides is one to leave alone.
          val kept = source
            .join(hint(ofSlice(rows(inReach))).as("target"), sameKey, "left_semi")
            .join(hint(ofSlice(rows(here))).as("target"), sameKey, "left_semi")
            .select(col(s"source.${quoted(key)}").cast(StringType))
            .distinct()
            .collect()
            .map(_.getString(0))
            .toSet
          Some(Found(widened, kept))
        }
      }
    } finally
      if (countFirst) {
        unseen.unpersist()
        ()
      }
  }

  private def values(partitions: Seq[PartitionValues], stored: Array[Row]): Seq[PartitionValues] =
    partitions.zipWithIndex.map { case (p, i) =>
      PartitionValues(
        p.column,
        stored.toSeq.filterNot(_.isNullAt(i)).map(_.get(i)).distinct,
        stored.exists(_.isNullAt(i))
      )
    }
}
