package datalake.processing

import datalake.metadata.OutputLocation
import org.apache.spark.sql.{ Column, DataFrame, Row }
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel

/** Keys of a slice whose row is stored in a partition that the slice does not have. */
private[processing] object MovedKeys {

  import HistoricClassification.quoted

  /** The largest number of unknown keys of which the rows elsewhere are collected to the driver,
    * so that the other partitions are read once.
    */
  val CollectedKeys: Long = 100000L

  /** A load warns when the keys that move are more than this share of its records, */
  val WarnedShare: Double = 0.5

  /** and at least this many. */
  val WarnedMoves: Long = 100L

  private val RowKey = "__dlf_key"

  /** The warning of a load in which many records move. Keys that are not unique over the
    * partitions look the same, and lose or close the row of another record.
    *
    * @param moving
    *   the number of keys that move
    * @param records
    *   the number of records of the slice
    * @param warnedMoves
    *   the number of moving keys from which the load can warn
    */
  def manyMoving(
      moving: Long,
      records: Long,
      destination: OutputLocation,
      warnedMoves: Long
  ): Option[String] =
    if (moving >= warnedMoves && moving > records * WarnedShare)
      Some(
        s"$moving key(s) of the $records record(s) of the slice move to another partition in " +
          s"$destination, and their row in the old partition is no longer current. That is " +
          "right when records change partition. If the same key in another partition is another " +
          "record, make the partition column a \"businesskey\". A key that the source delivers " +
          "has to differ per partition itself."
      )
    else None

  /** @param partitions
    *   the partitions of the slice and of the rows of the moved keys
    * @param kept
    *   keys, as text, with a row in the partitions of the slice and another one in `partitions`
    *   outside those. That other row is not theirs to match.
    * @param moving
    *   the number of keys that have their row outside the partitions of the slice only
    * @param repeated
    *   the number of keys that have no row in the partitions of the slice and several outside them.
    *   With any of those the load has to stop, and `kept` is not looked up.
    * @param counted
    *   false when the search stopped before it had every row, `repeated` is then a lower bound
    */
  final case class Found(
      partitions: Seq[PartitionValues],
      kept: Set[String],
      moving: Long = 0,
      repeated: Long = 0,
      counted: Boolean = true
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
    * @param keyCount
    *   the number of rows of `keys`, or more. Never less than the number of distinct keys: the one
    *   pass stops a load on more stored rows than this.
    * @param table
    *   the destination
    * @param key
    *   the name of the key column
    * @param partitions
    *   the partitions of the slice
    * @param here
    *   the partitions of the slice, over the alias `target`
    * @param sameKey
    *   how `source` and `target` keys are compared
    * @param broadcastRows
    *   the largest number of rows or keys that is broadcast
    * @param searched
    *   runs when a search was made and the load goes on, with the number of keys that move
    * @param collectedKeys
    *   the largest number of unknown keys that is looked up in one pass
    */
  def find(
      keys: DataFrame,
      keyCount: Long,
      table: DataFrame,
      key: String,
      partitions: Seq[PartitionValues],
      here: Column,
      sameKey: Column,
      broadcastRows: Long,
      searched: Long => Unit = _ => (),
      collectedKeys: Long = CollectedKeys
  ): Option[Found] = {
    val elsewhere = not(coalesce(here, lit(false)))
    // Without files outside the slice there is nothing to find, which the log of the table tells.
    // A destination that lists no files at all is searched.
    if (table.as("target").where(elsewhere).inputFiles.isEmpty && table.inputFiles.nonEmpty)
      None
    else {
      val found = search(
        keys,
        keyCount,
        table,
        key,
        partitions,
        here,
        elsewhere,
        sameKey,
        broadcastRows,
        collectedKeys
      )
      // A load that stops has its own message.
      if (found.forall(_.repeated == 0)) searched(found.fold(0L)(_.moving))
      found
    }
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
      broadcastRows: Long,
      collectedKeys: Long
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

      // The other partitions of the moved keys come into reach, but for the keys that are kept.
      def move(stored: Array[Row], moving: Long): Found = {
        val found   = values(partitions, stored)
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
        Found(widened, kept, moving)
      }

      // One pass over the other partitions, that stops at one row more than there are keys: a
      // semi join gives every stored row once, so then a key has several rows. Fewer rows are all
      // of them.
      def collected: Option[Found] = {
        val lookup           = if (few) broadcast(unseen) else unseen
        val partitionColumns = partitions.map(p => col(s"target.${quoted(p.column)}"))
        val stored = rows(elsewhere)
          .as("target")
          .join(lookup.as("source"), sameKey, "left_semi")
          .select(partitionColumns :+ col(s"target.${quoted(key)}").as(RowKey): _*)
          .limit(unseenCount.toInt + 1)
          .collect()
        if (stored.isEmpty) None
        else if (stored.length > unseenCount)
          Some(Found(partitions, Set.empty, repeated = 1, counted = false))
        else {
          val perKey   = stored.groupBy(_.get(partitions.size))
          val repeated = perKey.values.count(_.length > 1)
          if (repeated > 0) Some(Found(partitions, Set.empty, repeated = repeated))
          else Some(move(stored, perKey.size))
        }
      }

      def grouped: Option[Found] = {
        // Most loads bring new keys and move none. One row is enough to tell, and it saves the
        // shuffles of the count below. A large lookup shuffles anyway and goes straight to it.
        def noneStored: Boolean = rows(elsewhere)
          .as("target")
          .join(broadcast(unseen).as("source"), sameKey, "left_semi")
          .limit(1)
          .collect()
          .isEmpty
        if (few && noneStored) None
        else {
          // A delivered key can be in the slice more than once, its stored rows count once.
          val once      = unseen.distinct()
          val lookup    = if (few) broadcast(once) else once
          val partition = struct(partitions.map(p => col(s"target.${quoted(p.column)}")): _*)
          // Per key its number of rows and, when that is one, the partition of the row. Then per
          // partition, so that the driver gets no list of keys.
          val stored = rows(elsewhere)
            .as("target")
            .join(lookup.as("source"), sameKey)
            .groupBy(col(s"source.${quoted(key)}"))
            .agg(count(lit(1)).as("__dlf_rows"), first(partition).as("__dlf_partition"))
            .groupBy("__dlf_partition")
            .agg(
              count(when(col("__dlf_rows") > 1, lit(1))).as("__dlf_repeated"),
              count(lit(1)).as("__dlf_keys")
            )
            .select(col("__dlf_partition.*"), col("__dlf_repeated"), col("__dlf_keys"))
            .collect()
          val repeated = stored.map(_.getLong(partitions.size)).sum
          if (stored.isEmpty) None
          else if (repeated > 0) Some(Found(partitions, Set.empty, repeated = repeated))
          else Some(move(stored, stored.map(_.getLong(partitions.size + 1)).sum))
        }
      }

      if (unseenCount == 0) None
      else if (unseenCount <= collectedKeys && comparable(keys.schema, table.schema, key)) collected
      else grouped
    } finally
      if (countFirst) {
        unseen.unpersist()
        ()
      }
  }

  // Whether stored keys are equal for Spark exactly when they are for the driver, and a key of the
  // slice is compared without a cast. A collation or a cast can give one key of the slice two
  // stored values.
  private def comparable(keys: StructType, table: StructType, key: String): Boolean = {
    def typeOf(schema: StructType) =
      schema.fields.find(_.name.equalsIgnoreCase(key)).map(_.dataType)
    typeOf(keys).exists {
      case t @ (StringType | ByteType | ShortType | IntegerType | LongType | DateType) =>
        typeOf(table).contains(t)
      case t: DecimalType => typeOf(table).contains(t)
      case _              => false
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
