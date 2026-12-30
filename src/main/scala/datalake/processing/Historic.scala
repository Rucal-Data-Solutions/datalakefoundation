package datalake.processing

import datalake.metadata._
import datalake.core.implicits._
import datalake.log.{ DatalakeLogManager, ProcessingSummary }

import org.apache.spark.sql.{ Column, DataFrame, SparkSession }
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.StreamingQuery

import io.delta.tables._

/** SCD Type 2. A load on an existing destination classifies the keys of the slice first and then
  * writes them in one merge. A key that arrives in another partition takes its current row with it;
  * with `move_keys` false a row is its key and its partition: only the partitions of the slice are
  * looked at, and a slice row is compared with the current row in its own partition.
  */
final object Historic extends ProcessStrategy {

  import HistoricClassification._

  def Process(
      processing: Processing
  )(implicit spark: SparkSession): Option[StreamingQuery] =
    run(processing)

  /** @param beforeMerge
    *   runs between classifying and merging
    * @param broadcastRows
    *   the largest number of rows or keys that is broadcast
    */
  private[processing] def run(
      processing: Processing,
      beforeMerge: () => Unit = () => (),
      broadcastRows: Long = BroadcastKeys
  )(implicit spark: SparkSession): Option[StreamingQuery] = {
    implicit val env: Environment = processing.environment

    // Read first, so that a wrong value fails before anything is written, a first load and the
    // hash conversion included.
    val moveKeys   = processing.moveKeys
    val isFirstRun = this.isFirstRun(processing.destination)

    if (isFirstRun) {
      logger.info("Diverting to full load (First Run)")
      val (delivered, records) = Full.fullLoad(processing)
      // An empty slice stores no hash, and a delivered one is not ours to mark.
      if (!delivered && records > 0) HashMigration.mark(processing.destination)
    } else {
      logger.debug("Incremental load (Subsequent Runs)")
      val silver = open(processing.destination).toDF.schema
      val marker = HashMigration.marker(processing.destination)
      var keyDelivered = false
      processing.withHashedSource(
        Some(silver),
        () => HashMigration.checkFormat(processing.destination, marker),
        found => keyDelivered = found
      ) { (source, delivered, partitions) =>
        load(
          processing,
          source,
          delivered,
          moveKeys,
          keyDelivered,
          marker,
          partitions,
          beforeMerge,
          broadcastRows
        )
      }
    }
    None
  }

  private def open(destination: OutputLocation): DeltaTable =
    destination match {
      case PathLocation(path)   => DeltaTable.forPath(path)
      case TableLocation(table) => DeltaTable.forName(table)
    }

  private def load(
      processing: Processing,
      datalake_source: DatalakeSource,
      delivered: Boolean,
      moveKeys: Boolean,
      keyDelivered: Boolean,
      marker: Option[String],
      partitions: Seq[PartitionValues],
      beforeMerge: () => Unit,
      broadcastRows: Long
  )(implicit spark: SparkSession): Unit = {
    implicit val env: Environment = processing.environment

    val source: DataFrame = datalake_source.source_df
    val recordCount = source.count()

    def report(inserted: Long, updated: Long, deleted: Long): Unit =
      DatalakeLogManager.logSummary(
        logger,
        ProcessingSummary(
          recordsInSlice = recordCount,
          inserted = inserted,
          updated = updated,
          deleted = deleted,
          unchanged = recordCount - inserted - updated,
          durationMs = System.currentTimeMillis() - processing.startTimeMs,
          entityId = Some(processing.entity_id.toString)
        )
      )

    val silver = open(processing.destination).toDF.schema
    val evolves = spark.conf
      .get("spark.databricks.delta.schema.autoMerge.enabled", "false")
      .toBoolean
    val schemaChanges = source.datalakeSchemaCompare(silver)
    if (schemaChanges.nonEmpty) {
      logger.warn("Schema changes detected during Historic processing:")
      schemaChanges.foreach(change => logger.warn(s"  ${change.toString}"))
    }
    // Before anything is written, the hash conversion included.
    if (!evolves) HistoricSource.requireColumns(source.schema, silver, processing.destination)

    // An empty slice has no keys, and no watermark that a delete window could end at.
    if (recordCount == 0) {
      report(0, 0, 0)
      return
    }

    val businessKeys = processing.getEntity.Columns("businesskey").map(_.Name)
    val identity = PartitionIdentity(
      moveKeys,
      partitions,
      businessKeys,
      keyDelivered,
      silver,
      s"${env.SystemFieldPrefix}deleted"
    )

    identity
      .unreachableDeletes(
        partitions,
        source.filter(col(s"${env.SystemFieldPrefix}deleted") === true).count()
      )
      .foreach(logger.warn(_))

    if (marker.isEmpty && !delivered) HashMigration.convert(processing)

    val pk = processing.primaryKeyColumnName
    val hash = s"${env.SystemFieldPrefix}SourceHash"
    // Keys are compared in the type of the destination, a delivered key can have another one. It
    // is written as delivered, so that a value that does not fit still fails: try_cast makes it
    // null here, which matches no row, where a cast could cut it to the key of another row.
    val keyValue: Column =
      silver.find(_.name.equalsIgnoreCase(pk)).map(_.dataType) match {
        case Some(stored) if stored != source.schema(pk).dataType =>
          col(quoted(pk)).try_cast(stored)
        case _ => col(quoted(pk))
      }

    // The watermark window of the slice, in which keys that it does not have are deleted.
    val window: Option[Column] =
      if (processing.inferDeletesFromMissing)
        watermarkWindowCondition(
          processing,
          datalake_source.current_watermark_values,
          datalake_source.watermark_values,
          open(processing.destination).toDF
        )
      else None
    val inSlice = PartitionCondition(partitions, silver)
    val isCurrent = col(s"target.${quoted(env.SystemFieldPrefix + "IsCurrent")}") === lit(true)

    // Also returns the table that was read, and what was compared.
    def classified(): (DeltaTable, Classification, DataFrame, DataFrame) = {
      val table = open(processing.destination)
      val current = table.toDF.as("target").where(inSlice.fold(isCurrent)(isCurrent && _))
      val differs =
        if (delivered) !(col(StoredHash) <=> col(SliceHash))
        else HashMigration.changed(col(StoredHash), col(SliceHash), col(Key).isNotNull)
      val sliceKeys = source.select(
        Seq(keyValue.as(Key), col(quoted(hash)).as(SliceHash)) ++ identity.sliceColumns: _*
      )
      val classification = classify(
        sliceKeys,
        recordCount,
        current,
        pk,
        hash,
        window,
        differs,
        broadcastRows,
        identity
      )
      (table, classification, sliceKeys, current)
    }

    val (table, inPartitions, sliceKeys, current) =
      if (delivered) classified()
      else HashMigration.convertingOnStop(processing)(() => classified())

    val canMove = MovedKeys.canMove(partitions, businessKeys, keyDelivered)

    val classification = inSlice match {
      case Some(here) if moveKeys && canMove && inPartitions.counts.keys(New) > 0 =>
        val elsewhere =
          table.toDF.as("target").where(isCurrent && not(coalesce(here, lit(false))))
        val started = System.nanoTime()
        val moved =
          findMoved(inPartitions, elsewhere, pk, partitions.map(_.column), broadcastRows)
        logger.info(
          "Checked for keys outside the partitions of the slice in " +
            s"${(System.nanoTime() - started) / 1000000} ms, " +
            s"${moved.counts.keys(Moved, MovedRepair)} key(s) move."
        )
        moved
      case _ => inPartitions
    }

    try {
      val tally = classification.counts

      // A row that the destination holds once can only be given one new version.
      val repeatedKeys = tally.repeatedKeys
      if (repeatedKeys > 0)
        throw DuplicateBusinesskeyException(
          s"The slice holds more than one row for $repeatedKeys key(s) that " +
            s"${processing.destination} has already, can't continue. Nothing was written."
        )

      // A computed key twice in a slice fails before this, a delivered one does not.
      val hitTwice =
        if (identity.nonEmpty && keyDelivered)
          rowsHitTwice(
            classification,
            sliceKeys,
            current,
            pk,
            identity,
            recordCount <= broadcastRows
          )
        else 0L
      if (hitTwice > 0)
        throw DuplicateBusinesskeyException(
          s"The slice holds more than one record for $hitTwice row(s) of " +
            s"${processing.destination}, can't continue. Nothing was written."
        )

      val repaired = tally.keys(Repair, MovedRepair)
      if (repaired > 0)
        logger.warn(
          s"$repaired keys had more than one current row in ${processing.destination}. All of " +
            "them are closed and one new version is added."
        )

      val toWrite = tally.keys(New, Changed, Repair, Moved, MovedRepair)
      if (toWrite > 0 || tally.deleted > 0) {
        val staged = HistoricSource(
          source,
          silver,
          classification,
          keyValue,
          hash,
          evolves,
          window.isDefined,
          broadcastRows,
          identity
        )
        val moved = classification.moved
        val withMoved = partitions.map { p =>
          moved.find(_.column == p.column).fold(p)(p.plus)
        }
        beforeMerge()
        HistoricMerge(
          table,
          staged,
          processing.destination,
          pk,
          env.SystemFieldPrefix,
          processing.processingTime,
          PartitionCondition(withMoved, silver),
          inSlice,
          moved.nonEmpty,
          window.map(w => (Seq(w, isCurrent) ++ inSlice).reduce(_ && _)),
          identity
        )
      } else logger.info("Nothing to change, no commit")

      report(
        tally.sliceRows(New),
        tally.sliceRows(Changed, Repair, Moved, MovedRepair),
        tally.deleted
      )
    } finally classification.release()
  }
}
