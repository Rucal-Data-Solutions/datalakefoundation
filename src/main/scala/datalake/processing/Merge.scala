package datalake.processing

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{ DataFrame, Column, Row, SaveMode }
import org.apache.spark.sql.expressions.UserDefinedFunction

import java.util.TimeZone
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import java.sql.Timestamp

import io.delta.tables._

import org.apache.spark.sql.streaming.StreamingQuery

import datalake.core._
import datalake.core.implicits._
import datalake.metadata._
import datalake.log.{DatalakeLogManager, ProcessingSummary}

final object Merge extends ProcessStrategy {

  def Process(
      processing: Processing
  )(implicit spark: SparkSession): Option[StreamingQuery] =
    run(processing)

  /** @param broadcastRows
    *   the largest number of rows or keys that is broadcast
    * @param collectedKeys
    *   the largest number of unknown keys that is looked up elsewhere in one pass
    */
  private[processing] def run(
      processing: Processing,
      broadcastRows: Long = HistoricClassification.BroadcastKeys,
      collectedKeys: Long = MovedKeys.CollectedKeys
  )(implicit spark: SparkSession): Option[StreamingQuery] = {
    implicit val env:Environment = processing.environment

    // Read first, so that a wrong value also fails the first run.
    val moveKeys = processing.moveKeys
    val isFirstRun = this.isFirstRun(processing.destination)

    if (isFirstRun) {
      logger.info("Diverting to full load (First Run)")
      Full.Process(processing)
      None
    } else {
      val silver = processing.destination match {
        case PathLocation(path) => DeltaTable.forPath(path).toDF.schema
        case TableLocation(table) => DeltaTable.forName(table).toDF.schema
      }
      var keyDelivered = false
      processing.withHashedSource(Some(silver), deliveredKey = found => keyDelivered = found) {
        (source, _, partitions) =>
          load(
            processing,
            source,
            partitions,
            silver,
            moveKeys,
            keyDelivered,
            broadcastRows,
            collectedKeys
          )
      }
    }
  }

  // A function, so that a long list of keys does not end up in the plan and the commit.
  private def isOneOf(keys: Set[String]): UserDefinedFunction =
    udf((key: String) => keys.contains(key))

  private def load(
      processing: Processing,
      datalake_source: DatalakeSource,
      partitions: Seq[PartitionValues],
      silver: StructType,
      moveKeys: Boolean,
      keyDelivered: Boolean,
      broadcastRows: Long,
      collectedKeys: Long
  )(implicit
      spark: SparkSession
  ): Option[StreamingQuery] = {
    implicit val env: Environment = processing.environment

    val source: DataFrame = datalake_source.source_df
    val recordCount = source.count()
    

    def destinationTable(): DeltaTable = processing.destination match {
      case PathLocation(path) => DeltaTable.forPath(path)
      case TableLocation(table) => DeltaTable.forName(table)
    }
    val deltaTable = destinationTable()
    val partitionFilterColumn = PartitionCondition(partitions, silver)
    val sameKey =
      expr(s"source.${processing.primaryKeyColumnName} = target.${processing.primaryKeyColumnName}")

    val businessKeys = processing.getEntity.Columns("businesskey").map(_.Name)
    val moved = partitionFilterColumn
      .filter(_ => moveKeys)
      .filter(_ => MovedKeys.canMove(partitions, businessKeys, keyDelivered))
      .flatMap { here =>
        val started = System.nanoTime()
        MovedKeys.find(
          source.select(col(HistoricClassification.quoted(processing.primaryKeyColumnName))),
          recordCount,
          deltaTable.toDF,
          processing.primaryKeyColumnName,
          partitions,
          here,
          sameKey,
          broadcastRows,
          moving =>
            logger.info(
              "Checked for keys outside the partitions of the slice in " +
                s"${(System.nanoTime() - started) / 1000000} ms, $moving key(s) move."
            ),
          collectedKeys
        )
      }
    // Moving such a key would overwrite every one of its rows with the same content.
    moved.filter(_.repeated > 0).foreach { m =>
      // A search that stopped early does not know how many keys there are.
      val keys =
        if (m.counted) s"${m.repeated} key(s) of the slice have"
        else "At least one key of the slice has"
      throw RepeatedKeyException(
        s"$keys no row in the partitions of the slice and " +
          s"more than one row outside them in ${processing.destination}. Nothing was written. " +
          "Remove the extra rows, or set \"move_keys\" to false in the settings of the entity " +
          "to keep a row per partition."
      )
    }
    // The partitions of the slice and of the rows that are to move.
    val reach = moved.fold(partitionFilterColumn)(m => PartitionCondition(m.partitions, silver))
    // Outside the slice, a key that has its row in the slice does not match its other row.
    val inReach: Option[Column] = moved.filter(_.kept.nonEmpty) match {
      case Some(m) =>
        logger.warn(
          s"${m.kept.size} keys have a row in a partition of the slice and another one elsewhere " +
            s"in ${processing.destination}. The other row is left as it is."
        )
        val own = col(s"source.${processing.primaryKeyColumnName}").cast(StringType)
        for (all <- reach; here <- partitionFilterColumn)
          yield all && (coalesce(here, lit(false)) || !isOneOf(m.kept)(own))
      case None => reach
    }
    val rowIdentity = PartitionIdentity(
      moveKeys,
      partitions,
      businessKeys,
      keyDelivered,
      silver,
      s"${env.SystemFieldPrefix}deleted"
    )
    val matching =
      (inReach.toSeq ++ rowIdentity.matches("source", "target")).foldLeft(sameKey)(_ && _)
    // Build the watermark window condition to scope delete detection
    // This creates a filter like: target.watermark_col >= previousValue AND target.watermark_col <= currentValue
    val watermarkCondition = watermarkWindowCondition(
      processing,
      datalake_source.current_watermark_values,
      datalake_source.watermark_values,
      deltaTable.toDF
    )

    // inferDeletesFromMissing: Automatically soft-delete records that exist in the target
    // but are missing from the source slice, within the watermark window.
    //
    // How it works:
    // 1. The watermark defines the window of data we expect in this slice
    // 2. Any target records in that window that don't match source records are considered deleted
    // 3. Uses whenNotMatchedBySource to find target-only records
    //
    // Safety filters applied:
    // - Watermark window: Only considers records in the expected data range
    // - Partition filter: Only considers records in partitions present in the source
    // - Not already deleted: Avoids repeatedly updating already-deleted records
    //
    // Edge cases to be aware of:
    // - First run: No previous watermark, so no deletes will be inferred (safe default)
    // - NULL watermarks: Records with NULL in watermark columns won't be considered
    // - Gaps in processing: Large gaps between previous and current watermarks may miss deletes
    val deleteCondition =
      if (processing.inferDeletesFromMissing) {
        watermarkCondition.map { wmCondition =>
          // Only mark records as deleted if they're not already deleted
          val notAlreadyDeleted = col(s"target.${env.SystemFieldPrefix}deleted") === lit(false)
          val withPartition = partitionFilterColumn.map(wmCondition && _).getOrElse(wmCondition)
          withPartition && notAlreadyDeleted
        }
      } else None

    val schemaChanges = source.datalakeSchemaCompare(deltaTable.toDF.schema)
    if (schemaChanges.nonEmpty) {
      logger.warn(s"Schema changes detected during Merge processing:")
      schemaChanges.foreach(change => logger.warn(s"  ${change.toString}"))
    }

    // Count soft deletes from source alone (no join needed)
    val softDeletes = source.filter(col(s"${env.SystemFieldPrefix}deleted") === true).count()
    rowIdentity.unreachableDeletes(partitions, softDeletes).foreach(logger.warn(_))

    // A destination without the deleted column gets it from the merge, with schema evolution on.
    def hasDeletedColumn(table: DataFrame): Boolean =
      table.columns.exists(_.equalsIgnoreCase(s"${env.SystemFieldPrefix}deleted"))

    // The rows that are marked as deleted with the time of this run. The partition filter limits
    // what is read. File statistics only help when they cover the filtered columns, by default
    // Delta keeps them for the first 32.
    def markedDeleted(select: DataFrame => DataFrame = identity): Long = {
      // Resolved again: the merge can have added the column.
      val target = destinationTable().toDF.as("target")
      if (!hasDeletedColumn(target)) 0L
      else
        select(
          reach
            .fold(target)(target.filter)
            .filter(
              col(s"target.${env.SystemFieldPrefix}deleted") === true &&
              col(s"target.${env.SystemFieldPrefix}lastSeen") ===
                to_timestamp(lit(processing.processingTime))
            )
        ).count()
    }
    // Marked rows that the slice delivers as not deleted are restored by the merge.
    def notRestored(marked: DataFrame): DataFrame =
      marked.join(
        source
          .filter(!(col(s"${env.SystemFieldPrefix}deleted") <=> true))
          .as("source"),
        matching,
        "left_anti"
      )
    val mayDelete = softDeletes > 0 || deleteCondition.isDefined
    // A processing time that was passed in can be the one of an earlier run.
    val markedBefore =
      if (mayDelete && processing.processingTimeSupplied) markedDeleted(notRestored) else 0L

    logger.debug("Starting Merge operation")
    
    // Null-safe, a missing hash on one side is a difference too.
    val hash = s"${env.SystemFieldPrefix}SourceHash"
    val sameHash = s"source.$hash <=> target.$hash"
    val sourceDeleted = s"source.${env.SystemFieldPrefix}deleted <=> true"
    // Without the column no row of the destination is deleted.
    val targetDeleted =
      if (hasDeletedColumn(deltaTable.toDF)) s"target.${env.SystemFieldPrefix}deleted <=> true"
      else "false"
    // A matched row that no clause takes is not written: unchanged rows, and deletes of rows
    // that are deleted already.
    val changed = expr(s"NOT ($sameHash) OR $targetDeleted")
    // A row outside the slice has moved, also when a delivered hash stayed the same.
    val toUpdate = partitionFilterColumn
      .filter(_ => moved.isDefined)
      .fold(changed)(here => changed || !coalesce(here, lit(false)))
    val mergeBuilder = deltaTable
      .as("target")
      .merge(source.as("source"), matching)
      .whenMatched(s"$sourceDeleted AND NOT ($targetDeleted)")
      .update(Map(s"${env.SystemFieldPrefix}deleted" -> lit(true), s"${env.SystemFieldPrefix}lastSeen" -> col(s"source.${env.SystemFieldPrefix}lastSeen")))
      // Deletes are left out: they often carry only the key, and would empty the row.
      .whenMatched(expr(s"NOT ($sourceDeleted)") && toUpdate)
      .updateAll()
      .whenNotMatched(s"source.${env.SystemFieldPrefix}deleted = false")
      .insertAll()

    // Add the delete condition handling
    val mergeWithDeletes = deleteCondition match {
      case Some(cond) =>
        mergeBuilder.whenNotMatchedBySource(cond).update(
          Map(
            s"${env.SystemFieldPrefix}deleted" -> lit(true),
            s"${env.SystemFieldPrefix}lastSeen" -> to_timestamp(lit(processing.processingTime))
          )
        )
      case None => mergeBuilder
    }

    // Delta 4.0 returns metrics DataFrame directly from execute()
    val mergeMetrics = mergeWithDeletes.execute()
    val metricsRow = mergeMetrics.first()
    val inserted = metricsRow.getAs[Long]("num_inserted_rows")

    // Delta counts applied and inferred deletes as updates too. Every other source record that
    // is not a delete was inserted, updated or left as it was.
    val updatedRows = metricsRow.getAs[Long]("num_updated_rows")
    val appliedDeletes =
      if (mayDelete && updatedRows > 0) markedDeleted() - markedBefore else 0L
    val updated = updatedRows - appliedDeletes
    val unchanged = recordCount - inserted - updated - softDeletes

    val summary = ProcessingSummary(
      recordsInSlice = recordCount,
      inserted = inserted,
      updated = updated,
      deleted = softDeletes,
      unchanged = unchanged,
      touched = 0,
      durationMs = System.currentTimeMillis() - processing.startTimeMs,
      entityId = Some(processing.entity_id.toString),
      sliceFile = None
    )
    DatalakeLogManager.logSummary(logger, summary)
    None
  }
}
