package datalake.processing

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{ DataFrame, Column, Row, SaveMode }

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
  )(implicit spark: SparkSession): Option[StreamingQuery] = {
    implicit val env:Environment = processing.environment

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
      processing.withHashedSource(Some(silver))((source, _) => load(processing, source))
    }
  }

  private def load(processing: Processing, datalake_source: DatalakeSource)(implicit
      spark: SparkSession
  ): Option[StreamingQuery] = {
    implicit val env: Environment = processing.environment

    val source: DataFrame = datalake_source.source_df
    val recordCount = source.count()
    

    val partition_values: Array[String] = datalake_source.partition_columns match {
      case Some(part) => part.toArray.map(c => s"target.${c._1} IN(${c._2.toString()})")
      case None => Array.empty[String]
    }

    def destinationTable(): DeltaTable = processing.destination match {
      case PathLocation(path) => DeltaTable.forPath(path)
      case TableLocation(table) => DeltaTable.forName(table)
    }
    val deltaTable = destinationTable()
    val explicit_partFilter = partition_values.mkString(" AND ")
    val partitionFilterColumn = if (partition_values.nonEmpty) Some(expr(explicit_partFilter)) else None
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
          partitionFilterColumn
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
        col(s"target.${processing.primaryKeyColumnName}") ===
          col(s"source.${processing.primaryKeyColumnName}"),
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
    val mergeBuilder = deltaTable
      .as("target")
      .merge(
        source.as("source"),
          f"source.${processing.primaryKeyColumnName} = target.${processing.primaryKeyColumnName}" +
          (if (partition_values.nonEmpty) s" AND $explicit_partFilter" else "")
      )
      .whenMatched(s"$sourceDeleted AND NOT ($targetDeleted)")
      .update(Map(s"${env.SystemFieldPrefix}deleted" -> lit(true), s"${env.SystemFieldPrefix}lastSeen" -> col(s"source.${env.SystemFieldPrefix}lastSeen")))
      // Deletes are left out: they often carry only the key, and would empty the row.
      .whenMatched(s"NOT ($sourceDeleted) AND (NOT ($sameHash) OR $targetDeleted)")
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
