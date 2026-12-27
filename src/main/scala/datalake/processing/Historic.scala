package datalake.processing

import datalake.metadata._
import datalake.core.implicits._
import datalake.log.{DatalakeLogManager, ProcessingSummary}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{ DataFrame, Column, SaveMode }
import org.apache.spark.sql.streaming.StreamingQuery

import io.delta.tables._

final object Historic extends ProcessStrategy {

  def Process(
      processing: Processing
  )(implicit spark: SparkSession): Option[StreamingQuery] = {
    implicit val env:Environment = processing.environment

    val isFirstRun = this.isFirstRun(processing.destination)

    if (isFirstRun) {
      logger.info("Diverting to full load (First Run)")
      val (delivered, records) = Full.fullLoad(processing)
      // An empty slice stores no hash, and a delivered one is not ours to mark.
      if (!delivered && records > 0) HashMigration.mark(processing.destination)
      None
    } else {
      logger.debug("Incremental load (Subsequent Runs)")
      val silver = processing.destination match {
        case PathLocation(path) => DeltaTable.forPath(path).toDF.schema
        case TableLocation(table) => DeltaTable.forName(table).toDF.schema
      }
      val marker = HashMigration.marker(processing.destination)
      processing.withHashedSource(
        Some(silver),
        () => HashMigration.checkFormat(processing.destination, marker)
      )((source, delivered) => load(processing, source, delivered, marker))
    }
  }

  private def load(
      processing: Processing,
      datalake_source: DatalakeSource,
      delivered: Boolean,
      marker: Option[String]
  )(implicit spark: SparkSession): Option[StreamingQuery] = {
    implicit val env: Environment = processing.environment

    val source: DataFrame = datalake_source.source_df
    val recordCount = source.count()

    val partition_filters: Array[String] = datalake_source.partition_columns match {
      case Some(part) => part.toArray.map(c => s"target.${c._1} IN(${c._2.toString()})")
      case None => Array.empty[String]
    }
    
    if (marker.isEmpty && !delivered && recordCount > 0) HashMigration.convert(processing)

    val explicit_partFilter = partition_filters.mkString(" AND ")
    val partitionFilterColumn = if (partition_filters.nonEmpty) Some(expr(explicit_partFilter)) else None
    val hash = s"${env.SystemFieldPrefix}SourceHash"
    val stored = col(s"target.`$hash`")
    val calculated = col(s"source.`$hash`")
    // Delta evaluates the condition for rows the slice does not match too, and closed versions
    // keep the hash they were stored with. The merge condition already matches current rows only,
    // IsCurrent is repeated so that a change there can never let a closed version stop the merge.
    val closes =
      if (delivered) !(stored <=> calculated)
      else
        HashMigration.changed(
          stored,
          calculated,
          coalesce(col(s"target.`${env.SystemFieldPrefix}IsCurrent`"), lit(false)) &&
            col(s"source.`${processing.primaryKeyColumnName}`").isNotNull
        )

    // Closes changed versions and inserts new keys. Built from scratch for every attempt. Execute
    // it before computing new version rows, so the target reflects closed records.
    // Also returns whether this attempt infers deletes.
    def merge(): (DeltaTable, DataFrame, Boolean) = {
      val deltaTable = processing.destination match {
        case PathLocation(path) => DeltaTable.forPath(path)
        case TableLocation(table) => DeltaTable.forName(table)
      }
      // Build the watermark window condition to scope delete detection
      val watermarkCondition = watermarkWindowCondition(
        processing,
        datalake_source.current_watermark_values,
        datalake_source.watermark_values,
        deltaTable.toDF
      )

      // inferDeletesFromMissing for SCD Type 2: Mark current records as deleted if missing from source
      // Similar to Merge strategy, but only operates on current versions (IsCurrent=true)
      // When a record is marked deleted, both deleted=true AND IsCurrent=false are set,
      // which prevents it from being updated again on subsequent runs
      val deleteCondition =
        if (processing.inferDeletesFromMissing) {
          watermarkCondition.map { wmCondition =>
            // IsCurrent=true ensures we only operate on current versions, not historical records
            // This also excludes already-deleted records since they have IsCurrent=false
            val isCurrentFilter = col(s"target.${env.SystemFieldPrefix}IsCurrent") === lit(true)
            val withPartition = partitionFilterColumn.map(wmCondition && _).getOrElse(wmCondition)
            withPartition && isCurrentFilter
          }
        } else None
    
      // Check for schema changes
      val schemaChanges = source.datalakeSchemaCompare(deltaTable.toDF.schema)
      if (schemaChanges.nonEmpty) {
        logger.warn(s"Schema changes detected during Historic processing:")
        schemaChanges.foreach(change => logger.warn(s"  ${change.toString}"))
      }

      logger.debug("Starting Historic Merge operation")

      // merge operation for SCD Type 2
      val mergeBuilder = deltaTable.as("target")
        .merge(
          source.as("source"),
          s"target.${processing.primaryKeyColumnName} = source.${processing.primaryKeyColumnName} AND target.${env.SystemFieldPrefix}IsCurrent = true" +
          (if (partition_filters.nonEmpty) 
            s" AND $explicit_partFilter" else "")
        )
        .whenMatched(closes)
        .updateExpr(
          Map(
            s"${env.SystemFieldPrefix}ValidTo" -> s"cast('${processing.processingTime}' as timestamp)",
            s"${env.SystemFieldPrefix}IsCurrent" -> "false"
          )
        )
        .whenNotMatched() // Insert actual new records (new PrimaryKey)
        .insertAll()

      val mergeWithDeletes = deleteCondition match {
        case Some(cond) =>
          mergeBuilder.whenNotMatchedBySource(cond).update(
            Map(
              s"${env.SystemFieldPrefix}deleted" -> lit(true),
              s"${env.SystemFieldPrefix}IsCurrent" -> lit(false),
              s"${env.SystemFieldPrefix}ValidTo" -> to_timestamp(lit(processing.processingTime)),
              s"${env.SystemFieldPrefix}lastSeen" -> to_timestamp(lit(processing.processingTime))
            )
          )
        case None => mergeBuilder
      }

      (deltaTable, mergeWithDeletes.execute(), deleteCondition.isDefined)
    }

    val (deltaTable, mergeMetrics, infersDeletes) =
      if (delivered) merge()
      else HashMigration.convertingOnStop(processing)(() => merge())

    // Insert new versions for updated records
    val updatedRecords = source.as("source")
      .join(
        deltaTable.toDF.as("target"),
        expr(s"source.${processing.primaryKeyColumnName} = target.${processing.primaryKeyColumnName} AND target.${env.SystemFieldPrefix}IsCurrent = false AND target.${env.SystemFieldPrefix}ValidTo = cast('${processing.processingTime}' as timestamp)")
      )
      .select("source.*")
      // Also without a count: a join that runs inside the write makes the append read the table,
      // so that it is no blind append and can conflict with other writers.
      .cache()

    // Inferred deletes are updates to Delta too, only then the new versions need their own count.
    val newVersionCount =
      try {
        val count = if (infersDeletes) Some(updatedRecords.count()) else None

        val updatewriter = updatedRecords.write
          .format("delta")
          .mode("append")

        processing.destination match {
          case PathLocation(path) =>
            updatewriter.save(path)
          case TableLocation(table) =>
            updatewriter.saveAsTable(table)
        }
        count
      } finally {
        updatedRecords.unpersist()
      }

    // Read after the append: nothing may fail between closing versions and adding the new ones.
    val metricsRow = mergeMetrics.first()
    val closed = metricsRow.getAs[Long]("num_updated_rows")

    newVersionCount.filter(_ > closed).foreach { appended =>
      logger.warn(
        s"Appended $appended new versions while only $closed versions were closed. " +
          s"${processing.destination} now probably holds more than one current row for some " +
          "keys, which happens when a processing time is used again. Check the table."
      )
    }

    val summary = summarize(
      recordCount,
      metricsRow.getAs[Long]("num_inserted_rows"),
      closed,
      newVersionCount
    ).copy(
      durationMs = System.currentTimeMillis() - processing.startTimeMs,
      entityId = Some(processing.entity_id.toString)
    )
    DatalakeLogManager.logSummary(logger, summary)
    None
  }

  /** The counts of a load, from the merge metrics and, when deletes are inferred, the number of new
    * versions. They never go below zero and `inserted + updated + unchanged` is `records`.
    *
    * The bounds act when a processing time is used again (the new versions then include ones an
    * earlier run closed), when the destination already holds duplicate current rows (one row of
    * the slice closes several), and when stage retries inflate the metrics of Delta.
    *
    * @param closed      rows the merge updated: closed versions and inferred deletes
    * @param newVersions appended versions, only counted when deletes are inferred
    */
  private[processing] def summarize(
      records: Long,
      inserted: Long,
      closed: Long,
      newVersions: Option[Long]
  ): ProcessingSummary = {
    val added = math.max(0L, math.min(inserted, records))
    val updated =
      math.max(0L, math.min(newVersions.getOrElse(closed), math.min(closed, records - added)))

    ProcessingSummary(
      recordsInSlice = records,
      inserted = added,
      updated = updated,
      deleted = if (newVersions.isDefined) math.max(0L, closed - updated) else 0L,
      unchanged = records - added - updated
    )
  }
}
