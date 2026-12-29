package datalake.processing

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{ DataFrame, Column, Row }

import java.util.TimeZone
import java.time.LocalDateTime
import io.delta.tables._
import io.delta.implicits._

import org.apache.spark.sql.SaveMode

import org.apache.spark.sql.streaming.StreamingQuery

import scala.util.control.NonFatal

import datalake.core._
import datalake.metadata._
import datalake.log.{DatalakeLogManager, ProcessingSummary}

final object Full extends ProcessStrategy {

  // Ways a write reports that the existing destination is not partitioned as requested: the
  // text is used for paths, and by Databricks for tables as well; the codes are for liquid
  // clustered tables. The text has no error code of its own: its legacy code also covers schema
  // mismatches.
  private val partitionMismatchMarkers = Seq(
    "Partition columns do not match the partition columns of the table",
    "DELTA_CLUSTERING_REPLACE_TABLE_WITH_PARTITIONED_TABLE",
    "DELTA_CLUSTERING_WITH_DYNAMIC_PARTITION_OVERWRITE"
  )

  private[processing] def isPartitionMismatch(error: Throwable): Boolean =
    Iterator
      .iterate(Option(error))(_.flatMap(e => Option(e.getCause)))
      .takeWhile(_.isDefined)
      .take(20) // guards against a cyclic cause chain
      .flatten
      .flatMap(e => Option(e.getMessage))
      .exists(message => partitionMismatchMarkers.exists(marker => message.contains(marker)))

  // In catalog calls a temp view, or a table of the same name in spark_catalog, can answer for a
  // one or two part name while saveAsTable writes to the current catalog. So ask for the fully
  // qualified name. currentDatabase is already quoted if needed.
  private def qualifiedName(table: String)(implicit spark: SparkSession): String = {
    def catalog = s"`${spark.catalog.currentCatalog().replace("`", "``")}`"
    table.split("\\.").length match {
      case 1 => s"$catalog.${spark.catalog.currentDatabase}.$table"
      case 2 => s"$catalog.$table"
      case _ => table
    }
  }

  // The shapes of table name a full load can write to.
  private def databaseAndTable(table: String): Option[(String, String)] =
    table.split("\\.") match {
      case Array(db, tbl) => Some((db, tbl))
      case Array(tbl)     => Some(("default", tbl))
      case _              => None
    }

  // saveAsTable silently replaces an existing parquet table or view. Names that cannot be
  // written to are left to the write, which rejects them. Returns the schema of an existing Delta
  // destination.
  private[processing] def refuseNonDeltaDestination(
      destination: OutputLocation
  )(implicit spark: SparkSession): Option[StructType] =
    destination match {
      case PathLocation(path) if DeltaTable.isDeltaTable(spark, path) =>
        Some(DeltaTable.forPath(spark, path).toDF.schema)
      case TableLocation(table) if databaseAndTable(table).isDefined =>
        val name = qualifiedName(table)
        if (isFirstRunTable(name, table)) None
        else Some(DeltaTable.forName(name).toDF.schema)
      case _ => None
    }

  // Catalog metadata only: DESCRIBE DETAIL would start Spark jobs over the Delta log.
  private[processing] def destinationIsPartitioned(
      destination: OutputLocation
  )(implicit spark: SparkSession): Boolean = {
    def hasPartitions(name: String): Boolean =
      spark.catalog.listColumns(name).collect().exists(_.isPartition)

    try
      destination match {
        case PathLocation(path) =>
          DeltaTable.isDeltaTable(spark, path) &&
          hasPartitions(s"delta.`${path.replace("`", "``")}`")
        case TableLocation(table) =>
          val name = qualifiedName(table)
          spark.catalog.tableExists(name) && hasPartitions(name)
      }
    catch {
      // When the answer cannot be determined, assume partitioned: dynamic mode never removes
      // more than static, and the load must not fail on the lookup.
      case NonFatal(e) =>
        logger.warn(
          s"Could not determine the partitioning of $destination, using dynamic " +
            s"partition overwrite: ${e.getMessage}"
        )
        true
    }
  }

  def Process(
      processing: Processing
  )(implicit spark: SparkSession): Option[StreamingQuery] = {
    fullLoad(processing)
    None
  }

  /** Returns whether the source delivers its own `SourceHash`, and the number of rows written. */
  private[processing] def fullLoad(
      processing: Processing
  )(implicit spark: SparkSession): (Boolean, Long) = {
    implicit val env: Environment = processing.environment

    // First, so that a refused load reads, writes and creates nothing.
    val silver = refuseNonDeltaDestination(processing.destination)

    processing.withHashedSource(silver) { (source, delivered, _) =>
      (delivered, load(processing, source.source_df))
    }
  }

  private def load(processing: Processing, source: DataFrame)(implicit
      spark: SparkSession
  ): Long = {
    implicit val env: Environment = processing.environment

    val recordCount = source.count()

    val target = processing.destination match {
      case PathLocation(path)  => s"path '$path'"
      case TableLocation(name) => s"table '$name'"
    }

    val entityPartitions = processing.getEntity.getPartitionColumns

    // A destination that is still partitioned counts too: static mode would drop the partitions
    // that are absent from the slice. Lazy, so the catalog is asked at most once.
    lazy val partitioned =
      entityPartitions.nonEmpty || destinationIsPartitioned(processing.destination)

    // Only an empty slice needs the row check on the destination.
    if (recordCount == 0) {
      // Qualified, or a temp view of the same name would answer for the destination.
      val destination = processing.destination match {
        case TableLocation(name) => TableLocation(qualifiedName(name))
        case path                => path
      }
      if (destinationHasRows(destination)) {
        if (!processing.allowEmptyFullLoad) {
          throw EmptyFullLoadException(
            s"Entity ${processing.entity_id} (${processing.getEntity.Name}): slice " +
              s"'${processing.sliceName}' contains no rows, while $target still holds data. " +
              "The full load is refused. Nothing was written. If empty slices are " +
              "expected for this entity, set \"allow_empty_full_load\": true in the entity " +
              "or connection settings."
          )
        }
        // Worded conditionally: a failed lookup also counts as partitioned.
        val effect =
          if (partitioned)
            s"overwriting only the partitions of $target that are present in the slice. An " +
              "empty slice has none, so a partitioned table keeps its existing rows."
          else s"overwriting $target with 0 rows."
        logger.warn(
          s"Empty slice '${processing.sliceName}' with allow_empty_full_load enabled: $effect"
        )
      } else {
        logger.info(
          s"Empty slice '${processing.sliceName}': $target does not exist or is already " +
            "empty, writing an empty table."
        )
      }
    }

    if (entityPartitions.nonEmpty) {
      logger.debug(s"Defined partitions: ${entityPartitions.mkString(", ")}")
    } else {
      logger.debug("No partitions defined")
    }

    // Dynamic mode is refused on liquid clustered tables, so it is only used where it matters.
    // Always set explicitly, otherwise spark.sql.sources.partitionOverwriteMode applies.
    val mode = if (partitioned) "dynamic" else "static"

    val writer = source.write
      .partitionBy(entityPartitions: _*)
      .mode(SaveMode.Overwrite)
      .option("partitionOverwriteMode", mode)

    def write(): Unit = processing.destination match {
      case PathLocation(path) => 
        logger.info(s"Writing to path: $path")
        writer.delta(path)
      case TableLocation(table) =>
        logger.info(s"Writing to table: $table")
        // Extract database name and create if it doesn't exist
        val (databaseName, tableName) = databaseAndTable(table).getOrElse(
          throw new IllegalArgumentException(s"Invalid table name format: $table")
        )
        
        // Create database if it doesn't exist
        logger.debug(s"Creating database '$databaseName' if it doesn't exist")
        spark.sql(s"CREATE DATABASE IF NOT EXISTS `$databaseName`")
        
        // Use format("delta") to ensure we create a Delta table, not a regular Hive table
        writer.format("delta").saveAsTable(table)
    }

    try write()
    catch {
      case e: Exception if entityPartitions.nonEmpty && isPartitionMismatch(e) =>
        val error = PartitionMismatchException(
          s"Entity ${processing.entity_id} (${processing.getEntity.Name}): $target is not " +
            "partitioned the way the entity asks (partition column(s) " +
            s"${entityPartitions.mkString(", ")}), and a load cannot change that. No data was " +
            "written. Either make the 'partition' roles of the entity match the table, or " +
            "recreate the table so that it is partitioned by these columns. On Databricks, new " +
            "Unity Catalog schemas cluster unpartitioned tables by default " +
            "(defaultClusterByAuto), and liquid clustering cannot be combined with " +
            s"partitioning. Cause: ${e.getMessage}"
        )
        error.initCause(e)
        throw error
    }

    val summary = ProcessingSummary(
      recordsInSlice = recordCount,
      inserted = recordCount,
      durationMs = System.currentTimeMillis() - processing.startTimeMs,
      entityId = Some(processing.entity_id.toString),
      sliceFile = None
    )
    DatalakeLogManager.logSummary(logger, summary)
    recordCount
  }
}
