package datalake.processing

import org.apache.logging.log4j.{Logger, Level}

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{ DataFrame, Column, SaveMode, Row, SparkSession, Dataset }
import org.apache.spark.sql.streaming.StreamingQuery
import org.apache.spark.broadcast.Broadcast

import scala.util.{ Try, Success, Failure }

import java.util.{ Locale, TimeZone }
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import java.sql.Timestamp
import io.delta.tables._

import datalake.core._
import datalake.metadata._
import datalake.core.implicits._

import datalake.log.DatalakeLogManager


case class DatalakeSource(
    source_df: DataFrame,
    watermark_values: Option[Array[(Watermark, Any)]],
    partition_columns: Option[List[(String, Any)]],
    current_watermark_values: Option[Array[(Watermark, Any)]]
)
case class DuplicateBusinesskeyException(message: String) extends DatalakeException(message, Level.ERROR)
case class SourceHashException(message: String)
    extends DatalakeException(message, Level.ERROR)
case class NotADeltaTableException(message: String) extends DatalakeException(message, Level.ERROR)
case class EmptyFullLoadException(message: String) extends DatalakeException(message, Level.ERROR)
case class PartitionMismatchException(message: String)
    extends DatalakeException(message, Level.ERROR)

// Bronze(Source) -> Silver(Target)
class Processing(private val entity: Entity, sliceFile: String, options: Map[String, String] = Map.empty) extends Serializable {
  implicit val environment: datalake.metadata.Environment = entity.Environment

  private val columns = entity.Columns

  final val entity_id = entity.Id
  final val primaryKeyColumnName: String = s"PK_${entity.Destination}"

  final val ioLocations = entity.getOutput
  final val watermarkColumns = entity.Watermark
  final val entitySettings = entity.Settings
  
  private val inferMissingDeletes: Boolean = entity.Settings
    .get("delete_missing")
    .flatMap(v => Try(v.toString.toBoolean).toOption)
    .getOrElse(false)

  private val allowEmptyFull: Boolean = entity.Settings
    .get("allow_empty_full_load")
    .flatMap(v => Try(v.toString.toBoolean).toOption)
    .getOrElse(false)

  // Memoization for getSource to prevent creating multiple cached DataFrames
  private var _cachedSource: Option[DatalakeSource] = None

  // The source of the core strategy that ran last, kept for its watermark values.
  private var _coreSource: Option[DatalakeSource] = None

  private[processing] var startTimeMs: Long = 0

  final lazy val destination: OutputLocation = ioLocations.silver

  final lazy val processingTime: String = {
    val now = LocalDateTime.now(environment.Timezone.toZoneId).toString

    options.get("processing.time") match {
      case Some(value) =>
        Try(LocalDateTime.parse(value)) match {
          case Success(_) =>
            logger.debug(s"Using $value for processing time.")
            value
          case Failure(_) =>
            logger.error(s"Invalid processing.time value: $value - falling back to current time.")
            now
        }
      case None => now
    }
  }

  private[processing] def processingTimeSupplied: Boolean = options.contains("processing.time")

  private implicit val spark: SparkSession =
    SparkSession.builder().getOrCreate()
  import spark.implicits._

  @transient 
  private lazy val logger = DatalakeLogManager.getLogger(this.getClass, environment)

  def inferDeletesFromMissing: Boolean = inferMissingDeletes

  def allowEmptyFullLoad: Boolean = allowEmptyFull

  /** Whether Merge and Historic look for a key outside the partitions of the slice and move its
    * row. When false, a row is its key and its partition. Another value than true or false fails,
    * because rows can be lost when it is read as true.
    */
  def moveKeys: Boolean =
    entity.Settings.get("move_keys").forall { value =>
      Try(value.toString.toBoolean).getOrElse(
        throw new DatalakeException(
          s"Entity ${entity.Id} (${entity.Name}): move_keys has to be true or false, not '$value'.",
          Level.ERROR
        )
      )
    }

  private[processing] def sliceName: String = sliceFile

  private[processing] def getEntity: Entity = entity

  private[processing] def applyTransforms(
      df: DataFrame,
      filename: String,
      skipCache: Boolean = false
  ): DataFrame = {
    val transformed = transformSlice(df, filename, calculateSourceHash)
    if (skipCache) transformed else transformed.cache()
  }

  private def transformSlice(
      df: DataFrame,
      filename: String,
      addSourceHash: DataFrame => DataFrame
  ): DataFrame =
    df
      .transform(injectTransformations)
      .transform(addCalculatedColumns)
      .transform(addSourceHash)
      .transform(addTemporalTrackingColumns)
      .transform(addFilenameColumn(_, filename))
      .transform(addPrimaryKey)
      .transform(castColumns)
      .transform(renameColumns)
      .transform(addDeletedColumn)
      .transform(addLastSeen)
      .datalakeNormalize()

  /** The source with the `SourceHash` of the released versions, cached. Strategies outside the
    * core use this one; unpersisting its frame releases the cache.
    */
  def getSource: DatalakeSource =
    _cachedSource.getOrElse {
      val (source, _) = readSource(applyTransforms(_, sliceFile))
      _cachedSource = Some(source)
      source
    }

  /** Runs a core strategy on its own source, with the current hash, and releases it afterwards.
    *
    * @param silver      the schema of an existing destination, the hash is taken in its types
    * @param calculating runs before any row is read, when the source delivers no hash of its own
    * @param use         gets the source, whether it delivers its own `SourceHash`, and the values
    *                    it holds in the partition columns
    * @param deliveredKey gets whether the source delivers its own primary key, before `use` runs
    */
  private[processing] def withHashedSource[T](
      silver: Option[StructType],
      calculating: () => Unit = () => (),
      deliveredKey: Boolean => Unit = _ => ()
  )(use: (DatalakeSource, Boolean, Seq[PartitionValues]) => T): T = {
    var delivered = false
    val (source, partitions) = readSource { slice =>
      val frame = transformSlice(
        slice,
        sliceFile,
        input => {
          delivered = Utils.hasColumn(input, sourceHashField)
          // The library adds its primary key in a later step.
          deliveredKey(Utils.hasColumn(input, primaryKeyColumnName))
          // Holds the place of the hash, which needs the final columns.
          if (delivered) input
          else {
            calculating()
            input.withColumn(sourceHashField, lit(null).cast(StringType))
          }
        }
      )
      val hashed =
        if (delivered) frame
        else frame.withColumn(sourceHashField, sliceHash(frame, silver))
      hashed.cache()
    }
    _coreSource = Some(source)
    try use(source, delivered, partitions)
    finally release(source.source_df)
  }

  // With a hash that the source delivers, both sources can be the same cached data.
  private def release(frame: DataFrame): Unit =
    if (!_cachedSource.exists(_.source_df.sameSemantics(frame))) {
      frame.unpersist()
      ()
    }

  private def readSource(
      transform: DataFrame => DataFrame
  ): (DatalakeSource, Seq[PartitionValues]) = {
    logger.debug(
      s"getSource called by ${Thread.currentThread().getName}" +
        " - computing source"
    )

    val filenameField = s"${environment.SystemFieldPrefix}source_filename"

    val dfSlice = ioLocations.bronze match {
      case PathLocation(path) =>
        spark.read.parquet(s"$path/$sliceFile")
      case TableLocation(table) =>
        val bronzeTable = spark.read.table(table)
        if (Utils.hasColumn(bronzeTable, filenameField)) {
          bronzeTable.filter(col(filenameField) === sliceFile)
        } else {
          logger.warn(
            s"Bronze table is missing column '$filenameField' for slice filtering. " +
            s"Processing entire table."
          )
          bronzeTable
        }
    }

    val transformedDF = transform(dfSlice)

    // Now trigger actions after all transformations are done
    if (transformedDF.isEmpty) {
      logger.warn(s"Slice '$sliceFile' not found or empty (RowCount=0)")
    }

    val new_watermark_values =
      getWatermarkValues(transformedDF, watermarkColumns)
    val current_watermark_values =
      getCurrentWatermarkValues(watermarkColumns)
    val partitions = getPartitionValues(transformedDF)

    val source = new DatalakeSource(
      transformedDF,
      new_watermark_values,
      partitionColumns(partitions),
      current_watermark_values
    )
    (source, partitions.map(_._1))
  }

  private def getWatermarkValues(slice: DataFrame, wm_columns: Array[Watermark]): Option[Array[(Watermark, Any)]] = {
    if (wm_columns.nonEmpty) {
      val aggExpressions = wm_columns.map(wm => max(col(wm.Column_Name)).alias(wm.Column_Name))
      val row = slice.agg(aggExpressions.head, aggExpressions.tail: _*).head()
      Some(
        wm_columns
          .map(wm => (wm, row.getAs[Any](wm.Column_Name)))
          .filter(_._2 != null)
      )
    } else {
      None
    }
  }

  private def getCurrentWatermarkValues(wm_columns: Array[Watermark]): Option[Array[(Watermark, Any)]] = {
    if (wm_columns.nonEmpty) {
      val values: Array[(Watermark, Any)] = wm_columns.flatMap(wm => wm.Value.map(v => (wm, v.asInstanceOf[Any])))
      if (values.nonEmpty) Some(values) else None
    } else None
  }

  // Per partition column the values of the slice, and the same values as text.
  private def getPartitionValues(slice: DataFrame): Seq[(PartitionValues, Array[String])] =
    entity.getPartitionColumns.map { column =>
      val value = col(quoted(column))
      // The text is taken from the distinct values, which have -0.0 as 0.0.
      val rows = slice.select(value).distinct().select(value, value.cast(StringType)).collect()
      val texts = rows.map(_.getString(1))
      // Delta and Spark store an empty string in a partition column as null.
      val holdsNull = texts.exists(text => text == null || text.isEmpty)
      val values = rows.toSeq.filterNot(_.isNullAt(0)).map(_.get(0))
      (PartitionValues(column, values, holdsNull), texts)
    }

  // The values as SQL text, for strategies outside the core. A null reads as "null" here.
  private def partitionColumns(
      partitions: Seq[(PartitionValues, Array[String])]
  ): Option[List[(String, String)]] =
    if (partitions.isEmpty) None
    else
      Some(partitions.toList.collect {
        case (partition, texts) if texts.nonEmpty =>
          (partition.column, texts.map(text => s""""$text"""").mkString(","))
      })

  /**
    * Calculates the source hash for the input dataset.
    *
    * If the input dataset does not have a column named "SourceHash", this method adds the column
    * and calculates the hash value based on the concatenation of all columns in the dataset.
    * The hash value is calculated using the SHA-256 algorithm.
    *
    * @param input The input dataset to calculate the source hash for.
    * @return The input dataset with the "SourceHash" column added, if it didn't exist.
    **/
  private def calculateSourceHash(input: Dataset[Row])(implicit env: Environment): Dataset[Row] ={
    val hashfield = s"${env.SystemFieldPrefix}SourceHash"
    if (Utils.hasColumn(input, hashfield) == false) {
      val nonSystemColumns = {
        // If prefix is empty, filter out known system column names
        val systemColumnNames = Set(s"${env.SystemFieldPrefix}source_filename", s"${env.SystemFieldPrefix}metadata")
        input.columns.filterNot(systemColumnNames.contains)
      }
      input.withColumn(
        hashfield,
        sha2(concat_ws("", nonSystemColumns.map(c => col("`" + c + "`").cast("string")): _*), 256)
      )
    } else
      input
  }

  private def sourceHashField: String = s"${environment.SystemFieldPrefix}SourceHash"

  private def deletedField: String = s"${environment.SystemFieldPrefix}deleted"

  // The columns the library fills, which are no part of the content of a row. `deleted` is.
  private lazy val systemColumns: Set[String] = {
    val temporal =
      if (entity.ProcessType.Name == Historic.Name) Seq("ValidFrom", "ValidTo", "IsCurrent")
      else Nil
    val prefixed = (Seq("SourceHash", "lastSeen", "source_filename", "metadata") ++ temporal)
      .map(environment.SystemFieldPrefix + _)
    (prefixed :+ primaryKeyColumnName)
      // As datalakeNormalize leaves them.
      .map(_.replaceAll("[ +-.,;{}()\n\t=]+", "").toLowerCase(Locale.ROOT))
      .toSet
  }

  private def isContent(column: String): Boolean =
    !systemColumns.contains(column.toLowerCase(Locale.ROOT)) &&
      !column.equalsIgnoreCase(deletedField)

  private def quoted(column: String): String = s"`${column.replace("`", "``")}`"

  private def find(schema: StructType, column: String): Option[StructField] =
    schema.fields.find(_.name.equalsIgnoreCase(column))

  private def sliceHash(slice: DataFrame, silver: Option[StructType]): Column = {
    // Without schema evolution a new column is not stored.
    val evolves = spark.conf
      .get("spark.databricks.delta.schema.autoMerge.enabled", "false")
      .toBoolean
    val content = slice.schema.fields.toSeq.filter(f => isContent(f.name)).flatMap { field =>
      val value = col(quoted(field.name))
      silver.flatMap(find(_, field.name)) match {
        case Some(column) =>
          val target =
            if (evolves)
              column.copy(dataType = SourceHash.evolved(field.dataType, column.dataType))
            else column
          SourceHash.aligned(field.name, value, field.dataType, target)
        case None if silver.isDefined && !evolves => Nil
        case None => Seq(SourceHash.Input(field.name, value, field.dataType))
      }
    }
    val deleted = find(slice.schema, deletedField)
      .map(f => SourceHash.flag(deletedField, col(quoted(f.name))))
    SourceHash.current(content ++ deleted)
  }

  /** The current hash of a stored row, over all the content it holds.
    *
    * @param alias the name of the destination in the statement
    */
  private[processing] def storedHash(silver: StructType, alias: String): Column = {
    def stored(column: String) = col(s"$alias.${quoted(column)}")
    val content = silver.fields.toSeq
      .filter(f => isContent(f.name))
      .map(f => SourceHash.Input(f.name, stored(f.name), f.dataType))
    // A destination that an earlier step did not give the flag has no column to read.
    val deleted =
      find(silver, deletedField).map(f => SourceHash.flag(deletedField, stored(f.name)))
    SourceHash.current(content ++ deleted)
  }

  // Check PK in slice, add if it doesn't exits.
  private def addPrimaryKey(input: Dataset[Row]): Dataset[Row] =
    if (primaryKeyColumnName != null && Utils.hasColumn(input, primaryKeyColumnName) == false) {
      val pkColumns = entity.Columns("businesskey").map(c => col(c.Name))
      val returnDF = input.withColumn(primaryKeyColumnName, sha2(concat_ws("_", pkColumns: _*), 256))

      //check if input contains duplicates according to the businesskey, if so, raise an error.
      if(pkColumns.length > 0){
        val duplicates = returnDF.groupBy(pkColumns: _*).agg(count("*").alias("count")).filter("count > 1").select(concat_ws("_", pkColumns: _*).alias("duplicatekey"), col("count"))
        
        if(!duplicates.isEmpty) {
          duplicates.show(truncate = false)

          val error_msg = f"${duplicates.count()} duplicate key(s) (according to the businesskey) found in slice, can't continue."
          throw(DuplicateBusinesskeyException(error_msg))
        }
      }

      returnDF
    } else {
      input
    }

  /**
   * Adds temporal tracking columns (ValidFrom, ValidTo, IsCurrent) to the input Dataset[Row] if the process type is Historic.
   * 
   * @param input The input Dataset[Row] to which the columns will be added.
   * @return The modified Dataset[Row] with temporal tracking columns if the process type is Historic, 
   *         otherwise returns the original input Dataset[Row].
   */
  private def addTemporalTrackingColumns(input: Dataset[Row])(implicit env: Environment): Dataset[Row] =
    if (entity.ProcessType.Name == Historic.Name) {
      input
        .withColumn(s"${env.SystemFieldPrefix}ValidFrom", lit(processingTime).cast(TimestampType))
        .withColumn(s"${env.SystemFieldPrefix}ValidTo", lit("2999-12-31").cast(TimestampType))
        .withColumn(s"${env.SystemFieldPrefix}IsCurrent", lit(true).cast("Boolean"))
    } else {
      input
    }

  // Cast all columns according to metadata (if available)
  private def castColumns(input: Dataset[Row]): Dataset[Row] =
    columns.foldLeft(input) { (tempdf, column) =>
      val newDataType = column.DataType

      newDataType match {
        case Some(dtype) => tempdf.withColumn(column.Name, col(s"`${column.Name}`").cast(dtype))
        case None        => tempdf
      }
    }

  // Rename columns that need renaming
  private def renameColumns(input: Dataset[Row]): Dataset[Row] = {
    val columnsToRename = columns
      .filter(c => c.NewName != "")
      .map(c => (c.Name, c.NewName))

    columnsToRename.foldLeft(input) { case (tempDb, (oldName, newName)) =>
      tempDb.withColumnRenamed(oldName, newName)
    }
  }


  // check for the deleted column (source can identify deletes with this record) add if it doesn't exist
  private def addDeletedColumn(input: Dataset[Row])(implicit env: Environment): Dataset[Row] =
    if (Utils.hasColumn(input, s"${env.SystemFieldPrefix}deleted") == false) {
      input.withColumn(s"${env.SystemFieldPrefix}deleted", lit("false").cast("Boolean"))
    } else {
      input
    }

  // add lastseen date
  private def addLastSeen(input: Dataset[Row])(implicit env: Environment): Dataset[Row] =
    input.withColumn(s"${env.SystemFieldPrefix}lastSeen", to_timestamp(lit(processingTime)))

  private def addCalculatedColumns(input: Dataset[Row]): Dataset[Row] =
    entity.Columns(EntityColumnFilter(HasExpression=true)).foldLeft(input) { (tempdf, column) =>
      Try {
        tempdf.withColumn(column.Name, expr(column.Expression))
      } match {
        case Success(newDf) =>
          newDf
        case Failure(e) =>
          throw new DatalakeException(
            s"Failed to add calculated column '${column.Name}' with expression '${column.Expression}': ${e.getMessage}",
            Level.ERROR
          )
      }
    }
  
  /**
    * Applies transformations from the entity to the input dataset.
    *
    * @param input The input dataset to be transformed.
    * @return The transformed dataset or input if num of transformations=0.
    */
  private def injectTransformations(input: Dataset[Row]): Dataset[Row] ={
    if(!entity.transformations.isEmpty)
      entity.transformations.foldLeft(input) { (df, transformation) =>
        df.selectExpr(transformation.expressions: _*)
      }
    else
      input
  }

  private def addFilenameColumn(input: Dataset[Row], filename: String)(
      implicit env: Environment
  ): Dataset[Row] = {
    val filenameField = s"${env.SystemFieldPrefix}source_filename"
    if (!Utils.hasColumn(input, filenameField)) {
      input.withColumn(filenameField, lit(filename))
    } else {
      input
    }
  }

  final def WriteWatermark(watermark_values: Option[Array[(Watermark, Any)]]): Unit = {
    watermark_values match {
      case Some(watermarkArray) =>
        this.entity.WriteWatermark(watermarkArray)
      case None => logger.info("no watermark defined")
    }
  }

  final def Process(
      strategy: ProcessStrategy = entity.ProcessType
  ): Option[StreamingQuery] = {
    var result: Option[StreamingQuery] = None
    try {
      DatalakeLogManager.withData(entity.toJson, Some("Entity")) {
        logger.info(DatalakeLogManager.AuditMarker, "Processing started")
      }
      startTimeMs = System.currentTimeMillis()
      result = strategy.Process(this)
      if (result.isDefined && watermarkColumns.nonEmpty) {
        logger.warn(
          "Watermark columns are configured but will be ignored " +
          "for streaming entities. " +
          "Streaming does not currently support watermark tracking."
        )
      }
      // Only write watermark for batch (None) — streaming entities
      // do not produce watermark values (no getSource call)
      if (result.isEmpty) {
        WriteWatermark(_coreSource.getOrElse(getSource).watermark_values)
      }
      result
    }
    catch {
      case e: DatalakeException =>
        // Already logged at construction — just re-throw
        throw e
      case e: Throwable =>
        DatalakeLogManager.logException(
          logger, org.apache.logging.log4j.Level.ERROR,
          s"Unhandled exception during processing: ${e.getMessage}", e
        )
        throw e
    }
    finally {
      // Only clean up for batch processing (result is None).
      // Streaming keeps running after Process returns —
      // cleanup would be premature.
      if (result.isEmpty) {
        _cachedSource.foreach { source =>
          logger.debug("Unpersisting cached DataFrame")
          source.source_df.unpersist()
        }
        _cachedSource = None
        _coreSource = None
        DatalakeLogManager.flush()
      }
    }
  }

}
