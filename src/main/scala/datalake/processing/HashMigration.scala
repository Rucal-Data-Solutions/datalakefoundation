package datalake.processing

import io.delta.tables.DeltaTable
import org.apache.spark.sql.{Column, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.BooleanType

import scala.util.control.NonFatal

import datalake.log.DatalakeLogManager
import datalake.metadata._

/** Moves a Historic destination to the current `SourceHash` format, once, before the merge. A
  * table property records that this happened, and a guard in the merge catches rows that got an
  * older hash afterwards.
  */
private[processing] object HashMigration {

  val Property: String = "datalakefoundation.sourceHash"

  private val Format = SourceHash.Prefix.stripSuffix(":")

  // Recognises the error of the guard in whatever Spark and Delta wrap it in.
  private val Stop = "DATALAKE_UNCONVERTED_SOURCEHASH"

  @transient private lazy val logger =
    DatalakeLogManager.getLogger(this.getClass)(SparkSession.builder().getOrCreate())

  private def open(destination: OutputLocation): DeltaTable =
    destination match {
      case PathLocation(path)   => DeltaTable.forPath(path)
      case TableLocation(table) => DeltaTable.forName(table)
    }

  // A table name is configured the way SQL reads it, a path needs quoting.
  private def sqlName(destination: OutputLocation): String =
    destination match {
      case PathLocation(path)   => s"delta.`${path.replace("`", "``")}`"
      case TableLocation(table) => table
    }

  /** The format the destination is marked with. Reads table metadata only, starting no job. */
  def marker(destination: OutputLocation)(implicit spark: SparkSession): Option[String] =
    // All properties, asking for a missing one returns an error text as its value.
    spark
      .sql(s"SHOW TBLPROPERTIES ${sqlName(destination)}")
      .collect()
      .collectFirst { case row if row.getString(0) == Property => row.getString(1) }

  def checkFormat(destination: OutputLocation, marker: Option[String]): Unit =
    marker.filterNot(_ == Format).foreach { other =>
      throw SourceHashException(
        s"The destination $destination holds SourceHash format '$other', which this version of " +
          "Datalake Foundation does not know. Nothing was written, upgrade the library."
      )
    }

  /** A failure only costs the next load another look for rows to convert. */
  def mark(destination: OutputLocation)(implicit spark: SparkSession): Unit = {
    try {
      spark.sql(s"ALTER TABLE ${sqlName(destination)} SET TBLPROPERTIES ('$Property' = '$Format')")
      ()
    } catch {
      case NonFatal(e) =>
        logger.warn(s"Could not set the table property '$Property' on $destination", e)
    }
  }

  /** Gives every current row that holds another or no hash the current one, taken from the stored
    * values, and marks the destination.
    */
  def convert(processing: Processing)(implicit spark: SparkSession): Unit = {
    val prefix  = processing.environment.SystemFieldPrefix
    val table   = open(processing.destination)
    val hash    = col(s"target.`${prefix}SourceHash`")
    val pending = col(s"target.`${prefix}IsCurrent`") &&
      (hash.isNull || !hash.startsWith(SourceHash.Prefix))

    val rows = table.toDF.as("target").filter(pending).count()
    if (rows > 0) {
      logger.info(s"Converting the SourceHash of $rows current rows in ${processing.destination}")
      table
        .as("target")
        .update(
          pending,
          Map(s"`${prefix}SourceHash`" -> processing.storedHash(table.toDF.schema, "target"))
        )
      logger.info(s"Converted the SourceHash of $rows rows in ${processing.destination}")
    }
    // Setting a property that is there already still commits, which fails other loads in flight.
    if (!marker(processing.destination).contains(Format)) mark(processing.destination)
  }

  /** Whether a matched row changed. A row with a hash of another format stops the statement.
    *
    * @param comparable whether the row is one the slice is compared with
    */
  def changed(stored: Column, calculated: Column, comparable: Column): Column =
    when(stored <=> calculated, lit(false))
      .when(stored.isNull || stored.startsWith(SourceHash.Prefix) || !comparable, lit(true))
      .otherwise(raise_error(concat(lit(s"$Stop: "), stored)).cast(BooleanType))

  private def isStop(error: Throwable): Boolean =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .take(20) // guards against a cyclic cause chain
      .exists(e => Option(e.getMessage).exists(_.contains(Stop)))

  /** Runs a merge that uses `changed`. When it stops, converts the destination again and repeats it
    * once.
    */
  def convertingOnStop[T](processing: Processing)(merge: () => T)(implicit
      spark: SparkSession
  ): T =
    try merge()
    catch {
      case e: Exception if isStop(e) =>
        logger.warn(
          s"${processing.destination} holds rows with a SourceHash of another format, probably " +
            "written by an earlier version. Converting them and merging again."
        )
        convert(processing)
        try merge()
        catch {
          case again: Exception if isStop(again) =>
            val error = SourceHashException(
              s"${processing.destination} still receives rows with a SourceHash of another " +
                "format. Check that no other load or earlier version writes to it, then run " +
                "the load again."
            )
            error.initCause(again)
            throw error
        }
    }
}
