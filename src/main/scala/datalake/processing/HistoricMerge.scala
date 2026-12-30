package datalake.processing

import io.delta.tables.DeltaTable
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.{ Column, DataFrame }
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

import datalake.core.ConcurrentLoadException

/** The one merge of a Historic load: it closes and adds versions in a single commit, or writes
  * nothing when another load changed the same keys since they were classified.
  */
private[processing] object HistoricMerge {

  import HistoricClassification.{ quoted, Changed, New, Unchanged }
  import HistoricSource._

  // Recognises the error of the guards in whatever Spark and Delta wrap it in.
  private val Stop = "DATALAKE_HISTORIC_CONFLICT"

  /** @param partitions
    *   the partitions of the slice and of the moved keys
    * @param slice
    *   the partitions of the slice
    * @param hasMoved
    *   whether `partitions` is wider than `slice`
    * @param deleteScope
    *   which current rows are deleted when the source does not match them
    * @param identity
    *   what a current row has to share with a source row next to the key
    */
  def apply(
      table: DeltaTable,
      staged: DataFrame,
      destination: Any,
      key: String,
      prefix: String,
      processingTime: String,
      partitions: Option[Column],
      slice: Option[Column],
      hasMoved: Boolean,
      deleteScope: Option[Column],
      identity: PartitionIdentity
  ): Unit = {
    val hash = s"${prefix}SourceHash"
    val s = (name: String) => col(s"source.${quoted(name)}")
    val t = (name: String) => col(s"target.${quoted(name)}")
    val role = s(Role)
    val here = slice.getOrElse(lit(true))

    def conflict(what: String): Column = raise_error(lit(s"$Stop: $what"))

    val matches = Seq(
      Some(t(key) === s(MergeKey)),
      Some(t(prefix + "IsCurrent") === lit(true)),
      partitions,
      identity.matchesStaged("source", "target"),
      // A row of a changed key in the partitions of another key is not the one that was compared.
      slice.filter(_ => hasMoved).map(role =!= Changed || _)
    ).flatten.reduce(_ && _)

    // Delta evaluates the condition for rows without a match too, where the target is empty.
    // Only rows that take a branch evaluate its raise_error.
    val closes = when(t(key).isNull, lit(false))
      .when(
        role === Changed,
        when(t(hash) <=> s(hash), conflict("a change is applied already").cast(BooleanType))
          .otherwise(lit(true))
      )
      .when(
        role === New,
        when(t(hash) <=> s(hash), lit(false))
          .otherwise(conflict("a new key exists already").cast(BooleanType))
      )
      .when(role === Close, lit(true))
      .when(
        role === Move,
        // The slice partitions held no row of this key when it was classified.
        when(here, conflict("a moved key exists already").cast(BooleanType)).otherwise(lit(true))
      )
      .otherwise(lit(false))

    val closed: Map[String, Column] = Map(
      quoted(prefix + "ValidTo")   -> lit(processingTime).cast(TimestampType),
      quoted(prefix + "IsCurrent") -> lit(false)
    )

    // A row that closes and finds nothing lost its current row to another load.
    val closing = Seq(Changed, Close, Move)
    val inserts: Map[String, Column] = staged.schema.fields.toSeq
      .filterNot(f => (Seq(Role, MergeKey) ++ identity.names).contains(f.name))
      .map { f =>
        val value =
          if (f.name.equalsIgnoreCase(hash))
            when(role.isin(closing: _*), conflict("a current row is gone").cast(f.dataType))
              .otherwise(s(f.name))
          else s(f.name)
        quoted(f.name) -> value
      }
      .toMap

    val versions = table
      .as("target")
      .merge(staged.as("source"), matches)
      .whenMatched(closes)
      .update(closed)

    // Deletes rows by a clause of their own: with rows in the source for them, Databricks rewrites
    // whole files instead of writing deletion vectors. The source then holds every key of the
    // slice, unchanged ones too.
    val deleting = deleteScope.fold(versions) { scope =>
      versions
        .whenNotMatchedBySource(scope)
        .update(
          closed ++ Map(
            quoted(prefix + "deleted")  -> lit(true),
            quoted(prefix + "lastSeen") -> to_timestamp(lit(processingTime))
          )
        )
    }

    val merge = deleting.whenNotMatched(role =!= Unchanged).insert(inserts)
    try {
      merge.execute()
      ()
    } catch {
      case e: Exception if isStop(e) =>
        throw ConcurrentLoadException(
          s"Another load changed $destination while this one ran. Nothing was written, run the " +
            "load again.",
          e
        )
    }
  }

  // Only the error that a guard raised: other errors can quote the plan, and so hold the text too.
  private def isStop(error: Throwable): Boolean =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .take(20) // guards against a cyclic cause chain
      .exists {
        case e: SparkThrowable if e.getCondition == "USER_RAISED_EXCEPTION" =>
          Option(e.getMessage).exists(_.contains(Stop))
        case _ => false
      }
}
