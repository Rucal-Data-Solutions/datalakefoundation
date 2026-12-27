package datalake.processing

import io.delta.tables.DeltaTable
import org.apache.logging.log4j.LogManager
import org.apache.logging.log4j.core.{ LogEvent, Logger => CoreLogger }
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.spark.sql.Row
import org.apache.spark.sql.functions._
import org.json4s.{ JInt, JObject }
import org.json4s.jackson.JsonMethods._
import org.scalatest.funsuite.AnyFunSuite
import datalake.metadata._

/** Merge writes only the rows that change. `lastSeen` is the time a row was last written. */
class MergeUnchangedRowsSpec extends AnyFunSuite with SparkSessionTest {

  private var nextId = 9500

  private def p(column: String): String = s"$randomPrefix$column"

  private case class Rec(
      id: Int,
      name: String,
      deleted: Boolean = false,
      seq: Long = 100L,
      region: String = "north",
      noFlag: Boolean = false // the source delivers null for the deleted flag
  )

  // A delete record that carries only the key, and the partition it lives in.
  private def keyOnlyDelete(id: Int, region: String = "north"): Rec =
    Rec(id, null, deleted = true, region = region)

  private def entity(partitioned: Boolean = true, inferDeletes: Boolean = false): Entity = {
    nextId += 1
    val region =
      if (partitioned) """, { "name": "Region", "fieldroles": ["partition"] }""" else ""
    val settings = new StringMetadataSettings()
    settings.initialize(s"""
    {
      "environment": {
        "name": "DEBUG (UNCHANGED ROWS TEST)",
        "timezone": "Europe/Amsterdam",
        "root_folder": "${testBasePath.replace("\\", "/")}",
        "raw_path": "/$${connection}/$${entity}",
        "bronze_path": "/$${connection}/$${entity}",
        "silver_path": "/$${connection}/$${destination}",
        "systemfield_prefix": "$randomPrefix",
        "output_method": "paths"
      },
      "connections": [{ "name": "test_connection", "enabled": true, "settings": {} }],
      "entities": [{
        "id": $nextId,
        "name": "unchanged_rows_$nextId",
        "enabled": true,
        "connection": "test_connection",
        "processtype": "merge",
        "watermark": [
          { "column_name": "SeqNr", "operation": "or", "operation_group": 0,
            "expression": "'$${last_value}'" }
        ],
        "columns": [{ "name": "ID", "fieldroles": ["businesskey"] } $region],
        "settings": { "delete_missing": $inferDeletes },
        "transformations": []
      }]
    }""")
    new Metadata(settings, override_env).getEntity(nextId)
  }

  private def path(e: Entity): String = e.getOutput.silver.asInstanceOf[PathLocation].path

  private def load(e: Entity, records: Seq[Rec], options: Map[String, String] = Map.empty): Unit = {
    import spark.implicits._
    // Distinct processing times.
    Thread.sleep(5)
    val name = s"slice_${e.Id}_${System.nanoTime()}.parquet"
    records
      .map(r => (r.id, r.seq, r.region, Option(r.name), Option(r.deleted).filterNot(_ => r.noFlag)))
      .toDF("ID", "SeqNr", "Region", "name", p("deleted"))
      .write
      .parquet(s"${e.getPaths.bronzepath}/$name")
    new Processing(e, name, options).Process(Merge)
    ()
  }

  private def rows(e: Entity): Map[Int, Row] =
    spark.read.format("delta").load(path(e)).collect().map(r => r.getAs[Int]("ID") -> r).toMap

  private def lastSeen(row: Row): java.sql.Timestamp =
    row.getAs[java.sql.Timestamp](p("lastSeen"))

  private def deleted(row: Row): Boolean = row.getAs[Boolean](p("deleted"))

  private def name(row: Row): String = row.getAs[String]("name")

  private def hash(row: Row): String = row.getAs[String](p("SourceHash"))

  // The metrics that Merge reports for the runs in the body.
  private def summaries(body: => Unit): Seq[Map[String, Long]] = {
    val found = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val appender =
      new AbstractAppender("MergeSummaries", null, null, true, Property.EMPTY_ARRAY) {
        override def append(event: LogEvent): Unit = {
          if (event.getContextData.getValue[String]("data_type") == "ProcessingSummary")
            found.add(event.getContextData.getValue[String]("data"))
          ()
        }
      }
    val logger = LogManager.getLogger(Merge.getClass).asInstanceOf[CoreLogger]
    appender.start()
    logger.addAppender(appender)
    try body
    finally {
      logger.removeAppender(appender)
      appender.stop()
    }
    found.toArray(Array.empty[String]).toSeq.map { json =>
      val JObject(fields) = parse(json): @unchecked
      fields.collect { case (key, JInt(value)) if key != "duration_ms" => key -> value.toLong }.toMap
    }
  }

  private def metrics(
      records: Long,
      inserted: Long = 0,
      updated: Long = 0,
      deleted: Long = 0,
      unchanged: Long = 0
  ): Map[String, Long] =
    Map(
      "records_in_slice" -> records,
      "inserted"         -> inserted,
      "updated"          -> updated,
      "deleted"          -> deleted,
      "unchanged"        -> unchanged,
      "touched"          -> 0L
    )

  private val three = Seq(Rec(1, "a"), Rec(2, "b"), Rec(3, "c"))

  test("unchanged rows are not written, changed and new rows get the new lastSeen") {
    val e = entity()
    load(e, three)
    val before = rows(e)

    load(e, Seq(Rec(1, "a"), Rec(2, "B"), Rec(3, "c"), Rec(4, "d")))
    val after = rows(e)

    after(1) shouldBe before(1)
    after(3) shouldBe before(3)
    name(after(2)) shouldBe "B"
    lastSeen(after(2)).after(lastSeen(before(2))) shouldBe true
    lastSeen(after(4)) shouldBe lastSeen(after(2))
  }

  test("a slice with only unchanged rows updates nothing and shows no change rows") {
    val e = entity()
    load(e, three)
    spark.sql(
      s"ALTER TABLE delta.`${path(e)}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    )
    val version =
      DeltaTable.forPath(spark, path(e)).history(1).head().getAs[Long]("version")
    val before = rows(e)

    summaries(load(e, three)) shouldBe Seq(metrics(records = 3, unchanged = 3))

    rows(e) shouldBe before
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version)
      .load(path(e))
      .count() shouldBe 0
  }

  test("a row deleted by the source is restored when it comes back unchanged") {
    val e = entity()
    load(e, three)
    load(e, Seq(keyOnlyDelete(2)))
    deleted(rows(e)(2)) shouldBe true
    val gone = rows(e)(2)

    load(e, three)
    val back = rows(e)(2)

    deleted(back) shouldBe false
    name(back) shouldBe "b"
    lastSeen(back).after(lastSeen(gone)) shouldBe true
  }

  test("a row deleted by delete_missing is restored when it comes back unchanged") {
    val e = entity(inferDeletes = true)
    load(e, three)
    load(e, Seq(Rec(1, "a"), Rec(3, "c")))
    deleted(rows(e)(2)) shouldBe true

    load(e, three) // the same content as before the delete

    deleted(rows(e)(2)) shouldBe false
    name(rows(e)(2)) shouldBe "b"
  }

  test("a key-only delete of a deleted row writes nothing, on repeated loads too") {
    val e = entity()
    load(e, three)
    load(e, Seq(keyOnlyDelete(2)))
    val gone = rows(e)(2)
    name(gone) shouldBe "b"

    load(e, Seq(keyOnlyDelete(2)))
    rows(e)(2) shouldBe gone
    summaries(load(e, Seq(keyOnlyDelete(2)))) shouldBe Seq(metrics(records = 1, deleted = 1))
    rows(e)(2) shouldBe gone
  }

  test("a delete of a live row only sets the flag, a delete of an unknown key adds nothing") {
    val e = entity()
    load(e, three)
    val before = rows(e)

    load(e, Seq(keyOnlyDelete(2), keyOnlyDelete(9)))
    val after = rows(e)

    after.keySet shouldBe Set(1, 2, 3)
    deleted(after(2)) shouldBe true
    name(after(2)) shouldBe "b"
    hash(after(2)) shouldBe hash(before(2))
    lastSeen(after(2)).after(lastSeen(before(2))) shouldBe true
  }

  test("a null deleted flag in the target counts as not deleted") {
    val e = entity()
    load(e, three)
    DeltaTable
      .forPath(spark, path(e))
      .update(col("ID") <= 2, Map(p("deleted") -> lit(null).cast("boolean")))
    val before = rows(e)

    summaries(load(e, Seq(Rec(1, "a"), keyOnlyDelete(2)))) shouldBe
      Seq(metrics(records = 2, unchanged = 1, deleted = 1))

    rows(e)(1) shouldBe before(1)
    deleted(rows(e)(2)) shouldBe true
    name(rows(e)(2)) shouldBe "b"
  }

  test("a destination without a deleted column gets it, and counts stay right") {
    val e = entity()
    load(e, three)
    spark.read
      .format("delta")
      .load(path(e))
      .drop(p("deleted"))
      .localCheckpoint()
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .partitionBy("Region")
      .save(path(e))
    val before = rows(e)
    val autoMerge = "spark.databricks.delta.schema.autoMerge.enabled"
    val previous = spark.conf.getOption(autoMerge)
    spark.conf.set(autoMerge, "true")
    try
      summaries(load(e, Seq(Rec(1, "a"), Rec(2, "B"), keyOnlyDelete(3)))) shouldBe
        Seq(metrics(records = 3, updated = 1, deleted = 1, unchanged = 1))
    finally
      previous.fold(spark.conf.unset(autoMerge))(spark.conf.set(autoMerge, _))

    deleted(rows(e)(3)) shouldBe true
    name(rows(e)(3)) shouldBe "c"
    name(rows(e)(1)) shouldBe name(before(1))
    lastSeen(rows(e)(1)) shouldBe lastSeen(before(1))
  }

  test("a null deleted flag in the source counts as not deleted") {
    val e = entity()
    load(e, three)
    val before = rows(e)

    summaries(load(e, Seq(Rec(1, "a", noFlag = true), Rec(2, "B", noFlag = true)))) shouldBe
      Seq(metrics(records = 2, updated = 1, unchanged = 1))

    rows(e)(1) shouldBe before(1)
    name(rows(e)(2)) shouldBe "B"
    lastSeen(rows(e)(2)).after(lastSeen(before(2))) shouldBe true
  }

  test("metrics with delete_missing and no delete from the source") {
    val e = entity(inferDeletes = true)
    load(e, three)

    summaries(load(e, Seq(Rec(1, "a"), Rec(2, "B", seq = 200L)))) shouldBe
      Seq(metrics(records = 2, updated = 1, unchanged = 1))

    deleted(rows(e)(3)) shouldBe true
  }

  test("a row with a hash in the old format is updated once") {
    val e = entity()
    load(e, three)
    DeltaTable
      .forPath(spark, path(e))
      .update(col("ID") === 2, Map(p("SourceHash") -> lit("0" * 64)))
    val before = rows(e)

    summaries(load(e, three)) shouldBe Seq(metrics(records = 3, updated = 1, unchanged = 2))
    val updated = rows(e)
    hash(updated(2)) shouldBe hash(updated(2)).take(19)
    lastSeen(updated(2)).after(lastSeen(before(2))) shouldBe true

    summaries(load(e, three)) shouldBe Seq(metrics(records = 3, unchanged = 3))
    rows(e) shouldBe updated
  }

  Seq(true, false).foreach { partitioned =>
    test(s"metrics of a mixed slice, partitioned $partitioned") {
      val e = entity(partitioned)
      load(e, Seq(Rec(1, "a"), Rec(2, "b"), Rec(3, "c"), Rec(4, "d"), Rec(5, "e")))
      load(e, Seq(keyOnlyDelete(3), keyOnlyDelete(5)))
      val before = rows(e)

      val reported = summaries(
        load(
          e,
          Seq(
            Rec(1, "a"),       // unchanged
            Rec(2, "B"),       // update
            Rec(3, "c"),       // restore
            keyOnlyDelete(4),  // delete
            keyOnlyDelete(5),  // already deleted
            Rec(6, "f"),       // insert
            keyOnlyDelete(7)   // unknown key
          )
        )
      )

      reported shouldBe Seq(
        metrics(records = 7, inserted = 1, updated = 2, deleted = 3, unchanged = 1)
      )
      rows(e)(1) shouldBe before(1)
      rows(e)(5) shouldBe before(5)
      deleted(rows(e)(3)) shouldBe false
      deleted(rows(e)(4)) shouldBe true
      rows(e).keySet shouldBe Set(1, 2, 3, 4, 5, 6)
    }

    test(s"metrics with delete_missing leave inferred deletes out, partitioned $partitioned") {
      val e = entity(partitioned, inferDeletes = true)
      load(e, three :+ Rec(4, "d") :+ Rec(5, "e", region = "south"))
      val before = rows(e)

      val reported =
        summaries(load(e, Seq(Rec(1, "a"), Rec(2, "B", seq = 200L), keyOnlyDelete(4))))

      reported shouldBe Seq(metrics(records = 3, updated = 1, deleted = 1, unchanged = 1))
      rows(e)(1) shouldBe before(1)
      deleted(rows(e)(3)) shouldBe true
      deleted(rows(e)(4)) shouldBe true
      // Only partitions in the slice are looked at.
      deleted(rows(e)(5)) shouldBe !partitioned
    }
  }

  test("metrics stay right when a processing time is used again") {
    val e    = entity()
    val time = Map("processing.time" -> "2025-05-05T12:00:00")
    load(e, three)
    summaries(load(e, Seq(keyOnlyDelete(1)), time)) shouldBe
      Seq(metrics(records = 1, deleted = 1))

    summaries(load(e, Seq(keyOnlyDelete(1), Rec(2, "B"), Rec(3, "c")), time)) shouldBe
      Seq(metrics(records = 3, updated = 1, deleted = 1, unchanged = 1))
  }

  test("metrics stay right when a row is restored under the same processing time") {
    val e    = entity()
    val time = Map("processing.time" -> "2025-05-05T12:00:00")
    load(e, three)
    load(e, Seq(keyOnlyDelete(1)), time)

    summaries(load(e, Seq(Rec(1, "a"), keyOnlyDelete(2)), time)) shouldBe
      Seq(metrics(records = 2, updated = 1, deleted = 1))

    deleted(rows(e)(1)) shouldBe false
    deleted(rows(e)(2)) shouldBe true
  }
}
