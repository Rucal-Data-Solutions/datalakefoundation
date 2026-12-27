package datalake.processing

import io.delta.tables.DeltaTable
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.scalatest.funsuite.AnyFunSuite
import datalake.metadata._

/** The summary of a Historic load counts the rows of the slice and the versions it closed. */
class HistoricMetricsSpec extends AnyFunSuite with SparkSessionTest with SummaryCapture {

  private var nextId = 9700

  private case class Rec(id: Int, name: String, seq: Long = 100L, region: String = "north")

  private def p(column: String): String = s"$randomPrefix$column"

  private def entity(table: Boolean = false, inferDeletes: Boolean = false): Entity = {
    nextId += 1
    val silver =
      if (table) {
        spark.sql("CREATE DATABASE IF NOT EXISTS historic_metrics_db")
        s""", "silver_table": "historic_metrics_db.t_${nextId}_$randomPrefix""""
      } else ""
    val settings = new StringMetadataSettings()
    settings.initialize(s"""
    {
      "environment": {
        "name": "DEBUG (HISTORIC METRICS TEST)",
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
        "name": "historic_metrics_$nextId",
        "enabled": true,
        "connection": "test_connection",
        "processtype": "historic",
        "watermark": [
          { "column_name": "SeqNr", "operation": "or", "operation_group": 0,
            "expression": "'$${last_value}'" }
        ],
        "columns": [
          { "name": "ID", "fieldroles": ["businesskey"] },
          { "name": "Region", "fieldroles": ["partition"] }
        ],
        "settings": { "delete_missing": $inferDeletes $silver },
        "transformations": []
      }]
    }""")
    new Metadata(settings, override_env).getEntity(nextId)
  }

  private def load(e: Entity, records: Seq[Rec], time: Option[String] = None): Unit = {
    import spark.implicits._
    // Distinct processing times.
    Thread.sleep(5)
    val name = s"slice_${e.Id}_${System.nanoTime()}.parquet"
    records
      .map(r => (r.id, r.seq, r.region, r.name))
      .toDF("ID", "SeqNr", "Region", "name")
      .write
      .parquet(s"${e.getPaths.bronzepath}/$name")
    new Processing(e, name, time.map("processing.time" -> _).toMap).Process(Historic)
    ()
  }

  private def report(e: Entity, records: Seq[Rec], time: Option[String] = None) =
    summaries(Historic)(load(e, records, time))

  private def read(e: Entity): DataFrame = e.getOutput.silver match {
    case PathLocation(path)   => spark.read.format("delta").load(path)
    case TableLocation(table) => spark.read.table(table)
  }

  private def current(e: Entity): Map[Int, String] =
    read(e)
      .where(col(p("IsCurrent")))
      .collect()
      .map(r => r.getAs[Int]("ID") -> r.getAs[String]("name"))
      .toMap

  private val three = Seq(Rec(1, "a"), Rec(2, "b"), Rec(3, "c"))

  test("changed rows only count as updated, not as negative inserts") {
    val e = entity()
    load(e, three)

    report(e, Seq(Rec(1, "A"), Rec(2, "B"))) shouldBe Seq(metrics(records = 2, updated = 2))

    current(e) shouldBe Map(1 -> "A", 2 -> "B", 3 -> "c")
    read(e).count() shouldBe 5
  }

  test("a slice with only unchanged rows changes nothing") {
    val e = entity()
    load(e, three)

    report(e, three) shouldBe Seq(metrics(records = 3, unchanged = 3))

    read(e).count() shouldBe 3
  }

  Seq(false, true).foreach { table =>
    val destination = if (table) "table" else "path"

    test(s"new, changed and unchanged rows are told apart, $destination destination") {
      val e = entity(table)
      load(e, three)

      report(e, Seq(Rec(1, "a"), Rec(2, "B"), Rec(4, "d"))) shouldBe
        Seq(metrics(records = 3, inserted = 1, updated = 1, unchanged = 1))

      current(e) shouldBe Map(1 -> "a", 2 -> "B", 3 -> "c", 4 -> "d")
      read(e).count() shouldBe 5
    }

    test(s"inferred deletes are counted apart from changed rows, $destination destination") {
      val e = entity(table, inferDeletes = true)
      load(e, three :+ Rec(4, "d") :+ Rec(5, "e", region = "south"))

      report(e, Seq(Rec(1, "a"), Rec(2, "B", seq = 200L), Rec(6, "f", seq = 200L))) shouldBe
        Seq(metrics(records = 3, inserted = 1, updated = 1, deleted = 2, unchanged = 1))

      // Only partitions in the slice are looked at.
      current(e) shouldBe Map(1 -> "a", 2 -> "B", 5 -> "e", 6 -> "f")
      read(e).where(col(p("deleted"))).count() shouldBe 2
    }
  }

  test("delete inference with nothing missing reports no deletes") {
    val e = entity(inferDeletes = true)
    load(e, three)

    val slice = Seq(Rec(1, "a"), Rec(2, "B", seq = 200L), Rec(3, "c"), Rec(4, "d", seq = 200L))

    report(e, slice) shouldBe Seq(metrics(records = 4, inserted = 1, updated = 1, unchanged = 2))

    read(e).count() shouldBe 5
  }

  Seq(false, true).foreach { inferDeletes =>
    test(s"an empty slice reports nothing, delete_missing $inferDeletes") {
      val e = entity(inferDeletes = inferDeletes)
      load(e, three)

      report(e, Nil) shouldBe Seq(metrics(records = 0))

      read(e).count() shouldBe 3
    }
  }

  test("a merge that is repeated after converting old hashes reports the second attempt") {
    val e = entity()
    load(e, three)
    DeltaTable
      .forPath(spark, e.getOutput.silver.asInstanceOf[PathLocation].path)
      .update(col("ID") === 2, Map(p("SourceHash") -> lit("0" * 64)))

    report(e, Seq(Rec(1, "A"), Rec(2, "b"), Rec(3, "c"))) shouldBe
      Seq(metrics(records = 3, updated = 1, unchanged = 2))
  }

  Seq(false, true).foreach { inferDeletes =>
    test(s"the new versions are a blind append, delete_missing $inferDeletes") {
      val e = entity(inferDeletes = inferDeletes)
      load(e, three)
      load(e, Seq(Rec(1, "A"), Rec(2, "b", seq = 200L), Rec(3, "c")))

      val append = DeltaTable
        .forPath(spark, e.getOutput.silver.asInstanceOf[PathLocation].path)
        .history(1)
        .head()

      append.getAs[String]("operation") shouldBe "WRITE"
      append.getAs[Boolean]("isBlindAppend") shouldBe true
    }
  }

  private val time = Some("2025-05-05T12:00:00")

  test("without delete inference the counts come from the merge alone, at a reused time too") {
    val e = entity()
    load(e, three)
    val slice = Seq(Rec(1, "A"), Rec(2, "b"), Rec(3, "c"))
    report(e, slice, time) shouldBe Seq(metrics(records = 3, updated = 1, unchanged = 2))

    report(e, slice, time) shouldBe Seq(metrics(records = 3, unchanged = 3))
  }

  test("a processing time that is used again gives no negative counts with delete inference") {
    val e = entity(inferDeletes = true)
    load(e, Seq(Rec(1, "a"), Rec(2, "b"), Rec(3, "c", seq = 200L)))
    val changed = Seq(Rec(1, "A", seq = 200L), Rec(2, "B", seq = 200L))
    load(e, changed :+ Rec(3, "c", seq = 200L), time)

    // The versions closed by the earlier run carry the same time, so which of the closed
    // rows were changed and which deleted cannot be told apart.
    val (Seq(reported), warned) = logged(Historic)(load(e, changed, time)): @unchecked

    warned.filter(_.contains("Check the table")) should have size 1

    reported.values.filter(_ < 0) shouldBe empty
    reported("inserted") + reported("updated") + reported("unchanged") shouldBe 2
    reported("updated") + reported("deleted") shouldBe 1
  }

  test("a normal load with delete inference does not warn about the table") {
    val e = entity(inferDeletes = true)
    load(e, three)

    warnings(Historic)(load(e, Seq(Rec(1, "A", seq = 200L), Rec(2, "b")))).filter(
      _.contains("Check the table")
    ) shouldBe empty
  }

  private def counts(records: Long, inserted: Long, closed: Long, newVersions: Option[Long]) = {
    val s = Historic.summarize(records, inserted, closed, newVersions)
    (s.inserted, s.updated, s.deleted, s.unchanged)
  }

  test("the counts stay within the slice whatever the raw numbers are") {
    // inserted, updated, deleted, unchanged
    counts(5, inserted = 1, closed = 2, newVersions = None) shouldBe ((1, 2, 0, 2))
    counts(5, inserted = 1, closed = 5, newVersions = Some(2L)) shouldBe ((1, 2, 3, 2))
    // Duplicate current rows in the destination: more closed than the slice has left.
    counts(3, inserted = 1, closed = 4, newVersions = None) shouldBe ((1, 2, 0, 0))
    counts(3, inserted = 1, closed = 4, newVersions = Some(4L)) shouldBe ((1, 2, 2, 0))
    // More new versions than closed, as with a reused processing time.
    counts(3, inserted = 0, closed = 1, newVersions = Some(2L)) shouldBe ((0, 1, 0, 2))
    // Metrics inflated or off after stage retries.
    counts(3, inserted = 7, closed = 2, newVersions = None) shouldBe ((3, 0, 0, 0))
    counts(3, inserted = -1, closed = -1, newVersions = Some(0L)) shouldBe ((0, 0, 0, 3))
  }
}
