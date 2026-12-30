package datalake.processing

import java.util.concurrent.{ Callable, CyclicBarrier, Executors }
import scala.jdk.CollectionConverters._

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.scalatest.funsuite.AnyFunSuite
import datalake.core.DatalakeException
import datalake.metadata._

/** `move_keys` false: a row per key and partition, in Merge and Historic. */
class MoveKeysSpec extends AnyFunSuite with SparkSessionTest with SummaryCapture {

  private var nextId = 9600

  private case class Rec(
      id: Int,
      name: String,
      adm: String = "a",
      seq: Long = 100L,
      year: Option[Int] = Some(2024),
      deleted: Boolean = false
  )

  // Often all that a source knows of a removed row.
  private def keyOnly(id: Int, adm: String = null): Rec =
    Rec(id, null, adm, 200L, deleted = true)

  private def p(column: String): String = s"$randomPrefix$column"

  /** Entities that write one table, one per administration. The administration is the partition
    * and not part of the business key, so their numbers overlap.
    */
  private def entities(
      count: Int,
      processType: String,
      deletes: Boolean = false,
      moveKeys: Option[String] = Some("false"),
      connectionMoveKeys: Option[String] = None,
      partitions: Seq[String] = Seq("Adm"),
      partitionInKey: Boolean = false
  ): Seq[Entity] = {
    val first = nextId + 1
    nextId += count
    val entityMove = moveKeys.fold("")(m => s""", "move_keys": $m""")
    val connectionMove = connectionMoveKeys.fold("")(m => s""""move_keys": $m""")
    val roles   = if (partitionInKey) """"businesskey", "partition"""" else """"partition""""
    val columns = partitions.map(c => s"""{ "name": "$c", "fieldroles": [$roles] }""")
    val all = (first until first + count).map { id =>
      s"""{
        "id": $id, "name": "adm_$id", "enabled": true, "destination": "adm_$first",
        "connection": "test_connection", "processtype": "$processType",
        "watermark": [ { "column_name": "SeqNr", "operation": "or", "operation_group": 0,
            "expression": "'$${last_value}'" } ],
        "columns": [ { "name": "ID", "fieldroles": ["businesskey"] }, ${columns.mkString(",")} ],
        "settings": { "delete_missing": $deletes $entityMove }, "transformations": []
      }"""
    }
    val settings = new StringMetadataSettings()
    settings.initialize(s"""
    {
      "environment": {
        "name": "MOVEKEYS", "timezone": "Europe/Amsterdam",
        "root_folder": "${testBasePath.replace("\\", "/")}",
        "raw_path": "/$${connection}/$${entity}", "bronze_path": "/$${connection}/$${entity}",
        "silver_path": "/$${connection}/$${destination}",
        "systemfield_prefix": "$randomPrefix", "output_method": "paths"
      },
      "connections": [
        { "name": "test_connection", "enabled": true, "settings": { $connectionMove } }
      ],
      "entities": [ ${all.mkString(",")} ]
    }""")
    val metadata = new Metadata(settings, override_env)
    (first until first + count).map(metadata.getEntity(_))
  }

  private def entity(
      processType: String,
      moveKeys: Option[String] = Some("false"),
      connectionMoveKeys: Option[String] = None
  ): Entity =
    entities(1, processType, false, moveKeys, connectionMoveKeys).head

  private def path(e: Entity): String = e.getOutput.silver match {
    case PathLocation(path)  => path
    case TableLocation(name) => fail(s"a path was expected, not $name")
  }

  private def read(e: Entity): DataFrame = spark.read.format("delta").load(path(e))

  private def frame(records: Seq[Rec]): DataFrame = {
    import spark.implicits._
    records
      .map(r => (r.id, r.seq, r.adm, r.name, r.year, r.deleted))
      .toDF("ID", "SeqNr", "Adm", "name", "Year", p("deleted"))
  }

  private def write(e: Entity, records: Seq[Rec]): String = {
    // Distinct processing times.
    Thread.sleep(5)
    val name = s"slice_${e.Id}_${System.nanoTime()}.parquet"
    frame(records).coalesce(1).write.parquet(s"${e.getPaths.bronzepath}/$name")
    name
  }

  private def run(e: Entity, name: String, strategy: Option[ProcessStrategy] = None): Unit = {
    new Processing(e, name).Process(strategy.getOrElse(e.ProcessType))
    ()
  }

  private def load(e: Entity, records: Rec*): Unit = run(e, write(e, records))

  private def isHistoric(e: Entity): Boolean = e.ProcessType.Name == Historic.Name

  /** Current rows as (administration, id, name, deleted), duplicates included. */
  private def current(e: Entity): Seq[(String, Int, String, Boolean)] = {
    val rows = if (isHistoric(e)) read(e).where(col(p("IsCurrent"))) else read(e)
    rows
      .select("Adm", "ID", "name", p("deleted"))
      .collect()
      .map(r => (String.valueOf(r.getString(0)), r.getInt(1), r.getString(2), r.getBoolean(3)))
      .toSeq
      .sortBy(x => (x._1, x._2, String.valueOf(x._3)))
  }

  private def live(records: Rec*) =
    records
      .map(r => (String.valueOf(r.adm), r.id, r.name, r.deleted))
      .sortBy(x => (x._1, x._2, String.valueOf(x._3)))

  private def gone(record: Rec) = (record.adm, record.id, record.name, true)

  private def removeDataFiles(e: Entity, adm: String): Unit = {
    val files =
      read(e).where(col("Adm") === adm).select(input_file_name()).distinct().collect()
    files should not be empty
    files.foreach(r => new java.io.File(new java.net.URI(r.getString(0))).delete() shouldBe true)
    // The trap works: reading everything hits the removed file.
    an[Exception] should be thrownBy read(e).collect()
    ()
  }

  private val two = Seq(Rec(1, "a1"), Rec(2, "a2"))

  for ((where, own, connection) <- Seq(
      ("entity", Some("false"), None),
      ("connection", None, Some("false")),
      ("entity, as text", Some(""""false""""), None),
      ("entity over the connection", Some("false"), Some("true"))
    )) {
    test(s"Historic with move_keys false on the $where keeps a current row per partition") {
      val e = entity("historic", own, connection)
      load(e, two: _*)

      load(e, Rec(1, "b1", "b"))

      current(e) shouldBe live(two :+ Rec(1, "b1", "b"): _*)
      read(e).count() shouldBe 3
    }
  }

  test("Historic logs a search outside the slice, and none with move_keys false") {
    for ((moveKeys, expected) <- Seq(None -> Seq("1 key(s) move."), Some("false") -> Nil)) {
      val e = entity("historic", moveKeys)
      load(e, two: _*)

      messages(Historic)(load(e, Rec(1, "b1", "b")))
        .filter(_.startsWith("Checked for keys outside"))
        .map(_.split("ms, ").last) shouldBe expected
    }
  }

  for ((where, own, connection) <- Seq(
      ("on the entity", Some("true"), Some("false")),
      ("nowhere", None, None)
    )) {
    test(s"Historic moves the current row with move_keys true $where") {
      val e = entity("historic", own, connection)
      load(e, two: _*)

      load(e, Rec(1, "b1", "b"))

      current(e) shouldBe live(Rec(2, "a2"), Rec(1, "b1", "b"))
      read(e).count() shouldBe 3
    }
  }

  test("Historic with move_keys false reads nothing outside the slice") {
    val e = entity("historic")
    load(e, two :+ Rec(3, "b3", "b"): _*)
    removeDataFiles(e, "a")

    // Key 1 is new for this partition, key 3 changes.
    load(e, Rec(1, "b1", "b"), Rec(3, "B3", "b", seq = 200L))

    read(e).where(col("Adm") === "b" && col(p("IsCurrent"))).count() shouldBe 2
  }

  private val invalid = Some(""""no"""")

  private def refused(e: Entity, records: Rec*): Unit = {
    val error = intercept[DatalakeException](load(e, records: _*))
    error.getMessage should include("move_keys")
    ()
  }

  test("Historic with another value for move_keys creates no table") {
    val e = entity("historic", invalid)

    refused(e, two: _*)

    new java.io.File(path(e)).exists() shouldBe false
  }

  test("Historic with another value for move_keys converts no hash and writes nothing") {
    val e = entity("historic", invalid)
    // A destination of an earlier version: no table property and another hash.
    run(e, write(e, two), Some(Full))
    spark.sql(s"UPDATE delta.`${path(e)}` SET `${p("SourceHash")}` = 'old'")
    def state = {
      val table = s"delta.`${path(e)}`"
      (
        spark.sql(s"DESCRIBE HISTORY $table").count(),
        spark.sql(s"SHOW TBLPROPERTIES $table").collect().map(_.toString).toSet,
        read(e).select(p("SourceHash")).collect().map(_.getString(0)).toSeq
      )
    }
    val before = state

    refused(e, Rec(1, "changed", seq = 200L))
    refused(e)

    state shouldBe before
  }

  for (processType <- Seq("merge", "historic")) {
    test(s"$processType: administrations with the same numbers keep their own rows") {
      val Seq(a, b) = entities(2, processType, deletes = true): @unchecked
      load(a, Rec(1, "a1"), Rec(2, "a2"), Rec(3, "a3"))
      load(b, Rec(1, "b1", "b"), Rec(2, "b2", "b"), Rec(3, "b3", "b"))

      // Historic closes a deleted row, Merge keeps it with the flag.
      def deleted(records: Rec*) = if (isHistoric(a)) Nil else records.map(gone)

      // Each changes a row, brings a new key and misses one.
      load(a, Rec(1, "A1", seq = 200L), Rec(3, "a3", seq = 200L), Rec(4, "a4", seq = 200L))
      val ofA = Seq(Rec(1, "A1"), Rec(3, "a3"), Rec(4, "a4"))
      val ofB = Seq(Rec(1, "b1", "b"), Rec(2, "b2", "b"), Rec(3, "b3", "b"))
      current(a) shouldBe (live(ofA ++ ofB: _*) ++ deleted(Rec(2, "a2"))).sorted

      load(b, Rec(1, "b1", "b", 200L), Rec(2, "B2", "b", 200L), Rec(5, "b5", "b", 200L))
      val newOfB = Seq(Rec(1, "b1", "b"), Rec(2, "B2", "b"), Rec(5, "b5", "b"))
      current(a) shouldBe
        (live(ofA ++ newOfB: _*) ++ deleted(Rec(2, "a2"), Rec(3, "b3", "b"))).sorted

      // A missing key of A comes back, B stays as it is.
      val before = current(a).filter(_._1 == "b")
      load(a, Rec(2, "a2", seq = 300L))
      current(a).filter(_._1 == "b") shouldBe before
      current(a).filter(x => x._1 == "a" && x._2 == 2) shouldBe live(Rec(2, "a2"))
    }

    test(s"$processType: with move_keys true a number moves to the last administration") {
      val Seq(a, b) = entities(2, processType, moveKeys = None): @unchecked
      load(a, two: _*)

      load(b, Rec(1, "b1", "b"), Rec(2, "b2", "b"))

      current(a) shouldBe live(Rec(1, "b1", "b"), Rec(2, "b2", "b"))
      read(a).count() shouldBe (if (isHistoric(a)) 4L else 2L)
    }
  }

  private def reported(e: Entity, records: Rec*): Seq[Map[String, Long]] =
    summaries(e.ProcessType)(load(e, records: _*))

  private def version(e: Entity): Long =
    spark.sql(s"DESCRIBE HISTORY delta.`${path(e)}`").agg(max("version")).head().getLong(0)

  for (processType <- Seq("merge", "historic")) {
    val rowsPerKey = if (processType == "historic") 1L else 0L

    test(s"$processType: a key in two partitions of the slice only changes in its own") {
      val e = entity(processType)
      load(e, Rec(1, "a1"))
      load(e, Rec(1, "b1", "b"), Rec(2, "b2", "b"))
      val slice = Seq(Rec(1, "A1", seq = 200L), Rec(2, "b2", "b"))

      reported(e, slice: _*) shouldBe Seq(metrics(records = 2, updated = 1, unchanged = 1))

      current(e) shouldBe live(Rec(1, "A1"), Rec(1, "b1", "b"), Rec(2, "b2", "b"))
      read(e).count() shouldBe 3 + rowsPerKey

      val before = version(e)
      reported(e, slice: _*) shouldBe Seq(metrics(records = 2, unchanged = 2))
      current(e) shouldBe live(Rec(1, "A1"), Rec(1, "b1", "b"), Rec(2, "b2", "b"))
      if (processType == "historic") version(e) shouldBe before
    }

    test(s"$processType: a new key leaves the row of another partition of the slice") {
      val e = entity(processType)
      load(e, Rec(2, "a2"))
      load(e, Rec(1, "b1", "b"), Rec(3, "b3", "b"))

      reported(e, Rec(1, "a1", seq = 200L), Rec(9, "b9", "b")) shouldBe
        Seq(metrics(records = 2, inserted = 2))

      current(e) shouldBe live(
        Rec(1, "a1"),
        Rec(2, "a2"),
        Rec(1, "b1", "b"),
        Rec(3, "b3", "b"),
        Rec(9, "b9", "b")
      )
      read(e).count() shouldBe 5
    }

    test(s"$processType: every partition column is part of what a row is") {
      val e = entities(1, processType, partitions = Seq("Adm", "Year")).head
      load(e, Rec(1, "a25", "a", year = Some(2025)), Rec(2, "b24", "b", year = Some(2024)))

      val slice = Seq(Rec(1, "a24", "a", year = Some(2024)), Rec(2, "b25", "b", year = Some(2025)))
      reported(e, slice: _*) shouldBe
        Seq(metrics(records = 2, inserted = 2))

      current(e).map(x => (x._1, x._2, x._3)) shouldBe
        Seq(("a", 1, "a24"), ("a", 1, "a25"), ("b", 2, "b24"), ("b", 2, "b25"))
    }

    test(s"$processType: an empty partition value is a partition of its own") {
      val e = entity(processType)
      load(e, Rec(1, "none", null))
      load(e, Rec(1, "a1"))

      // An empty text is stored as no value.
      reported(e, Rec(1, "None", "", 200L), Rec(2, "a2")) shouldBe
        Seq(metrics(records = 2, inserted = 1, updated = 1))

      current(e) shouldBe live(Rec(1, "None", null), Rec(1, "a1"), Rec(2, "a2"))
    }

    test(s"$processType: delete_missing takes a row that the slice lacks in its partition") {
      val e = entities(1, processType, deletes = true).head
      load(e, Rec(1, "a1"), Rec(2, "a2"))
      load(e, Rec(1, "b1", "b"), Rec(2, "b2", "b"))

      // Merge counts the delete records of the slice only.
      reported(e, Rec(1, "a1", seq = 200L), Rec(2, "b2", "b", 200L)) shouldBe
        Seq(metrics(records = 2, updated = 2, deleted = if (processType == "historic") 2 else 0))

      current(e).filterNot(_._4) shouldBe live(Rec(1, "a1"), Rec(2, "b2", "b"))
      current(e).filter(_._4) shouldBe
        (if (processType == "historic") Nil
         else Seq(gone(Rec(2, "a2")), gone(Rec(1, "b1", "b"))))
    }

    // As before: without a partition value it is looked for in every partition of the slice.
    test(s"$processType: a delete without a partition value finds the key in the slice") {
      val e = entity(processType)
      load(e, Rec(1, "a1"), Rec(2, "a2"))
      load(e, Rec(1, "b1", "b"))

      load(e, keyOnly(1), Rec(2, "a2"), Rec(3, "b3", "b"))

      val rows = current(e)
      rows.filter(_._2 == 1).map(_._4).distinct shouldBe Seq(true)
      rows.filter(_._2 == 1) should have size (if (processType == "historic") 1L else 2L)
      rows.filter(_._2 != 1) shouldBe live(Rec(2, "a2"), Rec(3, "b3", "b"))
    }

    test(s"$processType: a delete with a partition value stays in that partition") {
      val e = entity(processType)
      load(e, Rec(1, "a1"), Rec(2, "a2"))
      load(e, Rec(1, "b1", "b"))

      load(e, keyOnly(1, "a"), Rec(3, "b3", "b"))

      val rows = current(e)
      rows.filter(x => x._1 == "a" && x._2 == 1).map(_._4) shouldBe Seq(true)
      rows.filter(x => x._1 == "b") shouldBe live(Rec(1, "b1", "b"), Rec(3, "b3", "b"))
    }

    test(s"$processType: a delivered key is one row per partition") {
      val e = entities(1, processType, partitionInKey = true).head
      def delivered(records: (String, Int, String, String)*): Unit = {
        import spark.implicits._
        Thread.sleep(5)
        val name = s"slice_${e.Id}_${System.nanoTime()}.parquet"
        records
          .toDF(s"PK_${e.Destination}", "ID", "name", "Adm")
          .withColumn("SeqNr", lit(100L))
          .write
          .parquet(s"${e.getPaths.bronzepath}/$name")
        run(e, name)
      }
      delivered(("k1", 1, "a1", "a"), ("k2", 2, "a2", "a"))
      delivered(("k1", 1, "b1", "b"))

      delivered(("k1", 1, "A1", "a"), ("k2", 2, "b2", "b"))

      current(e) shouldBe live(
        Rec(1, "A1"),
        Rec(2, "a2"),
        Rec(1, "b1", "b"),
        Rec(2, "b2", "b")
      )
      // Twice in one partition fails as before.
      val before = current(e)
      an[Exception] should be thrownBy
        delivered(("k1", 1, "x", "a"), ("k1", 1, "y", "a"))
      current(e) shouldBe before
    }
  }

  test("historic: a delivered key twice in one partition fails when the destination has it") {
    val e = deliveredEntity("historic")
    deliver(e, Delivered("a1", "a", Some(2024)))
    val before = content(e)

    an[DuplicateBusinesskeyException] should be thrownBy
      deliver(e, Delivered("A1", "a", Some(2024)), Delivered("x", "a", Some(2024)))

    content(e) shouldBe before
  }

  // A record of a source that delivers the key.
  private case class Delivered(
      name: String,
      adm: String,
      year: Option[Int],
      deleted: Boolean = false,
      key: String = "k1"
  )

  // Partition columns Adm and Year, and a primary key that the source delivers.
  private def deliveredEntity(processType: String): Entity =
    entities(1, processType, partitions = Seq("Adm", "Year"), partitionInKey = true).head

  private def deliver(e: Entity, records: Delivered*): Unit = {
    import spark.implicits._
    Thread.sleep(5)
    val name = s"slice_${e.Id}_${System.nanoTime()}.parquet"
    records
      .map(r => (r.key, r.name, r.adm, r.year, r.deleted))
      .toDF(s"PK_${e.Destination}", "name", "Adm", "Year", p("deleted"))
      .withColumn("ID", lit(1))
      .withColumn("SeqNr", lit(100L))
      .write
      .parquet(s"${e.getPaths.bronzepath}/$name")
    run(e, name)
  }

  /** Every row as (administration, year, id, name, deleted, current), duplicates included. */
  private def content(e: Entity): Seq[String] = {
    val isCurrent = if (isHistoric(e)) col(p("IsCurrent")) else lit(true)
    read(e)
      .select(col("Adm"), col("Year"), col("ID"), col("name"), col(p("deleted")), isCurrent)
      .collect()
      .map(_.toSeq.map(String.valueOf).mkString(" "))
      .toSeq
      .sorted
  }

  private def row(
      adm: String,
      year: Any,
      id: Int,
      name: String,
      deleted: Boolean = false,
      current: Boolean = true
  ): String = Seq(adm, year, id, name, deleted, current).map(String.valueOf).mkString(" ")

  // Key 1 in every year of both administrations. B is older than the delete window.
  private def twoByTwo(e: Entity): Unit = {
    load(e, Rec(1, "b23", "b", 50L, Some(2023)))
    load(e, Rec(1, "b24", "b", 50L))
    load(e, Rec(1, "a23", "a", 100L, Some(2023)), Rec(4, "d", "a", 100L, Some(2023)))
    load(e, Rec(1, "a24"), Rec(2, "old"))
  }

  for {
    processType <- Seq("merge", "historic")
    deletes     <- Seq(false, true)
  } {
    test(s"$processType: a delete lacking the year stays in its administration, $deletes") {
      val e = entities(1, processType, deletes = deletes, partitions = Seq("Adm", "Year")).head
      twoByTwo(e)
      val slice = Seq(
        keyOnly(1, "a").copy(year = None),
        Rec(2, "x", "a", 200L),
        Rec(3, "n", "b", 200L, Some(2023))
      )

      load(e, slice: _*)

      val untouched = Seq(
        row("b", 2023, 1, "b23"),
        row("b", 2024, 1, "b24"),
        row("b", 2023, 3, "n")
      )
      val expected =
        if (processType == "merge")
          untouched ++ Seq(
            row("a", 2023, 1, "a23", deleted = true),
            row("a", 2024, 1, "a24", deleted = true),
            row("a", 2024, 2, "x"),
            row("a", 2023, 4, "d", deleted = deletes)
          )
        else
          untouched ++ Seq(
            row("a", 2023, 1, "a23", current = false),
            row("a", 2024, 1, "a24", current = false),
            row("a", null, 1, null, deleted = true),
            row("a", 2024, 2, "old", current = false),
            row("a", 2024, 2, "x"),
            row("a", 2023, 4, "d", deleted = deletes, current = !deletes)
          )
      content(e) shouldBe expected.sorted

      load(e, slice: _*)
      content(e) shouldBe expected.sorted
    }
  }

  for (processType <- Seq("merge", "historic")) {
    test(s"$processType: a delete lacking every partition value takes every row of the key") {
      val e = entities(1, processType, partitions = Seq("Adm", "Year")).head
      twoByTwo(e)

      load(
        e,
        keyOnly(1).copy(year = None),
        Rec(2, "old", "a", 100L),
        Rec(4, "d", "a", 100L, Some(2023)),
        Rec(3, "n", "b", 200L, Some(2023))
      )

      val of1 = content(e).filter(_.split(" ")(2) == "1")
      val rows = Seq(("b", 2023, "b23"), ("b", 2024, "b24"), ("a", 2023, "a23"), ("a", 2024, "a24"))
      of1 shouldBe (
        if (processType == "merge")
          rows.map { case (adm, year, name) => row(adm, year, 1, name, deleted = true) }
        else
          rows.map { case (adm, year, name) => row(adm, year, 1, name, current = false) } :+
            row(null, null, 1, null, deleted = true)
      ).sorted
    }

    // A source that delivers the key can give one row to two records of a slice.
    test(s"$processType: two records of a slice for one stored row fail and write nothing") {
      val e = entities(
        1,
        processType,
        partitions = Seq("Adm", "Year"),
        partitionInKey = true
      ).head
      def delivered(records: Delivered*): Unit = deliver(e, records: _*)
      val stored = Delivered("a", "a", Some(2024))
      delivered(stored)
      val before = content(e)
      val yearless = Delivered(null, "a", None, deleted = true)

      // Another key, so that the slice has the year of the stored row.
      val reach = Delivered("other", "a", Some(2024), key = "k2")

      for (slice <- Seq(
          Seq(yearless, Delivered(null, null, Some(2024), deleted = true)),
          Seq(yearless, stored),
          Seq(yearless, stored.copy(name = "changed")),
          Seq(yearless, yearless, reach)
        )) withClue(s"$slice: ") {
        an[Exception] should be thrownBy delivered(slice: _*)
        content(e) shouldBe before
      }
    }
  }

  for (processType <- Seq("merge", "historic")) {
    val historic = processType == "historic"

    test(s"$processType: a delivered key in two partitions of a slice loads again and again") {
      val e     = deliveredEntity(processType)
      val slice = Seq(Delivered("a1", "a", Some(2024)), Delivered("b1", "b", Some(2024)))
      def load(records: Seq[Delivered]) =
        summaries(e.ProcessType)(deliver(e, records: _*))

      // The first load of a table is logged by Full, so it has no summary here.
      deliver(e, slice: _*)
      val first = Seq(row("a", 2024, 1, "a1"), row("b", 2024, 1, "b1"))
      content(e) shouldBe first

      val before = version(e)
      load(slice) shouldBe Seq(metrics(records = 2, unchanged = 2))
      content(e) shouldBe first
      if (historic) version(e) shouldBe before

      load(slice.updated(0, slice.head.copy(name = "A1"))) shouldBe
        Seq(metrics(records = 2, updated = 1, unchanged = 1))
      content(e) shouldBe (Seq(row("a", 2024, 1, "A1"), row("b", 2024, 1, "b1")) ++
        (if (historic) Seq(row("a", 2024, 1, "a1", current = false)) else Nil)).sorted
    }

    test(s"$processType: a delete for one partition goes with a row for another") {
      val e = deliveredEntity(processType)
      deliver(e, Delivered("a1", "a", Some(2024)), Delivered("b1", "b", Some(2024)))

      deliver(
        e,
        Delivered(null, "a", None, deleted = true),
        Delivered("B1", "b", Some(2024))
      )

      content(e) shouldBe (
        if (historic)
          Seq(
            row("a", 2024, 1, "a1", current = false),
            row("a", null, 1, null, deleted = true),
            row("b", 2024, 1, "b1", current = false),
            row("b", 2024, 1, "B1")
          )
        else Seq(row("a", 2024, 1, "a1", deleted = true), row("b", 2024, 1, "B1"))
      ).sorted
    }

    test(s"$processType: a partition value of another type than in the destination is found") {
      val e = entities(1, processType, partitions = Seq("Year")).head
      load(e, Rec(1, "one"), Rec(2, "two", year = Some(2025)))
      def asText(records: Rec*): Unit = {
        Thread.sleep(5)
        val name = s"slice_${e.Id}_${System.nanoTime()}.parquet"
        frame(records)
          .withColumn("Year", col("Year").cast("string"))
          .write
          .parquet(s"${e.getPaths.bronzepath}/$name")
        run(e, name)
      }
      val slice = Seq(Rec(1, "ONE"), Rec(2, "two", year = Some(2025)))
      val expected = (Seq(row("a", 2024, 1, "ONE"), row("a", 2025, 2, "two")) ++
        (if (historic) Seq(row("a", 2024, 1, "one", current = false)) else Nil)).sorted

      summaries(e.ProcessType)(asText(slice: _*)) shouldBe
        Seq(metrics(records = 2, updated = 1, unchanged = 1))
      content(e) shouldBe expected
      summaries(e.ProcessType)(asText(slice: _*)) shouldBe
        Seq(metrics(records = 2, unchanged = 2))
      content(e) shouldBe expected
    }

    def lostDeletes(e: Entity, records: Rec*): Seq[String] =
      warnings(e.ProcessType)(load(e, records: _*)).filter(_.contains("delete record(s)"))

    test(s"$processType: deletes without any partition value in the slice are warned about") {
      val e = entity(processType)
      load(e, Rec(1, "a1"), Rec(2, "b2", "b"))

      lostDeletes(e, keyOnly(1), keyOnly(2, "")) shouldBe Seq(
        "2 delete record(s) of the slice have no value for partition column(s) Adm, and " +
          "neither has any other record of the slice. With \"move_keys\" false only the empty " +
          "partition is searched for them, so rows in other partitions are not deleted."
      )

      val kept = Seq(row("a", 2024, 1, "a1"), row("b", 2024, 2, "b2"))
      // Historic adds a deleted version in the empty partition.
      val added = Seq(1, 2).map(id => row(null, 2024, id, null, deleted = true))
      content(e) shouldBe (kept ++ (if (historic) added else Nil)).sorted
    }

    test(s"$processType: deletes next to a row with a partition value raise no warning") {
      val e = entity(processType)
      load(e, Rec(1, "a1"), Rec(2, "b2", "b"))

      lostDeletes(e, keyOnly(1), Rec(3, "c3")) shouldBe Nil
      lostDeletes(e, Rec(4, "d4", null)) shouldBe Nil
    }
  }

  /** Runs the loads at the same moment. */
  private def together(loads: Seq[() => Unit]): Unit = {
    val pool = Executors.newFixedThreadPool(loads.size)
    val gate = new CyclicBarrier(loads.size)
    val tasks = loads.map { l =>
      new Callable[Unit] {
        def call(): Unit = {
          gate.await()
          l()
        }
      }
    }
    try pool.invokeAll(tasks.asJava).asScala.foreach(_.get())
    finally pool.shutdown()
  }

  // Four rows of which the first two change every round, and a new key a round.
  private def slice(adm: Int, round: Int): Seq[Rec] =
    (0 until 4 + round).map { i =>
      Rec(i, s"v${if (i < 2) round else 0}", s"adm$adm", 100L + round)
    }

  for (processType <- Seq("full", "merge", "historic")) {
    test(s"$processType: administrations load one table at the same time") {
      val all = entities(2, processType)
      all.zipWithIndex.foreach { case (e, adm) => load(e, slice(adm, 0): _*) }

      for (round <- 1 to 2) {
        val names = all.zipWithIndex.map { case (e, adm) => write(e, slice(adm, round)) }
        together(all.zip(names).map { case (e, name) => () => run(e, name) })

        current(all.head) shouldBe live(all.indices.flatMap(slice(_, round)): _*)
      }
    }
  }
}
