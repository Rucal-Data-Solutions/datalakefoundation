package datalake.processing

import scala.collection.mutable.ListBuffer

import io.delta.tables.DeltaTable
import org.apache.logging.log4j.LogManager
import org.apache.logging.log4j.core.{LogEvent, Logger => CoreLogger}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions._
import org.scalatest.funsuite.AnyFunSuite
import datalake.core.WatermarkData
import datalake.metadata._

/** Runs on tables that hold the hash of the released versions. Those are written with
  * `applyTransforms`, which gives the exact frame a released full load stored.
  */
class HashMigrationSpec extends AnyFunSuite with SparkSessionTest {

  private val ansi      = "spark.sql.ansi.enabled"
  private val autoMerge = "spark.databricks.delta.schema.autoMerge.enabled"

  private var nextId = 9000

  private def p(column: String): String = s"$randomPrefix$column"

  private def withConf[T](key: String, value: Boolean)(body: => T): T = {
    val before = spark.conf.getOption(key)
    spark.conf.set(key, value.toString)
    try body
    finally
      before match {
        case Some(v) => spark.conf.set(key, v)
        case None    => spark.conf.unset(key)
      }
  }

  private def entity(processtype: String, table: Boolean, inferDeletes: Boolean = false): Entity = {
    nextId += 1
    val id = nextId
    val silver =
      if (table) s""", "silver_table": "migration_db.t_${id}_${randomPrefix}""""
      else ""
    val settings = new StringMetadataSettings()
    settings.initialize(s"""
    {
      "environment": {
        "name": "DEBUG (MIGRATION TEST)",
        "timezone": "Europe/Amsterdam",
        "root_folder": "${testBasePath.replace("\\", "/")}",
        "raw_path": "/$${connection}/$${entity}",
        "bronze_path": "/$${connection}/$${entity}",
        "silver_path": "/$${connection}/$${destination}",
        "systemfield_prefix": "${randomPrefix}",
        "output_method": "paths"
      },
      "connections": [{ "name": "test_connection", "enabled": true, "settings": {} }],
      "entities": [{
        "id": $id,
        "name": "migration_${processtype}_$id",
        "enabled": true,
        "connection": "test_connection",
        "processtype": "$processtype",
        "watermark": [
          { "column_name": "SeqNr", "operation": "or", "operation_group": 0,
            "expression": "'$${last_value}'" }
        ],
        "columns": [
          { "name": "ID", "fieldroles": ["businesskey"] },
          { "name": "Region", "fieldroles": ["partition"] },
          { "name": "name", "newname": "full_name" }
        ],
        "settings": { "delete_missing": $inferDeletes $silver },
        "transformations": []
      }]
    }""")
    new Metadata(settings, override_env).getEntity(id)
  }

  private def strategy(processtype: String): ProcessStrategy = {
    spark
    if (processtype == "historic") Historic else Merge
  }

  // id, name, note: the region follows from the id, price is zero so both ANSI forms differ.
  private def source(rows: (Int, String, String)*): DataFrame = {
    val values = rows
      .map { case (id, name, note) =>
        val region = if (id % 2 == 0) "even" else "odd"
        def text(s: String) = if (s == null) "CAST(NULL AS STRING)" else s"'$s'"
        s"($id, ${id}L, '$region', ${text(name)}, ${text(note)})"
      }
      .mkString(", ")
    spark
      .sql(s"SELECT * FROM VALUES $values AS t(ID, SeqNr, Region, name, note)")
      .withColumn("price", expr("CAST(0 AS DECIMAL(38,18))"))
  }

  private def slice(e: Entity, df: DataFrame): String = {
    val name = s"slice_${e.Id}_${System.nanoTime()}.parquet"
    df.write.parquet(s"${e.getPaths.bronzepath}/$name")
    name
  }

  private def process(e: Entity, df: DataFrame, s: ProcessStrategy): Unit = {
    // Distinct processing times, Historic finds the closed versions by their ValidTo.
    Thread.sleep(5)
    new Processing(e, slice(e, df)).Process(s)
    ()
  }

  private def read(e: Entity): DataFrame = e.getOutput.silver match {
    case PathLocation(path)  => spark.read.format("delta").load(path)
    case TableLocation(name) => spark.read.table(name)
  }

  private def deltaTable(e: Entity): DeltaTable = e.getOutput.silver match {
    case PathLocation(path)  => DeltaTable.forPath(spark, path)
    case TableLocation(name) => DeltaTable.forName(spark, name)
  }

  // Stores the rows as a released version did with this ANSI mode.
  private def writeOld(e: Entity, df: DataFrame, ansiMode: Boolean): Unit =
    withConf(ansi, ansiMode) {
      val name       = slice(e, df)
      val processing = new Processing(e, name)
      val frame = processing.applyTransforms(
        spark.read.parquet(s"${e.getPaths.bronzepath}/$name"),
        name,
        skipCache = true
      )
      val writer = frame.write.format("delta").mode("append").partitionBy("Region")
      e.getOutput.silver match {
        case PathLocation(path) => writer.save(path)
        case TableLocation(table) =>
          spark.sql("CREATE DATABASE IF NOT EXISTS migration_db")
          writer.saveAsTable(table)
      }
    }

  private case class Stored(
      id: Int,
      name: String,
      hash: String,
      current: Boolean,
      deleted: Boolean,
      versioning: String,
      lastSeen: String,
      row: String
  )

  private def stored(e: Entity): List[Stored] = {
    val df       = read(e)
    val historic = df.columns.contains(p("IsCurrent"))
    df.columns.filter(_.startsWith("__")) shouldBe empty
    df.collect()
      .map { r =>
        def text(c: String) = String.valueOf(r.getAs[Any](c))
        Stored(
          r.getAs[Int]("ID"),
          r.getAs[String]("full_name"),
          text(p("SourceHash")),
          !historic || r.getAs[Boolean](p("IsCurrent")),
          r.getAs[Boolean](p("deleted")),
          if (historic) Seq("ValidFrom", "ValidTo", "IsCurrent").map(c => text(p(c))).mkString("|")
          else "",
          text(p("lastSeen")),
          r.toString
        )
      }
      .toList
      .sortBy(s => (s.id, !s.current, s.versioning))
  }

  private def current(rows: List[Stored]): Map[Int, Stored] =
    rows.filter(_.current).map(r => r.id -> r).toMap

  private val isNew = "x1:[0-9a-f]{16}"
  private val isOld = "[0-9a-f]{64}"

  private def rowsWritten(e: Entity, after: Long): Long =
    deltaTable(e)
      .history()
      .where(col("version") > after)
      .select("operation", "operationMetrics")
      .collect()
      .flatMap { r =>
        val metrics = r.getMap[String, String](1)
        // A merge also reports the rows it copied along as output rows.
        val changes =
          if (r.getString(0) == "MERGE")
            Seq("numTargetRowsUpdated", "numTargetRowsInserted", "numTargetRowsDeleted")
          else Seq("numOutputRows")
        changes.map(metrics(_).toLong)
      }
      .sum

  private def version(e: Entity): Long =
    deltaTable(e).history(1).head().getAs[Long]("version")

  // The processing summary is only visible in the log context.
  private def summaries(strategyLogger: String)(body: => Unit): List[String] = {
    val seen = ListBuffer.empty[String]
    val appender = new AbstractAppender("summary", null, null, false, Property.EMPTY_ARRAY) {
      override def append(event: LogEvent): Unit =
        if (event.getMessage.getFormattedMessage == "Processing complete")
          seen += String.valueOf(event.getContextData.getValue[String]("data"))
    }
    val logger = LogManager.getLogger(strategyLogger).asInstanceOf[CoreLogger]
    val level  = logger.getLevel
    appender.start()
    logger.addAppender(appender)
    logger.setLevel(org.apache.logging.log4j.Level.INFO)
    try body
    finally {
      logger.removeAppender(appender)
      logger.setLevel(level)
    }
    seen.toList
  }

  for {
    processtype <- Seq("merge", "historic")
    table       <- Seq(false, true)
    runAnsi     <- Seq(true, false)
  } {
    val where = if (table) "table" else "path"

    test(s"$processtype on a $where with mixed hashes converts without changes, ansi $runAnsi") {
      val e = entity(processtype, table)

      // Row 5 already has the new hash, rows 1 and 2 were written with ANSI on, 3 and 4 with off.
      writeOld(e, source((1, "a", "n"), (2, "b", "n")), ansiMode = true)
      writeOld(e, source((3, "c", "n"), (4, "d", "n")), ansiMode = false)
      writeOld(e, source((5, "e", "n")), ansiMode = true)
      withConf(autoMerge, false) {
        process(e, source((5, "e", "changed once")), strategy(processtype))
      }
      val before = current(stored(e))
      before(5).hash should fullyMatch regex isNew
      Seq(1, 2, 3, 4).foreach(id => before(id).hash should fullyMatch regex isOld)

      // The key arrives in another case than the metadata and the table use.
      val next = source(
        (1, "a", "n"),
        (2, "B", "n"),
        (3, "c", "n"),
        (5, "e", "changed once"),
        (6, "f", "n")
      ).withColumnRenamed("ID", "id")

      val logger = if (processtype == "historic") Historic.getClass else Merge.getClass
      val reported = withConf(ansi, runAnsi) {
        summaries(logger.getName)(process(e, next, strategy(processtype)))
      }
      info(reported.mkString)

      val rows  = stored(e)
      val after = current(rows)
      read(e).columns.toSet should not contain "id"
      Seq(1, 2, 3, 5, 6).foreach(id => after(id).hash should fullyMatch regex isNew)
      after(2).name shouldBe "B"
      after(6).name shouldBe "f"
      after(4).row shouldBe before(4).row

      Seq(1, 3, 5).foreach { id =>
        after(id).versioning shouldBe before(id).versioning
        if (processtype == "historic") {
          rows.count(_.id == id) shouldBe before.get(id).size + (if (id == 5) 1 else 0)
          after(id).lastSeen shouldBe before(id).lastSeen
        } else {
          rows.count(_.id == id) shouldBe 1
          after(id).lastSeen should not be before(id).lastSeen
        }
      }

      if (processtype == "historic") {
        rows.count(_.id == 2) shouldBe 2
        rows.filter(r => r.id == 2 && !r.current).map(_.hash) shouldBe List(before(2).hash)

        val written = version(e)
        withConf(ansi, runAnsi)(process(e, next, Historic))
        stored(e) shouldBe rows
        rowsWritten(e, written) shouldBe 0
      }
    }
  }

  for (processtype <- Seq("merge", "historic")) {

    test(s"$processtype sees a move between columns once the row is converted") {
      val e = entity(processtype, table = false)
      writeOld(e, source((1, "x", null)), ansiMode = true)

      // Invisible to the released hash, so the converting run cannot tell these apart either.
      process(e, source((1, "x", null)), strategy(processtype))
      current(stored(e))(1).hash should fullyMatch regex isNew

      process(e, source((1, null, "x")), strategy(processtype))

      current(stored(e))(1).name shouldBe null
      stored(e).size shouldBe (if (processtype == "historic") 2 else 1)
    }

    test(s"$processtype gives no new versions for a new column without values") {
      val e = entity(processtype, table = false)
      writeOld(e, source((1, "a", "n"), (3, "c", "n")), ansiMode = true)

      withConf(autoMerge, true) {
        process(
          e,
          source((1, "a", "n"), (3, "c", "n")).withColumn("extra", lit(null).cast("string")),
          strategy(processtype)
        )
      }

      read(e).columns should contain("extra")
      stored(e).size shouldBe 2
      stored(e).foreach(_.hash should fullyMatch regex isNew)
    }

    test(s"$processtype marks deleted and missing rows on a table with old hashes") {
      val e = entity(processtype, table = false, inferDeletes = true)
      def flagged(df: DataFrame, deleted: Int*) =
        df.withColumn(p("deleted"), col("ID").isin(deleted: _*))

      writeOld(
        e,
        flagged(source((1, "a", "n"), (2, "b", "n"), (3, "c", "n"), (5, "e", "n"))),
        ansiMode = false
      )
      implicit val env: Environment = e.Environment
      new WatermarkData(e.Id).WriteWatermark(Seq((e.Watermark.head, 1L)))

      process(
        e,
        flagged(source((1, "a", "n"), (2, "b", "n"), (5, "e", "n")), 2),
        strategy(processtype)
      )

      val rows = stored(e)
      val last = rows.groupBy(_.id).map { case (id, versions) =>
        id -> versions.maxBy(v => (v.current, v.versioning))
      }
      Seq(1, 5).foreach { id =>
        last(id).deleted shouldBe false
        last(id).hash should fullyMatch regex isNew
        rows.count(_.id == id) shouldBe 1
      }
      last(2).deleted shouldBe true
      last(3).deleted shouldBe true
      last(3).hash should fullyMatch regex isOld
    }

    test(s"$processtype leaves old hashes alone on an empty slice and on deleted rows only") {
      val e = entity(processtype, table = false)
      writeOld(e, source((1, "a", "n"), (3, "c", "n")), ansiMode = true)
      val before = stored(e)

      process(e, source((1, "a", "n")).limit(0), strategy(processtype))
      stored(e) shouldBe before

      process(e, source((1, "a", "n")).withColumn(p("deleted"), lit(true)), strategy(processtype))
      current(stored(e))(3) shouldBe current(before)(3)
      current(stored(e))(1).deleted shouldBe true
    }

    test(s"$processtype keeps a hash that the source delivers") {
      val e = entity(processtype, table = false)
      def hashed(name: String, hash: String) =
        source((1, name, "n")).withColumn(p("SourceHash"), lit(hash))

      process(e, hashed("a", "first"), strategy(processtype))
      stored(e).map(_.hash) shouldBe List("first")

      process(e, hashed("ignored", "first"), strategy(processtype))
      stored(e).map(s => (s.name, s.hash)) shouldBe List(("a", "first"))

      process(e, hashed("b", "second"), strategy(processtype))
      current(stored(e))(1).hash shouldBe "second"
      current(stored(e))(1).name shouldBe "b"
    }
  }

  // Decimals with more than 6 decimals: ANSI off wrote zero and values closer to zero than
  // 0.000001 as 0E-18 or 1E-7, ANSI on in full. The flag tells whether the two forms differ.
  private val nestedDecimals = Seq(
    ("zero in a struct", "named_struct('d', CAST(0 AS DECIMAL(38,18)))", true),
    ("zero in a list", "array(CAST(0 AS DECIMAL(10,7)))", true),
    ("zero in a map", "map('k', CAST(0 AS DECIMAL(38,18)))", true),
    ("a small value in a struct", "named_struct('d', CAST(-0.0000001 AS DECIMAL(38,18)))", true),
    ("0.000001 in a struct", "named_struct('d', CAST(0.000001 AS DECIMAL(38,18)))", false)
  )

  for ((label, value, differs) <- nestedDecimals; writtenAnsi <- Seq(true, false)) {
    val versions = if (differs && !writtenAnsi) 2 else 1

    test(s"historic with ANSI on, $label written with ANSI $writtenAnsi") {
      val e  = entity("historic", table = false)
      val df = source((1, "a", "n")).withColumn("nested", expr(value))
      writeOld(e, df, ansiMode = writtenAnsi)

      withConf(ansi, true) {
        process(e, df, Historic)
        stored(e).size shouldBe versions
        current(stored(e))(1).hash should fullyMatch regex isNew

        val written = version(e)
        process(e, df, Historic)
        stored(e).size shouldBe versions
        rowsWritten(e, written) shouldBe 0
      }
    }

    test(s"historic with ANSI off, $label written with ANSI $writtenAnsi") {
      val e  = entity("historic", table = false)
      val df = source((1, "a", "n")).withColumn("nested", expr(value))
      writeOld(e, df, ansiMode = writtenAnsi)

      withConf(ansi, false)(process(e, df, Historic))

      stored(e).size shouldBe 1
      current(stored(e))(1).hash should fullyMatch regex isNew
    }
  }

  for (table <- Seq(false, true)) {
    val where = if (table) "table" else "path"

    test(s"full loads and first runs on a $where write the new hash and no helper column") {
      withConf(autoMerge, true) {
        Seq("merge", "historic").foreach { processtype =>
          val first = entity(processtype, table)
          process(first, source((1, "a", "n")), strategy(processtype))
          stored(first).map(_.hash).head should fullyMatch regex isNew

          val existing = entity(processtype, table)
          writeOld(existing, source((1, "a", "n")), ansiMode = true)
          val columns = read(existing).columns.toSeq
          process(existing, source((1, "a", "n")), Full)
          stored(existing).map(_.hash).head should fullyMatch regex isNew
          read(existing).columns.toSeq shouldBe columns
        }
      }
    }
  }
}
