package datalake.processing

import io.delta.tables.DeltaTable
import org.apache.spark.sql.DataFrame
import org.scalatest.funsuite.AnyFunSuite
import datalake.metadata._

import scala.util.Try

class MergeSchemaBehaviourSpec extends AnyFunSuite with SparkSessionTest {

  private val autoMerge = "spark.databricks.delta.schema.autoMerge.enabled"

  private def entity(id: Int, processtype: String): Entity = {
    val settings = new StringMetadataSettings()
    settings.initialize(s"""
    {
      "environment": {
        "name": "DEBUG (SCHEMA TEST)",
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
        "name": "schema_${processtype}_$id",
        "enabled": true,
        "connection": "test_connection",
        "processtype": "$processtype",
        "watermark": [],
        "columns": [{ "name": "ID", "fieldroles": ["businesskey"] }],
        "settings": {},
        "transformations": []
      }]
    }""")
    new Metadata(settings, override_env).getEntity(id)
  }

  private def process(e: Entity, df: DataFrame, strategy: ProcessStrategy): Unit = {
    val slice = s"slice_${e.Id}_${System.nanoTime()}.parquet"
    df.write.parquet(s"${e.getPaths.bronzepath}/$slice")
    new Processing(e, slice).Process(strategy)
    ()
  }

  private def path(e: Entity): String = e.getOutput.silver.asInstanceOf[PathLocation].path

  private def read(e: Entity): DataFrame = spark.read.format("delta").load(path(e))

  private def rows(df: DataFrame, columns: String*): List[String] =
    df.selectExpr(columns: _*).orderBy("ID").collect().map(_.mkString("|")).toList

  private def withAutoMerge[T](enabled: Boolean)(body: => T): T = {
    spark.conf.set(autoMerge, enabled.toString)
    try body
    finally spark.conf.unset(autoMerge)
  }

  private def version(e: Entity): Long =
    DeltaTable.forPath(spark, path(e)).history(1).head().getAs[Long]("version")

  private def sql(query: String): DataFrame = spark.sql(query)

  // Recorded from `updateAll` and `insertAll`. With autoMerge Merge updates a struct field by
  // field: fields the source no longer delivers are kept and a null struct becomes a struct of
  // nulls. Historic only inserts.
  private def nestedOutcomes(ptype: String): Seq[String] = {
    val merge     = ptype == "merge"
    val reordered = """1|{"x":2,"y":3} 2|{"x":2,"y":3}"""
    val array     = """1|[{"x":2,"y":3}] 2|[{"x":2,"y":3}]"""
    val unresolved = "failed DELTA_UPDATE_SCHEMA_MISMATCH_EXPRESSION"
    val mismatch   = "failed DATATYPE_MISMATCH.DATA_DIFF_TYPES"
    Seq(
      s"false struct extra: $unresolved",
      s"false struct missing: $unresolved",
      s"false struct reordered: $reordered",
      s"false array missing: $unresolved",
      s"false array reordered: $array",
      "false null: 1|null 2|null",
      s"false null missing: $unresolved",
      s"false null target: $unresolved",
      s"false field case: $unresolved",
      s"false deep missing: $unresolved",
      s"false deep null: $unresolved",
      s"false missing and extra: $unresolved",
      s"true struct extra: $mismatch",
      if (merge) """true struct missing: 1|{"x":2,"y":1} 2|{"x":2}"""
      else """true struct missing: 1|{"x":2} 2|{"x":2}""",
      s"true struct reordered: $reordered",
      """true array missing: 1|[{"x":2}] 2|[{"x":2}]""",
      s"true array reordered: $array",
      if (merge) "true null: 1|{} 2|null" else "true null: 1|null 2|null",
      if (merge) """true null missing: 1|{"y":1} 2|{}""" else "true null missing: 1|null 2|{}",
      """true null target: 1|{"x":2} 2|{"x":2}""",
      if (merge) """true field case: 1|{"x":2,"y":1} 2|{"x":2}"""
      else """true field case: 1|{"x":2} 2|{"x":2}""",
      if (merge) """true deep missing: 1|{"x":2,"n":{"a":2,"b":1}} 2|{"x":2,"n":{"a":2}}"""
      else """true deep missing: 1|{"x":2,"n":{"a":2}} 2|{"x":2,"n":{"a":2}}""",
      if (merge) """true deep null: 1|{"x":2,"n":{"b":1}} 2|{"x":2,"n":{}}"""
      else """true deep null: 1|{"x":2} 2|{"x":2,"n":{}}""",
      s"true missing and extra: $mismatch"
    )
  }

  // The strategy objects need a Spark session, so they are only looked up inside the tests.
  private def strategyFor(ptype: String): ProcessStrategy = {
    spark
    if (ptype == "historic") Historic else Merge
  }

  for ((ptype, base) <- Seq(("merge", 8100), ("historic", 8200))) {
    lazy val strategy = strategyFor(ptype)

    test(s"$ptype: a missing source column fails before anything is written without autoMerge") {
      val e = entity(base + 1, ptype)
      process(e, sql("SELECT 1 AS ID, 'a' AS name, 'x' AS extra"), strategy)
      val before = version(e)

      withAutoMerge(false) {
        val error = intercept[org.apache.spark.sql.AnalysisException] {
          process(e, sql("SELECT 2 AS ID, 'b' AS name"), strategy)
        }
        error.getMessage should include("extra")
      }
      version(e) shouldBe before
    }

    test(s"$ptype: a missing source column is kept and inserted as null with autoMerge") {
      val e = entity(base + 2, ptype)
      process(e, sql("SELECT 1 AS ID, 'a' AS name, 'x' AS extra"), strategy)

      withAutoMerge(true) {
        process(e, sql("SELECT 1 AS ID, 'a2' AS name UNION ALL SELECT 2, 'b'"), strategy)
      }

      val current =
        if (ptype == "historic") read(e).where(s"${randomPrefix}IsCurrent") else read(e)
      // Merge leaves an unmatched column of an updated row alone, Historic appends a new version
      // without it.
      val kept = if (ptype == "historic") "null" else "x"
      rows(current, "ID", "name", "extra") shouldBe List(s"1|a2|$kept", "2|b|null")
    }

    test(s"$ptype: a new source column is added with autoMerge") {
      val e = entity(base + 3, ptype)
      process(e, sql("SELECT 1 AS ID, 'a' AS name"), strategy)

      withAutoMerge(true) {
        process(e, sql("SELECT 1 AS ID, 'a2' AS name, 'x' AS added UNION ALL SELECT 2,'b','y'"),
          strategy)
      }

      val current =
        if (ptype == "historic") read(e).where(s"${randomPrefix}IsCurrent") else read(e)
      rows(current, "ID", "name", "added") shouldBe List("1|a2|x", "2|b|y")
      read(e).columns.filter(_.startsWith("__")) shouldBe empty
    }

    test(s"$ptype: columns that differ only in case match the target and keep its casing") {
      val e = entity(base + 4, ptype)
      process(e, sql("SELECT 1 AS ID, 'a' AS Name"), strategy)

      for ((enabled, value) <- Seq((false, "b"), (true, "c"))) {
        Thread.sleep(5)
        withAutoMerge(enabled) {
          process(e, sql(s"SELECT 1 AS ID, '$value' AS NAME"), strategy)
        }
        val current =
          if (ptype == "historic") read(e).where(s"${randomPrefix}IsCurrent") else read(e)
        rows(current, "ID", "Name") shouldBe List(s"1|$value")
        current.columns should contain("Name")
        current.columns should not contain "NAME"
      }
    }

    test(s"$ptype: nested struct fields follow the Delta rules") {
      // Value of the source in the second load, per shape of the nested column.
      val shapes = Seq(
        ("struct extra", "named_struct('x', 1, 'y', 1)", "named_struct('x', 2, 'y', 3, 'z', 4)"),
        ("struct missing", "named_struct('x', 1, 'y', 1)", "named_struct('x', 2)"),
        ("struct reordered", "named_struct('x', 1, 'y', 1)", "named_struct('y', 3, 'x', 2)"),
        ("array missing", "array(named_struct('x', 1, 'y', 1))", "array(named_struct('x', 2))"),
        (
          "array reordered",
          "array(named_struct('x', 1, 'y', 1))",
          "array(named_struct('y', 3, 'x', 2))"
        ),
        ("null", "named_struct('x', 1, 'y', 1)", "CAST(NULL AS STRUCT<x: INT, y: INT>)"),
        ("null missing", "named_struct('x', 1, 'y', 1)", "CAST(NULL AS STRUCT<x: INT>)"),
        ("null target", "CAST(NULL AS STRUCT<x: INT, y: INT>)", "named_struct('x', 2)"),
        ("field case", "named_struct('x', 1, 'y', 1)", "named_struct('X', 2)"),
        (
          "deep missing",
          "named_struct('x', 1, 'n', named_struct('a', 1, 'b', 1))",
          "named_struct('x', 2, 'n', named_struct('a', 2))"
        ),
        (
          "deep null",
          "named_struct('x', 1, 'n', named_struct('a', 1, 'b', 1))",
          "named_struct('x', 2, 'n', CAST(NULL AS STRUCT<a: INT>))"
        ),
        (
          "missing and extra",
          "named_struct('x', 1, 'y', 1)",
          "named_struct('x', 2, 'z', 4)"
        )
      )
      val outcomes = for {
        (enabled, i) <- Seq(false, true).zipWithIndex
        ((label, first, next), j) <- shapes.zipWithIndex
      } yield {
        val e = entity(base + 40 + i * shapes.size + j, ptype)
        process(e, sql(s"SELECT 1 AS ID, $first AS s"), strategy)
        Thread.sleep(5)
        val result = Try(withAutoMerge(enabled) {
          process(e, sql(s"SELECT 1 AS ID, $next AS s UNION ALL SELECT 2, $next"), strategy)
        })
        val current =
          if (ptype == "historic") read(e).where(s"${randomPrefix}IsCurrent") else read(e)
        val outcome =
          if (result.isSuccess) rows(current, "ID", "to_json(s)").mkString(" ")
          else
            result.failed.get match {
              case error: org.apache.spark.SparkThrowable => s"failed ${error.getCondition}"
              case error                                  => s"failed ${error.getClass}"
            }
        s"$enabled $label: $outcome"
      }
      info(outcomes.mkString("\n"))
      outcomes shouldBe nestedOutcomes(ptype)
    }

    test(s"$ptype: a generated column absent from the source") {
      val outcomes = for ((enabled, i) <- Seq(false, true).zipWithIndex) yield {
        val e = entity(base + 30 + i, ptype)
        process(e, sql("SELECT 1 AS ID, 'a' AS name"), strategy)
        val existing = read(e)
        val data = spark.createDataFrame(
          java.util.Arrays.asList(existing.collect(): _*),
          existing.schema
        )
        val builder = DeltaTable.replace(spark).location(path(e))
        existing.schema.fields.foreach(f => builder.addColumn(f.name, f.dataType))
        builder
          .addColumn(
            DeltaTable.columnBuilder(spark, "doubled").dataType("INT")
              .generatedAlwaysAs("ID * 2").build()
          )
          .execute()
        data.write.format("delta").mode("append").save(path(e))

        Thread.sleep(5)
        val result = Try(withAutoMerge(enabled) {
          process(e, sql("SELECT 1 AS ID, 'b' AS name UNION ALL SELECT 2, 'c'"), strategy)
        })
        val current =
          if (ptype == "historic") read(e).where(s"${randomPrefix}IsCurrent") else read(e)
        val outcome =
          if (result.isSuccess) rows(current, "ID", "name", "doubled").mkString(" ")
          else "failed: " + result.failed.get.getMessage.take(200)
        s"$enabled: $outcome"
      }
      info(outcomes.mkString("\n"))
      outcomes.head should startWith("false: failed: [DELTA_MERGE_UNRESOLVED_EXPRESSION]")
      outcomes(1) shouldBe "true: 1|b|2 2|c|4"
    }
  }

  test("merge: nested field names with dots and backticks are updated with autoMerge") {
    val e = entity(8302, "merge")
    def nested(value: Int) =
      sql(s"SELECT 1 AS ID, named_struct('a.b', $value, 'c`d', $value) AS s")
    process(e, nested(1), strategyFor("merge"))

    withAutoMerge(true)(process(e, nested(2), strategyFor("merge")))

    rows(read(e), "ID", "s.`a.b`", "s.`c``d`") shouldBe List("1|2|2")
  }

  test("historic: a new source column without autoMerge") {
    val e = entity(8301, "historic")
    process(e, sql("SELECT 1 AS ID, 'a' AS name"), Historic)
    val before = version(e)
    Thread.sleep(5)
    val result = Try(withAutoMerge(false) {
      process(e, sql("SELECT 1 AS ID, 'b' AS name, 'x' AS added"), Historic)
    })
    // Current behaviour, not a wish: the old version is closed and the append then fails.
    result.isFailure shouldBe true
    version(e) - before shouldBe 1
    read(e).where(s"${randomPrefix}IsCurrent").count() shouldBe 0
  }
}
