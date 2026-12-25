package datalake.processing

import org.apache.spark.sql.{Column, DataFrame, Row}
import org.apache.spark.sql.execution.{ProjectExec, WholeStageCodegenExec}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite
import datalake.metadata._

class SourceHashSpec extends AnyFunSuite with SparkSessionTest {

  private val ansi     = "spark.sql.ansi.enabled"
  private val timeZone = "spark.sql.session.timeZone"

  private def withConf[T](settings: (String, String)*)(body: => T): T = {
    val before = settings.map { case (k, _) => k -> spark.conf.getOption(k) }
    settings.foreach { case (k, v) => spark.conf.set(k, v) }
    try body
    finally
      before.foreach {
        case (k, Some(v)) => spark.conf.set(k, v)
        case (k, None)    => spark.conf.unset(k)
      }
  }

  private def sql(query: String): DataFrame = spark.sql(query)

  private def strings(df: DataFrame, c: Column): Seq[String] =
    df.select(c).collect().map(_.getString(0)).toSeq

  private def hashes(df: DataFrame): Seq[String] =
    strings(df, SourceHash.current(df.schema, df.columns.toSeq))

  private def hash(query: String): String = hashes(sql(query)).head

  // The expression the released versions use, spelled out so that the test does not follow along
  // when the production code changes.
  private def released(columns: Seq[String]): Column =
    sha2(concat_ws("", columns.map(c => col(s"`$c`").cast("string")): _*), 256)

  private def pairs(values: Seq[(String, String)]): DataFrame = {
    import spark.implicits._
    values.toDF("a", "b")
  }

  test("rows that the old hash confused all differ") {
    val df = pairs(
      Seq(
        ("x", null),
        (null, "x"),
        ("ab", "c"),
        ("a", "bc"),
        ("", null),
        (null, null),
        (null, ""),
        ("b", "x"),
        (null, "b")
      )
    )
    val result = hashes(df)

    result.distinct.size shouldBe 9
    result.foreach(_ should fullyMatch regex "x1:[0-9a-f]{16}")
  }

  test("the format of the hash is fixed") {
    // Changing this value makes every stored row count as changed.
    hash("SELECT 1 AS id, 'a' AS name, CAST(1.50 AS DECIMAL(10,2)) AS price") shouldBe
      "x1:6cd60be5bfcb3984"
  }

  test("an extra column without values and another column order give the same hash") {
    hash("SELECT 'x' AS a, CAST(NULL AS STRING) AS b") shouldBe
      hash("SELECT CAST(NULL AS INT) AS new, CAST(NULL AS STRING) AS b, 'x' AS a")
  }

  test("the case of a column name does not change the hash") {
    hash("SELECT 1 AS Name") shouldBe hash("SELECT 1 AS NAME")
  }

  test("wider integer and decimal types give the same hash") {
    val results = Seq(
      "int"      -> "decimal(10,2)",
      "bigint"   -> "decimal(20,2)",
      "smallint" -> "decimal(38,2)"
    ).map { case (i, d) => hash(s"SELECT CAST(5 AS $i) AS i, CAST(1.5 AS $d) AS d") }

    results.distinct.size shouldBe 1
  }

  test("the hash does not depend on ANSI mode or time zone") {
    val query = """SELECT CAST(5 AS INT) AS i,
      CAST(0 AS DECIMAL(38,18)) AS d, CAST(2.5 AS DOUBLE) AS f, X'4142' AS b,
      DATE'2024-01-02' AS dd, TIMESTAMP'2024-01-02 03:04:05.123456 UTC' AS ts,
      TIMESTAMP_NTZ'2024-01-02 03:04:05' AS ntz,
      ARRAY(CAST(0.0000001 AS DECIMAL(38,18)), NULL) AS ar,
      NAMED_STRUCT('x', CAST(NULL AS INT), 'y', TIMESTAMP'2024-01-02 03:04:05 UTC') AS st,
      MAP('a', CAST(0 AS DECIMAL(38,18))) AS mp,
      TO_VARIANT_OBJECT(NAMED_STRUCT('t', TIMESTAMP'2024-01-02 03:04:05 UTC')) AS vr,
      INTERVAL '1' DAY AS iv, true AS bo"""

    // The literals are fixed instants, so only the hashing sees the session settings.
    val results = for {
      mode <- Seq("true", "false")
      zone <- Seq("UTC", "Europe/Amsterdam")
    } yield withConf(ansi -> mode, timeZone -> zone)(hash(query))

    results.distinct.size shouldBe 1
  }

  test("a change in microseconds inside a struct is seen") {
    val results = Seq("123456", "123999").map(micros =>
      hash(s"SELECT NAMED_STRUCT('x', TIMESTAMP'2024-01-02 03:04:05.$micros') AS s")
    )
    results.distinct.size shouldBe 2
  }

  test("null elements and null fields are part of the value") {
    val arrays = Seq("ARRAY(1, NULL)", "ARRAY(NULL, 1)", "ARRAY(1)", "NULL", "ARRAY()")
    arrays.map(a => hash(s"SELECT CAST($a AS ARRAY<INT>) AS a")).distinct.size shouldBe 5
  }

  test("map and variant columns are hashed") {
    val results = Seq(
      """SELECT MAP('a', 1) AS m, PARSE_JSON('{"k":1}') AS v""",
      """SELECT MAP('a', 2) AS m, PARSE_JSON('{"k":1}') AS v""",
      """SELECT MAP('a', 1) AS m, PARSE_JSON('{"k":2}') AS v"""
    ).map(hash)
    results.distinct.size shouldBe 3
  }

  test("a change in case only is seen in a case-insensitive collation") {
    val results = Seq("abc", "ABC").map(v => hash(s"SELECT COLLATE('$v', 'UTF8_LCASE') AS a"))
    results.distinct.size shouldBe 2
  }

  test("column names with dots, spaces and backticks work") {
    val df = sql("SELECT 1 AS `a.b`, 'x' AS `c d`, CAST(0 AS DECIMAL(38,18)) AS `e``f`")
    hashes(df).head should startWith(SourceHash.Prefix)
    df.select(SourceHash.legacy(df.columns.toSeq)).count() shouldBe 1
    val forms = SourceHash.legacyForms(df.schema, df.columns.toSeq)
    forms.size shouldBe 2
    df.select(forms: _*).count() shouldBe 1
  }

  private val decimalTypes =
    Seq((38, 18), (18, 8), (10, 7), (38, 38), (7, 7), (20, 10), (18, 6), (18, 2), (38, 0))

  // Negative, zero, null, around the switch to scientific notation and random magnitudes.
  private def decimals(precision: Int, scale: Int): DataFrame = {
    val random = new scala.util.Random(precision * 100 + scale)
    val values = Seq("0", "1", "-3", "12.5", "0.000001", "0.00000099", "-0.0000001", "0.00000012",
      "0.0000001", "-0.000001") ++ Seq.fill(300)(
      (if (random.nextBoolean()) "-" else "") + "0." + "0" * random.nextInt(16) +
        random.nextInt(Int.MaxValue)
    )
    val limit = java.math.BigDecimal.TEN.pow(precision - scale)
    val rows = values
      .map(v => new java.math.BigDecimal(v).setScale(scale, java.math.RoundingMode.DOWN))
      .filter(_.abs.compareTo(limit) < 0)
      .map(Row(_)) :+ Row(null)
    spark.createDataFrame(
      java.util.Arrays.asList(rows: _*),
      new StructType().add("c", DecimalType(precision, scale))
    )
  }

  test("the legacy hash is the released one in both ANSI modes") {
    for (mode <- Seq("true", "false")) withConf(ansi -> mode) {
      val df = sql("""SELECT 1 AS i, CAST(0 AS DECIMAL(38,18)) AS d, CAST(NULL AS STRING) AS n,
        ARRAY(CAST(0 AS DECIMAL(38,18))) AS a, NAMED_STRUCT('x', 1, 'y', NULL) AS s,
        MAP('k', 1) AS m, TIMESTAMP'2024-01-02 03:04:05' AS t""")
      val columns = df.columns.toSeq
      strings(df, SourceHash.legacy(columns)) shouldBe strings(df, released(columns))
      strings(df, SourceHash.legacyForms(df.schema, columns).head) shouldBe
        strings(df, released(columns))
    }
  }

  test("both ANSI forms of the legacy hash are recognised in either mode") {
    for ((precision, scale) <- decimalTypes) {
      val df      = decimals(precision, scale)
      val columns = df.columns.toSeq
      val byMode = Seq("true", "false").map(mode =>
        mode -> withConf(ansi -> mode)(strings(df, released(columns)))
      ).toMap

      for (mode <- Seq("true", "false")) withConf(ansi -> mode) {
        val forms = SourceHash.legacyForms(df.schema, columns).map(f => strings(df, f))
        withClue(s"decimal($precision,$scale), ansi $mode: ") {
          forms.size shouldBe (if (scale > 6) 2 else 1)
          forms should contain(byMode("true"))
          forms should contain(byMode("false"))
        }
      }
    }
  }

  test("a small decimal scale at any depth gives a second legacy form") {
    val nested = Seq(
      "NAMED_STRUCT('x', CAST(0 AS DECIMAL(38,18)))",
      "ARRAY(NAMED_STRUCT('x', CAST(0 AS DECIMAL(10,7))))",
      "MAP('k', CAST(0 AS DECIMAL(10,7)))",
      "MAP(CAST(0 AS DECIMAL(10,7)), 1)"
    )
    for (value <- nested) {
      val df = sql(s"SELECT $value AS c")
      withClue(value)(SourceHash.legacyForms(df.schema, Seq("c")).size shouldBe 2)
    }
    val none = sql("SELECT NAMED_STRUCT('x', CAST(0 AS DECIMAL(38,6))) AS c, 'a' AS s")
    SourceHash.legacyForms(none.schema, none.columns.toSeq).size shouldBe 1
  }

  test("the hash keeps its projection out of whole-stage codegen") {
    def generated(df: DataFrame) =
      df.queryExecution.executedPlan
        .collect { case stage: WholeStageCodegenExec => stage.child }
        .flatMap(_.collect { case project: ProjectExec => project })

    val df = spark.range(10).selectExpr("id", "CAST(id AS STRING) AS name")

    generated(df.selectExpr("id + 1")) should not be empty
    generated(df.select(SourceHash.current(df.schema, df.columns.toSeq))) shouldBe empty
  }

  test("a stored hash is unchanged, changed or neither") {
    import spark.implicits._
    val df = Seq("new", "old1", "old2", "other", null).toDF("stored")
    val legacy = Seq(lit("old1"), lit("old2"))

    def matching(c: Column): Seq[String] = df.where(c).collect().map(_.getString(0)).toSeq

    matching(SourceHash.unchanged(col("stored"), lit("new"), legacy)) shouldBe
      Seq("new", "old1", "old2")
    matching(SourceHash.changed(col("stored"), lit("new"), legacy)) shouldBe Seq("other")
    matching(SourceHash.unchanged(col("stored"), lit("new"), Nil)) shouldBe Seq("new")
    matching(SourceHash.changed(col("stored"), lit("new"), Nil)) shouldBe
      Seq("old1", "old2", "other")
  }
}
