package datalake.processing

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.execution.{ProjectExec, WholeStageCodegenExec}
import org.apache.spark.sql.functions._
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
    strings(df, current(df))

  private def hash(query: String): String = hashes(sql(query)).head

  private def current(df: DataFrame): Column =
    SourceHash.current(df.schema.fields.toSeq.map(f =>
      SourceHash.Input(f.name, col(s"`${f.name.replace("`", "``")}`"), f.dataType)
    ))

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

  test("null struct fields leave no trace in a nested value") {
    val same = Seq(
      "named_struct('a', 1)"        -> "named_struct('a', 1, 'b', CAST(NULL AS INT))",
      "array(named_struct('a', 1))" -> "array(named_struct('a', 1, 'b', CAST(NULL AS INT)))",
      "map('k', named_struct('a', 1))" ->
        "map('k', named_struct('a', 1, 'b', CAST(NULL AS INT)))"
    )
    for ((without, withNull) <- same)
      withClue(without)(hash(s"SELECT $without AS c") shouldBe hash(s"SELECT $withNull AS c"))
  }

  test("nested values that differ keep different hashes") {
    val empty = "named_struct('a', CAST(NULL AS INT))"
    val cases = Seq(
      Seq(empty, "CAST(NULL AS STRUCT<a: INT>)"),
      Seq(s"array($empty)", "array(CAST(NULL AS STRUCT<a: INT>))", s"array($empty, $empty)"),
      Seq(
        "map('k', CAST(NULL AS INT))",
        "map('j', CAST(NULL AS INT))",
        "CAST(map() AS MAP<STRING, INT>)"
      ),
      Seq(s"map('k', $empty)", "map('k', CAST(NULL AS STRUCT<a: INT>))"),
      Seq(
        "named_struct('a', 1, 'b', CAST(NULL AS INT))",
        "named_struct('a', CAST(NULL AS INT), 'b', 1)"
      ),
      Seq("""PARSE_JSON('{"a":null}')""", "PARSE_JSON('{}')")
    )
    for (values <- cases)
      withClue(values.head) {
        values.map(v => hash(s"SELECT $v AS c")).distinct.size shouldBe values.size
      }
  }

  test("a negative zero is the same as zero in a column, not inside a nested value") {
    for (number <- Seq("DOUBLE", "FLOAT")) {
      def both(value: String => String) =
        Seq("0.0", "-0.0").map(z => hash(s"SELECT ${value(s"CAST('$z' AS $number)")} AS c"))

      withClue(number) {
        both(v => v).distinct.size shouldBe 1
        both(v => s"named_struct('a', $v)").distinct.size shouldBe 2
        both(v => s"array($v)").distinct.size shouldBe 2
        both(v => s"map('k', $v)").distinct.size shouldBe 2
      }
    }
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
  }

  test("the hash keeps its projection out of whole-stage codegen") {
    def generated(df: DataFrame) =
      df.queryExecution.executedPlan
        .collect { case stage: WholeStageCodegenExec => stage.child }
        .flatMap(_.collect { case project: ProjectExec => project })

    val df = spark.range(10).selectExpr("id", "CAST(id AS STRING) AS name")

    generated(df.selectExpr("id + 1")) should not be empty
    generated(df.select(current(df))) shouldBe empty
  }

  // Whether the slice value hashes as the stored value of the silver type does.
  private def looksStored(value: String, silver: String): Boolean = {
    val slice  = sql(s"SELECT $value AS c")
    val stored = sql(s"SELECT $silver AS c")
    val inputs =
      SourceHash.aligned("c", col("c"), slice.schema.head.dataType, stored.schema.head)
    slice.select(SourceHash.current(inputs)).head().getString(0) == hashes(stored).head
  }

  test("a value is hashed as the destination stores it") {
    val cases = Seq(
      "'005'"                                     -> "5",
      "CAST(1.5 AS DECIMAL(18,2))"                -> "CAST(1.5 AS DECIMAL(38,18))",
      "TIMESTAMP_NTZ'2024-01-02 03:04:05'"        -> "TIMESTAMP'2024-01-02 03:04:05'",
      "named_struct('b', 2, 'a', 1)"              -> "named_struct('a', 1L, 'b', 2L)",
      "named_struct('a', 1)"                      -> "named_struct('a', 1, 'b', CAST(NULL AS INT))",
      "array(named_struct('a', '1'))"             -> "array(named_struct('a', 1))",
      "map('k', '1')"                             -> "map('k', 1)"
    )
    for ((value, silver) <- cases) withClue(value)(looksStored(value, silver) shouldBe true)
  }

  test("a value the destination cannot hold never looks like the stored one") {
    val cases = Seq(
      "'abc'"                             -> "CAST(NULL AS INT)",
      "3000000000L"                       -> "CAST(NULL AS INT)",
      "named_struct('a', 'abc')"          -> "named_struct('a', CAST(NULL AS INT))",
      "array('abc')"                      -> "array(CAST(NULL AS INT))",
      "map('k', 'abc')"                   -> "map('k', CAST(NULL AS INT))",
      "array(named_struct('a', 1, 'z', 2))" -> "array(named_struct('a', 1))"
    )
    for (mode <- Seq("true", "false"); (value, silver) <- cases) withConf(ansi -> mode) {
      withClue(s"$value, ansi $mode: ")(looksStored(value, silver) shouldBe false)
    }
  }
}
