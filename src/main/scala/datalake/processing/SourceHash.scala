package datalake.processing

import java.util.Locale

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** The `SourceHash` the core strategies write: `x1:` followed by 16 hex digits of `xxhash64` over
  * the lower-cased name and the canonical value of every column that is not null, in name order.
  * Values are hashed in the type the destination stores them in, so that the hash of a slice and
  * the hash of a stored row can be compared.
  *
  * Released versions stored 64 hex digits, which can never carry the prefix.
  */
private[processing] object SourceHash {

  val Prefix: String = "x1:"

  final case class Input(name: String, value: Column, dataType: DataType)

  // Null struct fields are left out, so that a field without a value leaves no trace. Null array
  // elements and map values stay. Without the other options the text follows the session time zone
  // and drops microseconds.
  private val jsonOptions = Map(
    "ignoreNullFields"   -> "true",
    "timeZone"           -> "UTC",
    "timestampFormat"    -> "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
    "timestampNTZFormat" -> "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"
  )

  private val CharType = "(var)?char\\((\\d+)\\)".r

  def current(inputs: Seq[Input]): Column = {
    val values = inputs
      .sortBy(input => (input.name.toLowerCase(Locale.ROOT), input.name))
      .zipWithIndex
      .flatMap { case (input, index) =>
        val notNull = input.value.isNotNull
        val filled  = if (index == 0) splittingCodegen(notNull) else notNull
        // Null inputs do not move the hash, so a column without a value leaves no trace.
        Seq(
          when(filled, lit(input.name.toLowerCase(Locale.ROOT))),
          canonical(input.value, input.dataType)
        )
      }
    val hashed = if (values.isEmpty) Seq(lit(null).cast(StringType)) else values

    concat(lit(Prefix), lpad(lower(hex(xxhash64(hashed: _*))), 16, "0"))
  }

  /** The inputs of a slice value that goes into a column of the destination. A value that the
    * column cannot hold is also hashed as it is, so that the row counts as changed and the write
    * reports the problem.
    */
  def aligned(name: String, value: Column, from: DataType, target: StructField): Seq[Input] = {
    val asIs = lost(from, target).map { isLost =>
      // No column name holds a '!' followed by this, datalakeNormalize removes the space.
      Input(s"$name! lost", when(isLost(value), to_json(struct(value), jsonOptions)), StringType)
    }
    Input(name, conform(value, from, target), target.dataType) +: asIs.toSeq
  }

  /** The type of a destination column after a merge with schema evolution. As Delta does, it
    * appends the new fields of a slice to the fields of the destination, at every depth.
    */
  def evolved(slice: DataType, stored: DataType): DataType =
    (slice, stored) match {
      case (source: StructType, target: StructType) =>
        val kept = target.fields.map { field =>
          find(source, field.name)
            .fold(field)(f => field.copy(dataType = evolved(f.dataType, field.dataType)))
        }
        StructType(kept ++ source.fields.filter(f => find(target, f.name).isEmpty))
      case (source: ArrayType, target: ArrayType) =>
        target.copy(elementType = evolved(source.elementType, target.elementType))
      case (source: MapType, target: MapType) =>
        target.copy(valueType = evolved(source.valueType, target.valueType))
      case _ => stored
    }

  /** A flag such as `deleted` only takes part when it is set. */
  def flag(name: String, value: Column): Input =
    Input(name, when(value.try_cast(BooleanType), lit(true)), BooleanType)

  // Returns the condition unchanged. Whole-stage codegen would put all hashes of a projection in
  // one method that is too large for the JIT, which more than doubles the cost. A higher-order
  // function cannot be part of it, so one anywhere in the projection makes Spark split the code
  // into methods, without a session setting.
  private def splittingCodegen(condition: Column): Column =
    exists(array(condition), element => element)

  private def canonical(value: Column, dataType: DataType): Column =
    dataType match {
      case ByteType | ShortType | IntegerType | LongType => value.cast(LongType)
      case decimal: DecimalType => value.cast(DecimalType(38, decimal.scale))
      case _: ArrayType | _: StructType | _: MapType | VariantType =>
        to_json(value, jsonOptions)
      // A collation such as UTF8_LCASE would hide a change in case.
      case text: StringType if text != StringType => collate(value, "UTF8_BINARY")
      case StringType | BooleanType | FloatType | DoubleType | BinaryType | DateType |
          TimestampType | TimestampNTZType | CalendarIntervalType | NullType |
          _: YearMonthIntervalType | _: DayTimeIntervalType =>
        value
      case _ => value.try_cast(StringType)
    }

  // Whether char or varchar, and its length.
  private def charLength(field: StructField): Option[(Boolean, Int)] =
    if (!field.metadata.contains("__CHAR_VARCHAR_TYPE_STRING")) None
    else
      field.metadata.getString("__CHAR_VARCHAR_TYPE_STRING") match {
        case CharType(varying, length) => Some((varying == null, length.toInt))
        case _                         => None
      }

  private def sameType(from: DataType, to: StructField): Boolean =
    from == to.dataType && charLength(to).isEmpty

  private def element(dataType: DataType): StructField = StructField("element", dataType)

  private def find(struct: StructType, name: String): Option[StructField] =
    struct.fields.find(_.name == name).orElse(struct.fields.find(_.name.equalsIgnoreCase(name)))

  // The value as the column stores it, struct fields by name.
  private def conform(value: Column, from: DataType, to: StructField): Column =
    (from, to.dataType) match {
      case _ if sameType(from, to) => value
      case (source: StructType, target: StructType) =>
        val fields = target.fields.toSeq.map { field =>
          find(source, field.name)
            .map(f => conform(value.getField(f.name), f.dataType, field))
            .getOrElse(lit(null).cast(field.dataType))
            .as(field.name)
        }
        when(value.isNotNull, struct(fields: _*))
      case (source: ArrayType, target: ArrayType) =>
        transform(value, v => conform(v, source.elementType, element(target.elementType)))
      case (source: MapType, target: MapType) =>
        transform_values(
          value,
          (_, v) => conform(v, source.valueType, element(target.valueType))
        )
      case _ =>
        val cast = value.try_cast(to.dataType)
        charLength(to) match {
          case Some((true, length)) => when(cast.isNotNull, rpad(cast, length, " "))
          case _                    => cast
        }
    }

  // When the column cannot hold the value, or None when it always can.
  private def lost(from: DataType, to: StructField): Option[Column => Column] =
    (from, to.dataType) match {
      case _ if sameType(from, to) => None
      case (source: StructType, target: StructType) =>
        val checks = source.fields.toSeq.flatMap { f =>
          val check: Option[Column => Column] = find(target, f.name) match {
            case Some(field) => lost(f.dataType, field)
            case None        => Some(_.isNotNull)
          }
          check.map(isLost => (value: Column) => isLost(value.getField(f.name)))
        }
        if (checks.isEmpty) None
        else Some(value => checks.map(_(value)).reduce(_ || _))
      case (source: ArrayType, target: ArrayType) =>
        lost(source.elementType, element(target.elementType)).map { isLost => value =>
          coalesce(exists(value, v => isLost(v)), lit(false))
        }
      case (source: MapType, target: MapType) =>
        lost(source.valueType, element(target.valueType)).map { isLost => value =>
          coalesce(exists(map_values(value), v => isLost(v)), lit(false))
        }
      case _ =>
        Some { value =>
          val cast       = value.try_cast(to.dataType)
          val unreadable = value.isNotNull && cast.isNull
          charLength(to).fold(unreadable) { case (_, limit) =>
            unreadable || coalesce(length(rtrim(cast)) > limit, lit(false))
          }
        }
    }
}
