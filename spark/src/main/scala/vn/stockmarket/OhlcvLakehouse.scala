package vn.stockmarket

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.types._

object OhlcvLakehouse {
  private val rawRoots = Seq(
    "s3a://stock-raw/source=dnse/entity=ohlc_minute/",
    "s3a://stock-raw/backfill/source=dnse/entity=ohlc_minute/",
    // Current collector entity plus the legacy minute-index entity.
    "s3a://stock-raw/source=dnse/entity=ohlc_index_minute/",
    "s3a://stock-raw/backfill/source=dnse/entity=ohlc_index_minute/",
    "s3a://stock-raw/backfill/source=dnse/entity=ohlc_index/",
    "s3a://stock-raw/source=dnse/entity=ohlc_index/"
  )
  private val arrayFields = new StructType()
    .add("t", ArrayType(LongType, containsNull = true))
    .add("o", ArrayType(DoubleType, containsNull = true))
    .add("h", ArrayType(DoubleType, containsNull = true))
    .add("l", ArrayType(DoubleType, containsNull = true))
    .add("c", ArrayType(DoubleType, containsNull = true))
    .add("v", ArrayType(LongType, containsNull = true))
  private val rawSchema = new StructType()
    .add("source", StringType)
    .add("entity", StringType)
    .add("symbol", StringType)
    .add("market_type", StringType)
    .add("resolution", StringType)
    .add("dag_run_id", StringType)
    .add("fetched_at_utc", StringType)
    .add("to_date_local_inclusive", StringType)
    .add("from_date_local", StringType)
    .add("t", ArrayType(LongType, containsNull = true))
    .add("o", ArrayType(DoubleType, containsNull = true))
    .add("h", ArrayType(DoubleType, containsNull = true))
    .add("l", ArrayType(DoubleType, containsNull = true))
    .add("c", ArrayType(DoubleType, containsNull = true))
    .add("v", ArrayType(LongType, containsNull = true))
    .add("response", arrayFields)

  def main(args: Array[String]): Unit = {
    val endpoint = sys.env.getOrElse("MINIO_ENDPOINT", "http://stock-minio:9000")
    val access = sys.env.getOrElse("MINIO_ACCESS_KEY", sys.env.getOrElse("MINIO_ROOT_USER", ""))
    val secret = sys.env.getOrElse("MINIO_SECRET_KEY", sys.env.getOrElse("MINIO_ROOT_PASSWORD", ""))
    require(access.nonEmpty && secret.nonEmpty, "MinIO credentials are required in the Spark driver")

    val spark = SparkSession.builder().appName("stock-ohlcv-iceberg-lakehouse")
      .config("spark.hadoop.fs.s3a.endpoint", endpoint)
      .config("spark.hadoop.fs.s3a.path.style.access", "true")
      .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
      .config("spark.hadoop.fs.s3a.access.key", access)
      .config("spark.hadoop.fs.s3a.secret.key", secret)
      .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
      .getOrCreate()

    try {
      Seq("bronze", "silver", "gold").foreach(layer => spark.sql(s"CREATE NAMESPACE IF NOT EXISTS stock_lake.$layer"))

      val roots = rawRoots.filter { uri =>
        val path = new org.apache.hadoop.fs.Path(uri)
        path.getFileSystem(spark.sparkContext.hadoopConfiguration).exists(path)
      }
      require(roots.nonEmpty, "No minute data under stock-raw")
      val source = spark.read.option("mode", "FAILFAST").schema(rawSchema).option("multiLine", "true").option("recursiveFileLookup", "true")
        .json(roots: _*).withColumn("source_path", input_file_name())
      val pathDate = regexp_extract(col("source_path"), "(?:data_date|ingest_date)=([0-9]{4}-[0-9]{2}-[0-9]{2})", 1)
      val bronze = source.select(
        col("source_path"), col("source"), col("entity"), upper(trim(col("symbol"))).as("symbol"),
        coalesce(upper(trim(col("market_type"))),
          when(col("entity").startsWith("ohlc_index"), "INDEX").otherwise("STOCK")).as("market_type"),
        trim(col("resolution")).as("resolution"),
        col("dag_run_id"), col("fetched_at_utc"),
        coalesce(to_date(col("to_date_local_inclusive")), to_date(col("from_date_local")), to_date(pathDate)).as("data_date"),
        coalesce(col("t"), col("response.t")).as("t"),
        coalesce(col("o"), col("response.o")).as("o"),
        coalesce(col("h"), col("response.h")).as("h"),
        coalesce(col("l"), col("response.l")).as("l"),
        coalesce(col("c"), col("response.c")).as("c"),
        coalesce(col("v"), col("response.v")).as("v")
      )
      require(!bronze.isEmpty, "Empty Bronze input")

      bronze.writeTo("stock_lake.bronze.ohlcv_payload").using("iceberg")
        .tableProperty("format-version", "2").createOrReplace()

      val bronzeTable = spark.table("stock_lake.bronze.ohlcv_payload")
      val checked = validate(bronzeTable).persist()
      checked.filter(col("reject_reason").isNotNull)
        .writeTo("stock_lake.silver.ohlcv_rejected").using("iceberg")
        .tableProperty("format-version", "2").createOrReplace()
      val candles = deduplicate(checked).persist()
      require(!candles.isEmpty, "Refusing to replace Silver with no valid minutes")
      if (spark.catalog.tableExists("stock_lake.silver.ohlcv")) {
        val keys = Seq("market_type","trade_date")
        val previous = spark.table("stock_lake.silver.ohlcv").where("resolution = '1' AND market_type IN ('STOCK','INDEX') AND trade_date IS NOT NULL")
        require(previous.select("market_type","trade_date").distinct()
          .join(candles.select("market_type","trade_date").distinct(), keys, "left_anti").isEmpty,
          "Refresh would lose a market day. Check raw coverage and rejects.")
      }
      candles.writeTo("stock_lake.silver.ohlcv").using("iceberg")
        .partitionedBy(col("trade_date")).tableProperty("format-version", "2").createOrReplace()

      val silverTable = spark.table("stock_lake.silver.ohlcv")
      candles.unpersist()
      checked.unpersist()
      val gold = aggregateDaily(silverTable)
      gold.writeTo("stock_lake.gold.ohlcv_daily").using("iceberg")
        .partitionedBy(col("trade_date")).tableProperty("format-version", "2").createOrReplace()

      println("Iceberg refresh complete: bronze, silver and gold tables committed")
    } finally {
      spark.stop()
    }
  }

  def validate(bronzeTable: DataFrame): DataFrame = {
      val zipped = bronzeTable
        .filter(col("t").isNull || size(col("t")) > 0 || Seq("o","h","l","c","v").map(n => size(col(n)) > 0).reduce(_ || _))
        .withColumn("aligned", Seq("o","h","l","c","v").map(n =>
          col(n).isNotNull && size(col(n)) === size(col("t"))).reduce(_ && _))
        .select(col("aligned"), col("fetched_at_utc"),
        col("symbol"), coalesce(col("market_type"), lit("UNKNOWN")).as("market_type"),
        coalesce(col("resolution"), lit("UNKNOWN")).as("resolution"), col("source_path"), col("dag_run_id"),
        posexplode_outer(arrays_zip(col("t"), col("o"), col("h"), col("l"), col("c"), col("v"))).as(Seq("position","bar"))
      ).select(col("position"), col("aligned"), col("fetched_at_utc"),
        col("symbol"), col("market_type"), col("resolution"), col("source_path"), col("dag_run_id"),
        col("bar.t").cast("long").as("epoch_seconds"),
        to_timestamp(from_unixtime(col("bar.t").cast("long"))).as("trade_ts"),
        col("bar.o").cast("decimal(20,6)").as("open"), col("bar.h").cast("decimal(20,6)").as("high"),
        col("bar.l").cast("decimal(20,6)").as("low"), col("bar.c").cast("decimal(20,6)").as("close"),
        col("bar.v").cast("long").as("volume")
      ).withColumn("trade_date", to_date(col("trade_ts")))
        .withColumn("reject_reason",
          when(col("epoch_seconds").isNull, "missing_timestamp")
            .when(!col("aligned"), "array_length")
            .when(col("symbol").isNull || length(col("symbol")) === 0 ||
              !col("market_type").isin("STOCK","INDEX") || col("resolution") =!= "1", "identity")
            .when(col("epoch_seconds") <= 0 || col("epoch_seconds") >= 4102444800L ||
              col("epoch_seconds") % 60 =!= 0, "timestamp")
            .when(col("volume").isNull || col("volume") < 0, "volume")
            .when(Seq("open","high","low","close").map(n => col(n).isNull || col(n) <= 0).reduce(_ || _) ||
              col("low") > least(col("open"), col("close")) ||
              col("high") < greatest(col("open"), col("close")), "ohlc"))
      zipped
  }

  def deduplicate(checked: DataFrame): DataFrame = {
    val priority = Window.partitionBy("symbol","market_type","resolution","epoch_seconds")
      .orderBy(to_timestamp(col("fetched_at_utc")).desc_nulls_last, col("source_path").desc,
        col("position").desc)
    checked.filter(col("reject_reason").isNull)
      .withColumn("rn", row_number().over(priority)).where("rn = 1")
      .drop("aligned", "position", "reject_reason", "rn", "fetched_at_utc")
  }

  def aggregateDaily(silverTable: DataFrame): DataFrame = {
    val daily = silverTable.groupBy("symbol", "market_type", "resolution", "trade_date").agg(
        min_by(col("open"), col("epoch_seconds")).as("open"), max(col("high")).as("high"),
        min(col("low")).as("low"), max_by(col("close"), col("epoch_seconds")).as("close"),
        sum(col("volume")).cast("long").as("volume"), count(lit(1)).as("bar_count")
      )
    val identity = Seq("symbol", "market_type", "resolution")
    val sessions = daily.select("trade_date").distinct()
      .withColumn("reference_date", lag("trade_date", 1).over(Window.orderBy("trade_date")))
    val history = Window.partitionBy(identity.map(col): _*).orderBy("trade_date")
    val trailing = history.rowsBetween(-19, 0)
    daily.join(broadcast(sessions), Seq("trade_date"))
      .withColumn("ma20", when(count(lit(1)).over(trailing) === 20,
        avg(col("close")).over(trailing).cast("decimal(24,10)")))
      .withColumn("reference_close", when(lag("trade_date", 1).over(history) === col("reference_date"),
        lag("close", 1).over(history)))
      .withColumn("change", col("close") - col("reference_close"))
      .withColumn("change_pct", when(col("reference_close") > 0,
        col("change").cast("double") * 100.0 / col("reference_close")))
      .withColumn("updated_at", current_timestamp())
  }
}
