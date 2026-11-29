/*
 * ASSIGNMENT 2: DataFrame Operations and Spark Architecture
 * Title       : Sales Data Processing and Business Intelligence Using Spark DataFrames
 *
 * Run         : sbt run                 (normal run)
 *               sbt "run --hold 300"    (keeps the Spark UI at http://localhost:4040 open for 300 s)
 */

import org.apache.spark.SparkContext
import org.apache.spark.sql.{Column, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object SalesAnalysis {

  private var sc: SparkContext = _

  /** Sum rounded to 2 decimals, shown as a plain number (no scientific notation). */
  private def money(c: Column): Column = round(c, 2).cast("decimal(16,2)")

  private def banner(title: String): Unit = {
    if (sc != null) sc.setJobDescription(title.trim)   // label the jobs of each task in the Spark UI
    println()
    println("=" * 90)
    println(s"  $title")
    println("=" * 90)
  }

  private def time[T](block: => T): (T, Double) = {
    val t0 = System.nanoTime()
    val r  = block
    (r, (System.nanoTime() - t0) / 1e6)
  }

  def main(args: Array[String]): Unit = {
    val holdSeconds = args.sliding(2).collectFirst { case Array("--hold", n) => n.toInt }.getOrElse(0)
    val dataPath    = args.sliding(2).collectFirst { case Array("--data", p) => p }.getOrElse("data/sales_data.csv")

    val spark = SparkSession.builder()
      .appName("Assignment2-SalesAnalysis-DataFrame")
      .master("local[4]")
      .config("spark.sql.shuffle.partitions", "8")   // small dataset -> fewer shuffle partitions
      .config("spark.ui.port", "4040")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    sc = spark.sparkContext
    import spark.implicits._

    banner("SPARK APPLICATION STARTED")
    println(s"Spark version : ${spark.version}")
    println(s"Master        : ${spark.sparkContext.master}")
    println(s"Spark UI      : ${spark.sparkContext.uiWebUrl.getOrElse("n/a")}")

    // -------------------------------------------------------------------------
    // TASK 1 & 2: Load the CSV dataset into a Spark DataFrame
    // -------------------------------------------------------------------------
    val schema = StructType(Seq(
      StructField("Transaction_ID",   StringType,  nullable = false),
      StructField("Product_Name",     StringType,  nullable = true),
      StructField("Category",         StringType,  nullable = true),
      StructField("Store_Location",   StringType,  nullable = true),
      StructField("Quantity_Sold",    IntegerType, nullable = true),
      StructField("Unit_Price",       DoubleType,  nullable = true),
      StructField("Transaction_Date", DateType,    nullable = true)
    ))

    val rawDF = spark.read
      .option("header", "true")
      .option("dateFormat", "yyyy-MM-dd")
      .schema(schema)
      .csv(dataPath)
      .cache()

    // -------------------------------------------------------------------------
    // TASK 3(a): Schema and structure
    // -------------------------------------------------------------------------
    banner("TASK 3(a): Schema and structure of the dataset")
    rawDF.printSchema()
    println(s"Rows    : ${rawDF.count()}")
    println(s"Columns : ${rawDF.columns.length} -> ${rawDF.columns.mkString(", ")}")
    println("\nFirst 10 records:")
    rawDF.show(10, truncate = false)
    println("Summary statistics (numeric columns):")
    rawDF.describe("Quantity_Sold", "Unit_Price").show()

    // -------------------------------------------------------------------------
    // TASK 3(b): Identify missing or invalid values
    // -------------------------------------------------------------------------
    banner("TASK 3(b): Missing or invalid values")
    println("Null / empty count per column:")
    rawDF.select(rawDF.columns.map(c =>
      sum(when(col(c).isNull || trim(col(c).cast("string")) === "", 1).otherwise(0)).alias(c)
    ).toIndexedSeq: _*).show()

    val invalidDF = rawDF.filter(
      col("Product_Name").isNull || col("Store_Location").isNull ||
      col("Quantity_Sold").isNull || col("Unit_Price").isNull ||
      col("Quantity_Sold") <= 0 || col("Unit_Price") <= 0
    )
    println(s"Rows with missing/invalid values : ${invalidDF.count()}")
    invalidDF.show(25, truncate = false)

    // Cleaning strategy:
    //  * Quantity / Unit_Price / Product missing or non-positive -> row cannot produce revenue -> drop
    //  * Store_Location missing -> keep the sale, label as "Unknown"
    val cleanDF = rawDF
      .na.drop(Seq("Product_Name", "Quantity_Sold", "Unit_Price"))
      .filter($"Quantity_Sold" > 0 && $"Unit_Price" > 0)
      .na.fill(Map("Store_Location" -> "Unknown"))
    println(s"Rows after cleaning : ${cleanDF.count()} (dropped ${rawDF.count() - cleanDF.count()})")

    // -------------------------------------------------------------------------
    // TASK 3(c): Total sales amount for each transaction
    // -------------------------------------------------------------------------
    banner("TASK 3(c): Total sales amount for each transaction")
    val salesDF = cleanDF
      .withColumn("Total_Sales", round($"Quantity_Sold" * $"Unit_Price", 2))
      .cache()
    salesDF.select("Transaction_ID", "Product_Name", "Quantity_Sold", "Unit_Price", "Total_Sales").show(10, truncate = false)

    // -------------------------------------------------------------------------
    // TASK 3(d): Total revenue by product category
    // -------------------------------------------------------------------------
    banner("TASK 3(d): Total revenue generated by each product category")
    salesDF.groupBy("Category")
      .agg(money(sum("Total_Sales")).alias("Total_Revenue"),
           count("*").alias("Transactions"),
           sum("Quantity_Sold").alias("Units_Sold"))
      .orderBy(desc("Total_Revenue"))
      .show(truncate = false)

    // -------------------------------------------------------------------------
    // TASK 3(e): Top five best-selling products
    // -------------------------------------------------------------------------
    banner("TASK 3(e): Top five best-selling products (by units sold)")
    salesDF.groupBy("Product_Name", "Category")
      .agg(sum("Quantity_Sold").alias("Units_Sold"), money(sum("Total_Sales")).alias("Revenue"))
      .orderBy(desc("Units_Sold"))
      .limit(5)
      .show(truncate = false)

    println("Top five products by revenue:")
    salesDF.groupBy("Product_Name")
      .agg(money(sum("Total_Sales")).alias("Revenue"))
      .orderBy(desc("Revenue"))
      .limit(5)
      .show(truncate = false)

    // -------------------------------------------------------------------------
    // TASK 3(f): Location-wise revenue
    // -------------------------------------------------------------------------
    banner("TASK 3(f): Location-wise revenue")
    salesDF.groupBy("Store_Location")
      .agg(money(sum("Total_Sales")).alias("Total_Revenue"),
           count("*").alias("Transactions"),
           money(avg("Total_Sales")).alias("Avg_Bill_Value"))
      .orderBy(desc("Total_Revenue"))
      .show(truncate = false)

    // -------------------------------------------------------------------------
    // TASK 3(g): Transactions where total sales amount exceeds Rs.10,000
    // -------------------------------------------------------------------------
    banner("TASK 3(g): Transactions with Total_Sales > 10,000 INR")
    val highValue = salesDF.filter($"Total_Sales" > 10000).orderBy(desc("Total_Sales"))
    println(s"Number of high-value transactions : ${highValue.count()}")
    highValue.show(15, truncate = false)

    // -------------------------------------------------------------------------
    // TASK 4: Grouping, aggregation, sorting and filtering
    // -------------------------------------------------------------------------
    banner("TASK 4: Grouping, aggregation, sorting and filtering")
    println("(i) Monthly revenue trend (group by month, sort by month):")
    salesDF.groupBy(date_format($"Transaction_Date", "yyyy-MM").alias("Month"))
      .agg(money(sum("Total_Sales")).alias("Revenue"), count("*").alias("Transactions"))
      .orderBy("Month")
      .show(12, truncate = false)

    println("(ii) Category x Location revenue (pivot) in lakhs INR:")
    salesDF.groupBy("Category")
      .pivot("Store_Location", Seq("Mumbai", "Delhi", "Bengaluru", "Chennai", "Kolkata", "Hyderabad", "Pune", "Jammu"))
      .agg(money(sum("Total_Sales") / 100000))
      .orderBy("Category")
      .show(truncate = false)

    println("(iii) Categories whose average bill > 10,000 (filter AFTER aggregation = SQL HAVING):")
    salesDF.groupBy("Category")
      .agg(money(avg("Total_Sales")).alias("Avg_Bill"), max("Total_Sales").alias("Max_Bill"), min("Total_Sales").alias("Min_Bill"))
      .filter($"Avg_Bill" > 10000)
      .orderBy(desc("Avg_Bill"))
      .show(truncate = false)

    println("(iv) Same analysis with Spark SQL - best store for every category:")
    salesDF.createOrReplaceTempView("sales")
    spark.sql(
      """SELECT Category, Store_Location, Revenue FROM (
        |  SELECT Category, Store_Location, CAST(ROUND(SUM(Total_Sales),2) AS DECIMAL(16,2)) AS Revenue,
        |         RANK() OVER (PARTITION BY Category ORDER BY SUM(Total_Sales) DESC) AS rnk
        |  FROM sales GROUP BY Category, Store_Location)
        |WHERE rnk = 1 ORDER BY Revenue DESC""".stripMargin).show(truncate = false)

    // -------------------------------------------------------------------------
    // TASK 5: RDD vs DataFrame - same computation, two APIs
    // -------------------------------------------------------------------------
    banner("TASK 5: RDD vs DataFrame comparison (revenue per category)")

    // RDD version: raw text lines, manual parsing, positional fields, no schema
    val (rddResult, rddMs) = time {
      val lines  = spark.sparkContext.textFile(dataPath)
      val header = lines.first()
      lines.filter(_ != header)
        .map(_.split(",", -1))
        .filter(a => a(1).nonEmpty && a(4).nonEmpty && a(5).nonEmpty && a(4).toInt > 0)
        .map(a => (a(2), a(4).toInt * a(5).toDouble))
        .reduceByKey(_ + _)
        .sortBy(-_._2)
        .collect()
    }

    // DataFrame version: declarative, schema-aware, optimized by Catalyst + Tungsten
    val (dfResult, dfMs) = time {
      spark.read.option("header", "true").schema(schema).csv(dataPath)
        .filter($"Product_Name".isNotNull && $"Quantity_Sold" > 0 && $"Unit_Price".isNotNull)
        .groupBy("Category").agg(sum($"Quantity_Sold" * $"Unit_Price").alias("rev"))
        .orderBy(desc("rev"))
        .collect()
    }

    println(f"${"Category"}%-18s ${"RDD revenue"}%16s ${"DataFrame revenue"}%18s")
    rddResult.zip(dfResult).foreach { case ((c, r), row) =>
      println(f"$c%-18s ${r}%16.2f ${row.getDouble(1)}%18.2f")
    }
    println(f"\nExecution time  -> RDD: $rddMs%.1f ms | DataFrame: $dfMs%.1f ms (first run, includes JVM warm-up)")

    val (_, rddMs2) = time {
      spark.sparkContext.textFile(dataPath).filter(!_.startsWith("Transaction_ID")).map(_.split(",", -1))
        .filter(a => a(1).nonEmpty && a(4).nonEmpty && a(5).nonEmpty && a(4).toInt > 0)
        .map(a => (a(2), a(4).toInt * a(5).toDouble)).reduceByKey(_ + _).collect()
    }
    val (_, dfMs2) = time {
      spark.read.option("header", "true").schema(schema).csv(dataPath)
        .filter($"Product_Name".isNotNull && $"Quantity_Sold" > 0 && $"Unit_Price".isNotNull)
        .groupBy("Category").agg(sum($"Quantity_Sold" * $"Unit_Price")).collect()
    }
    println(f"Second run      -> RDD: $rddMs2%.1f ms | DataFrame: $dfMs2%.1f ms")
    println("Note: with only ~1,000 rows the DataFrame's fixed cost (query analysis, optimisation and")
    println("code generation) dominates, so the RDD can be as fast or faster. On large data the")
    println("DataFrame wins because Catalyst prunes columns, pushes filters into the scan and")
    println("Tungsten processes compact binary rows instead of millions of Java objects.")

    println(
      """
        | Aspect               | RDD                                   | DataFrame
        | ---------------------+---------------------------------------+------------------------------------------
        | Data representation  | Distributed collection of JVM objects | Distributed table of Rows with a schema
        | Schema               | None - fields accessed by position    | Named, typed columns (printSchema)
        | API style            | Functional (map/filter/reduceByKey)   | Declarative (select/groupBy/agg) + SQL
        | Optimization         | None - runs exactly as written        | Catalyst optimizer + Tungsten codegen
        | Memory               | Java objects, GC heavy                | Compact binary (off-heap/UnsafeRow) format
        | Parsing/validation   | Manual (split, toInt, null checks)    | Built-in CSV reader, nulls handled
        | Type safety          | Compile-time (RDD[T])                 | Runtime column resolution
        | Best for             | Unstructured data, low-level control  | Structured data, analytics, BI
        |""".stripMargin)

    // -------------------------------------------------------------------------
    // TASK 6: Execution plan (also see Spark UI -> SQL / DataFrame tab)
    // -------------------------------------------------------------------------
    banner("TASK 6: Execution plan of a DataFrame query")
    val planQuery = salesDF.filter($"Total_Sales" > 10000)
      .groupBy("Store_Location").agg(sum("Total_Sales").alias("Revenue"))
      .orderBy(desc("Revenue"))
    planQuery.explain("formatted")
    println("RDD lineage behind the same DataFrame query (what the DAG scheduler sees):")
    println(planQuery.rdd.toDebugString)

    // -------------------------------------------------------------------------
    // TASK 7: Lazy evaluation and query optimization
    // -------------------------------------------------------------------------
    banner("TASK 7: Lazy evaluation and Catalyst optimization")
    val tracker   = spark.sparkContext.statusTracker
    val jobsStart = tracker.getJobIdsForGroup(null).length

    val (lazyDF, defineMs) = time {
      spark.read.option("header", "true").schema(schema).csv(dataPath)  // transformation
        .withColumn("Total_Sales", $"Quantity_Sold" * $"Unit_Price")    // transformation
        .select("Category", "Store_Location", "Total_Sales", "Unit_Price") // transformation
        .filter($"Category" === "Electronics")                            // transformation (written LAST)
        .filter($"Store_Location" === "Jammu")                            // transformation
        .groupBy("Store_Location").agg(money(sum("Total_Sales")).alias("Electronics_Revenue"))
    }
    val jobsAfterDefine = tracker.getJobIdsForGroup(null).length
    println(f"Defined read -> withColumn -> select -> filter -> filter -> groupBy in $defineMs%.2f ms")
    println(s"Spark jobs triggered by these transformations : ${jobsAfterDefine - jobsStart}  (LAZY - only a logical plan was built)")

    val (_, actionMs) = time(lazyDF.show())
    val jobsAfterAction = tracker.getJobIdsForGroup(null).length
    println(f"Action show() took $actionMs%.2f ms and triggered ${jobsAfterAction - jobsAfterDefine} job(s)")

    println("\nCatalyst plans (parsed -> analyzed -> optimized -> physical):")
    lazyDF.explain(extended = true)
    println(
      """Observe in the plans above:
        | * Both filters were written AFTER withColumn/select, but the Optimized Logical Plan
        |   merges them into ONE Filter and pushes it next to the scan (predicate pushdown):
        |   see 'PushedFilters: [IsNotNull(Category), EqualTo(Category,Electronics), ...]'.
        | * The two separate Project steps (withColumn + select) are collapsed into ONE Project.
        | * Column pruning: 'ReadSchema' holds only 4 of the 7 columns (Transaction_ID,
        |   Product_Name and Transaction_Date are never read from the file).
        | * HashAggregate appears twice: partial_sum BEFORE the shuffle (Exchange) and the
        |   final sum after it, so only one small row per key crosses the network.
        | * AdaptiveSparkPlan: Adaptive Query Execution may re-optimise the plan at runtime
        |   using real statistics (e.g. coalescing the 8 shuffle partitions).
        | * None of this happened until the action show() was called (lazy evaluation).""".stripMargin)

    banner("APPLICATION FINISHED SUCCESSFULLY")
    if (holdSeconds > 0) {
      println(s"Holding Spark UI open at ${spark.sparkContext.uiWebUrl.getOrElse("")} for $holdSeconds seconds ...")
      Thread.sleep(holdSeconds * 1000L)
    }
    spark.stop()
  }
}
