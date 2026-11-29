# Assignment 2 – Sales Data Processing and Business Intelligence Using Spark DataFrames

**Course topic:** DataFrame Operations and Spark Architecture
**Tech stack:** Scala 2.13 · Apache Spark 4.1.0 (Spark SQL / DataFrame API) · sbt 1.10

**Scenario:** A retail organisation keeps sales transaction records from multiple stores. Management wants to analyse sales performance, find the most profitable products and compare regional performance.

---

## 1. Project structure

```
Assignment2_Sales_Analysis_DataFrame/
├── build.sbt                              # sbt build (Spark dependencies + JVM options)
├── project/build.properties
├── src/main/scala/SalesAnalysis.scala     # complete Scala implementation (all 7 tasks)
├── data/sales_data.csv                    # dataset: 1,000 transactions (CSV)
├── data/generate_sales_data.py            # script that created the dataset (seeded, reproducible)
├── output/run_output.txt                  # output of all analytical operations (real run)
└── screenshots/                           # Spark UI: jobs, stages, DAGs, SQL physical plans
```

## 2. How to run

Prerequisites: **JDK 17 or newer** and **sbt**. Spark is downloaded automatically by sbt.

```bash
cd Assignment2_Sales_Analysis_DataFrame
sbt run                   # runs every analysis and prints the results
sbt "run --hold 300"      # keeps the Spark UI open at http://localhost:4040 for 300 s
```

## 3. Dataset (Task 1)

`data/sales_data.csv` has **1,000 transactions** from **8 stores** (Mumbai, Delhi, Bengaluru, Chennai, Kolkata, Hyderabad, Pune, Jammu). They cover **28 products in 6 categories** for calendar year 2025, with prices in ₹ (INR).

| Column | Type | Example |
|---|---|---|
| Transaction_ID | string | TXN00001 |
| Product_Name | string | Office Chair |
| Category | string | Furniture |
| Store_Location | string | Chennai |
| Quantity_Sold | int | 1 |
| Unit_Price | double (₹) | 6787.52 |
| Transaction_Date | date | 2025-05-21 |

To test data-quality handling, 20 rows deliberately contain problems: a missing product, quantity, price or store, or a negative quantity. Regenerate the file with `python data/generate_sales_data.py`.

## 4. Task-by-task mapping

| # | Task | Implementation (Spark API) |
|---|------|----------------------------|
| 2 | Load CSV into a DataFrame | `spark.read.option("header",true).schema(schema).csv(...)` with an explicit `StructType` |
| 3a | Schema & structure | `printSchema`, `count`, `columns`, `show`, `describe` |
| 3b | Missing / invalid values | per-column null count with `sum(when(isNull…))`; invalid quantity/price; cleaned with `na.drop`, `filter`, `na.fill("Unknown")` |
| 3c | Total sales per transaction | `withColumn("Total_Sales", Quantity_Sold * Unit_Price)` |
| 3d | Revenue by category | `groupBy("Category").agg(sum, count)` |
| 3e | Top 5 best-selling products | `groupBy(product).agg(sum(qty)).orderBy(desc).limit(5)` |
| 3f | Location-wise revenue | `groupBy("Store_Location").agg(sum, avg)` |
| 3g | Transactions > ₹10,000 | `filter($"Total_Sales" > 10000)` |
| 4 | Grouping, aggregation, sorting, filtering | monthly trend, **pivot** (category × city), filter after aggregation (HAVING), **Spark SQL** with a `RANK()` window |
| 5 | RDD vs DataFrame | the same "revenue per category" computed with both APIs, results and timings compared |
| 6 | Spark UI / execution plan / DAG | `explain("formatted")`, `rdd.toDebugString`, screenshots |
| 7 | Lazy evaluation & optimisation | job counter before and after an action, `explain(extended = true)` |

## 5. Key results (from `output/run_output.txt`)

**Data quality:** 4 missing product names, 4 missing stores, 4 missing quantities, 4 missing prices and 4 negative quantities, giving **20 problem rows**.
16 rows were dropped because they cannot produce revenue. The 4 rows with only a missing store were kept and labelled `Unknown`. **984 clean rows** remain.

**Revenue by category**

| Category | Revenue (₹) | Transactions | Units |
|---|---:|---:|---:|
| Electronics | 1,03,13,233.09 | 220 | 561 |
| Home Appliances | 47,44,058.01 | 161 | 314 |
| Furniture | 28,00,498.73 | 125 | 245 |
| Clothing | 17,37,929.04 | 178 | 985 |
| Sports | 12,79,942.74 | 154 | 715 |
| Groceries | 11,96,889.51 | 146 | 1959 |

**Top 5 best-selling products (units):** Dry Fruits 1kg (621), Basmati Rice 5kg (535), Cooking Oil 1L (418), Tea 500g (385), Men's T-Shirt (262).
**Top 5 by revenue:** Laptop, LED TV, Smartphone, Refrigerator, Sofa Set.

**Location-wise revenue:** Delhi ₹34.07 L (highest) › Pune ₹31.39 L › Hyderabad ₹29.30 L (highest average bill, ₹26,638) › Kolkata › Chennai › Jammu › Mumbai › Bengaluru ₹21.03 L (lowest).

**Transactions above ₹10,000:** **496 of 984** (≈50 %). Laptops and LED TVs make up the largest bills.

**Business insights:**
* Groceries sell the most units but earn the least revenue: high volume, low value.
* Electronics earn about 47 % of total revenue (₹1.03 Cr of ₹2.21 Cr) from only 22 % of transactions.
* Delhi and Pune are the strongest stores. Bengaluru has the lowest average bill and is a candidate for promotions.

---

## 6. Task 5 – RDD vs DataFrame

The program computes *revenue per category* twice, once with each API. Both give **identical results**.

| Aspect | RDD | DataFrame |
|---|---|---|
| Data representation | Distributed collection of JVM objects (`RDD[Array[String]]`) | Distributed table of `Row`s with a **schema** (named, typed columns) |
| How the CSV is read | `textFile` + manual `split(",")`, manual header and null handling | Built-in CSV reader; missing values become `null` |
| API style | Functional / imperative: *how* to compute (`map`, `reduceByKey`) | Declarative: *what* to compute (`groupBy`, `agg`, SQL) |
| Optimisation | None; runs exactly as written | **Catalyst** optimizer (filter pushdown, column pruning, constant folding) + **Tungsten** (binary memory format, whole-stage code generation) |
| Memory / GC | Many small Java objects, heavy garbage collection | Compact binary `UnsafeRow` format, less GC |
| Type safety | Compile-time | Columns checked at analysis time (runtime) |
| Best for | Unstructured data, fine-grained control | Structured data, analytics, BI, SQL users |

Measured timings (local mode, 1,000 rows):

```
First run  -> RDD: ~650 ms | DataFrame: ~720 ms  (includes JVM warm-up)
Second run -> RDD: ~150 ms | DataFrame: ~220 ms
```

With such a small file, the DataFrame's fixed cost (analysis, optimisation and code generation) outweighs its benefits, so the RDD is slightly faster here. On large datasets the DataFrame is normally much faster:
* it reads only the columns it needs,
* it applies filters while scanning the file,
* it pre-aggregates before the shuffle,
* it processes compact binary rows instead of millions of Java objects.

## 7. Task 6 – Spark UI, execution plan and DAG

The screenshots in `screenshots/` were taken from the live Spark UI (`http://localhost:4040`) during the run:

| Screenshot | What it shows |
|---|---|
| `01_jobs_overview.png` | All jobs, labelled by task, with the event timeline |
| `02_stages_overview.png` | Stages, task counts, shuffle read/write sizes |
| `0x_job…_DAG_…png` | **DAG visualisation** of multi-stage jobs (scan → WholeStageCodegen → Exchange/shuffle → aggregate) |
| `…_stage…_DAG_and_tasks.png` | Stage DAG, summary metrics and per-task details |
| `…_SQL_queries.png` | SQL / DataFrame tab: every query executed |
| `…_SQL_query…_physical_plan_DAG.png` | Graphical **physical plan** of a query, with row counts per operator |
| `…_storage.png`, `…_executors.png` | Cached DataFrames and executor resources |

Physical plan for *revenue per store for bills > ₹10,000* (`explain("formatted")` in the output):
`Scan (InMemoryRelation)` → `Filter` → `HashAggregate (partial_sum)` → `Exchange hashpartitioning` → `HashAggregate (final sum)` → `Exchange rangepartitioning` → `Sort`.
Each `Exchange` is a **shuffle**, so it starts a new stage in the DAG.

**Spark architecture recap:**
1. The **driver** builds the logical plan.
2. Catalyst turns it into a physical plan.
3. The **DAG scheduler** splits the plan into stages at every Exchange.
4. The **task scheduler** runs one task per partition on the **executors**.
5. Results return to the driver.

## 8. Task 7 – Lazy evaluation and how Spark optimises DataFrame queries

The program defines a chain of `read → withColumn → select → filter → filter → groupBy`:

```
Spark jobs triggered by these transformations : 0   (LAZY - only a logical plan was built)
Action show() took ~310 ms and triggered 2 job(s)
```

The transformations only build a **logical plan**. Nothing runs until an **action** (`show`, `count`, `collect`, `write`) is called. Laziness lets Spark see the **whole query** before running it, so the **Catalyst optimizer** can rewrite it in four phases:

1. **Parsed logical plan:** the query exactly as written, with the two filters *after* the projections.
2. **Analyzed logical plan:** column names and types resolved against the schema.
3. **Optimized logical plan:** rule-based rewrites (visible in the output):
   * the two `Project`s are merged into one, and the two `Filter`s are merged into one;
   * **predicate pushdown**: the filter moves below the projection, down to the scan (`PushedFilters: [EqualTo(Category,Electronics), EqualTo(Store_Location,Jammu) …]`);
   * **column pruning**: `ReadSchema` contains only 4 of the 7 columns.
4. **Physical plan:** chooses `HashAggregate` with a **partial aggregation before the shuffle**. **Adaptive Query Execution** (`AdaptiveSparkPlan`) can re-optimise at runtime, for example by coalescing shuffle partitions. **Tungsten** generates compact Java bytecode for the whole stage.

So a DataFrame query written in a convenient but inefficient order still runs in the efficient order.
