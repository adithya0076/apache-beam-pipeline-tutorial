# Apache Beam Transformation Pipelines - Complete Learning Guide

Welcome! This is a comprehensive collection of **13 pipeline examples**, each focused on teaching specific Apache Beam concepts.

## 📚 Quick Navigation

| # | Pipeline | Focus | Key Concepts | File |
|---|----------|-------|--------------|------|
| 1 | **Map Transform** | 1-to-1 & 1-to-Many | MapElements, ParDo, FlatMap | [MapTransformPipeline.java](src/main/java/com/example/MapTransformPipeline.java) |
| 2 | **Filter & Distinct** | Filtering & Deduplication | Filter, Distinct, Conditions | [FilterAndDistinctPipeline.java](src/main/java/com/example/FilterAndDistinctPipeline.java) |
| 3 | **Partition** |  Data Splitting | Partition, PartitionFn, Load Balancing | [PartitionTransformPipeline.java](src/main/java/com/example/PartitionTransformPipeline.java) |
| 4 | **Combine** | Aggregations | Combine.globally, Combine.perKey, CombineFn | [CombineTransformPipeline.java](src/main/java/com/example/CombineTransformPipeline.java) |
| 5 | **Join** | Data Correlation | GroupByKey as Join Basis, Multi-source | [JoinTransformPipeline.java](src/main/java/com/example/JoinTransformPipeline.java) |
| 6 | **Statistics** | Counting & Ranking | Count, Top, Flatten | [AdvancedStatsTransformPipeline.java](src/main/java/com/example/AdvancedStatsTransformPipeline.java) |
| 7 | **Basic ETL** | Basic Pipeline | Read/Parse/Filter/Enrich/Write | [StarterPipeline.java](src/main/java/com/example/StarterPipeline.java) |
| 8 | **Advanced ETL** | Grouping & Analysis | GroupByKey, Custom PTransform | [AdvancedETLPipeline.java](src/main/java/com/example/AdvancedETLPipeline.java) |
| 9 | **Beam SQL** | SQL Queries on PCollections | Schema, SqlTransform, JOIN, GROUP BY | [BeamSQLPipeline.java](src/main/java/com/example/BeamSQLPipeline.java) |
| 10 | **Execution Concepts** | Runtime & Lifecycle | PipelineOptions, DoFn Lifecycle, Metrics | [ExecutionConceptsPipeline.java](src/main/java/com/example/ExecutionConceptsPipeline.java) |
| 11 | **Event-Time** | Timestamp Processing | WithTimestamps, Event vs Processing Time | [EventTimePipeline.java](src/main/java/com/example/EventTimePipeline.java) |
| 12 | **Windowing & Triggers** | Time-Based Grouping | Fixed/Sliding/Session Windows, Triggers | [WindowingTriggersPipeline.java](src/main/java/com/example/WindowingTriggersPipeline.java) |
| 13 | **GCS Avro to BigQuery** | Cloud I/O | AvroIO, BigQueryIO, DataflowRunner, GenericRecord | [GcsAvroToBigQueryPipeline.java](src/main/java/com/example/GcsAvroToBigQueryPipeline.java) |

## 🎯 Learning Path

### For Beginners (Start Here)
1. ✅ Read [QUICKSTART.md](QUICKSTART.md) - Overview
2. ✅ Run [StarterPipeline.java](src/main/java/com/example/StarterPipeline.java) - Basic Read/Parse/Filter/Write
3. ✅ Read [README.md](README.md) - Core concepts explained
4. ✅ Run **Map Transform Pipeline** - Learn how to transform elements
5. ✅ Run **Filter & Distinct Pipeline** - Learn filtering techniques

### For Intermediate Learners
6. ✅ Run **Partition Pipeline** - Split data into categories
7. ✅ Run **Combine Pipeline** - Aggregate data
8. ✅ Run [AdvancedETLPipeline.java](src/main/java/com/example/AdvancedETLPipeline.java) - GroupByKey aggregations
9. ✅ Read [ADVANCED_CONCEPTS.md](ADVANCED_CONCEPTS.md)
10. ✅ Run **Join Pipeline** - Correlate multiple data sources

### For Advanced Learners
11. ✅ Run **Statistics Pipeline** - Count, Top, Flatten operations
12. ✅ Run **Beam SQL Pipeline** - Query PCollections with SQL syntax
13. ✅ Run **Execution Concepts Pipeline** - Lifecycle, metrics, custom options
14. ✅ Run **Event-Time Pipeline** - Timestamp assignment, event-time processing
15. ✅ Run **Windowing & Triggers Pipeline** - Fixed/Sliding/Session windows, triggers

### For Cloud Deployment
16. ✅ Read [GCP_ENVIRONMENT_SETUP.md](GCP_ENVIRONMENT_SETUP.md) - Set up GCS, BigQuery, IAM
17. ✅ Run **GCS Avro to BigQuery Pipeline** - Read Avro from GCS, write to BQ
18. ✅ Read [TRANSFORMATIONS_GUIDE.md](TRANSFORMATIONS_GUIDE.md) - Comprehensive reference
19. ✅ Experiment by modifying the pipelines

---

## 🚀 How to Run Each Pipeline

### Build All Pipelines
```bash
mvn clean compile
```

### Run Specific Pipeline
```bash
# Map Transformations
mvn exec:java -Dexec.mainClass="com.example.MapTransformPipeline"

# Filter and Distinct
mvn exec:java -Dexec.mainClass="com.example.FilterAndDistinctPipeline"

# Partition
mvn exec:java -Dexec.mainClass="com.example.PartitionTransformPipeline"

# Combine
mvn exec:java -Dexec.mainClass="com.example.CombineTransformPipeline"

# Join
mvn exec:java -Dexec.mainClass="com.example.JoinTransformPipeline"

# Statistics
mvn exec:java -Dexec.mainClass="com.example.AdvancedStatsTransformPipeline"

# Beam SQL
mvn exec:java -Dexec.mainClass="com.example.BeamSQLPipeline"

# Execution Concepts
mvn exec:java -Dexec.mainClass="com.example.ExecutionConceptsPipeline"

# Event-Time Processing
mvn exec:java -Dexec.mainClass="com.example.EventTimePipeline"

# Windowing & Triggers
mvn exec:java -Dexec.mainClass="com.example.WindowingTriggersPipeline"

# Basic ETL
mvn exec:java -Dexec.mainClass="com.example.StarterPipeline"

# Advanced ETL
mvn exec:java -Dexec.mainClass="com.example.AdvancedETLPipeline"

# GCS Avro to BigQuery (requires GCP setup — see GCP_ENVIRONMENT_SETUP.md)
mvn exec:java -Dexec.mainClass="com.example.CsvToAvroConverter"
mvn exec:java -Dexec.mainClass="com.example.GcsAvroToBigQueryPipeline" \
  -Dexec.args="--runner=DataflowRunner --project=PROJECT --region=us-central1 \
    --inputAvro=gs://BUCKET/input/employees.avro \
    --outputTable=PROJECT:dataset.enriched_employees \
    --tempLocation=gs://BUCKET/temp --stagingLocation=gs://BUCKET/staging"
```

---

## 📋 Pipeline Details

### 1. MapTransformPipeline
**Purpose:** Learn different mapping strategies

**Demonstrates:**
- `MapElements.via()` for simple 1-to-1 transformations
- `ParDo` for custom transformations
- FlatMap patterns (1-to-many outputs)
- Chaining multiple maps
- Type conversions

**Examples:**
```
Input: CSV line "John Doe,35,5000"
├─ Uppercase → "JOHN DOE,35,5000"
├─ Parse → Employee(John Doe, 35, 5000)
├─ FlatMap expand → Multiple records
└─ Enrich → Formatted with tax calculation
```

---

### 2. FilterAndDistinctPipeline
**Purpose:** Master filtering and deduplication

**Demonstrates:**
- `Filter.by()` with lambda expressions
- Multi-condition filtering with `DoFn`
- `Distinct.create()` for removing duplicates
- Logging during filtering
- Tracking filtered vs. non-filtered elements

**Examples:**
```
Input: 10 employees
├─ Filter age >= 30 → 6 employees
├─ Filter salary > 5000 → 6 employees
├─ Filter age 30-40 AND salary > 5000 → 4 employees
└─ Distinct names → unique values
```

---

### 3. PartitionTransformPipeline
**Purpose:** Learn data distribution and partitioning

**Demonstrates:**
- `Partition.of()` for splitting data
- Custom `PartitionFn` strategies
- Processing each partition independently
- 3 partition strategies:
  - By salary bracket (Junior/Mid/Senior)
  - By age group (Young/Mid-career/Senior)
  - Round-robin (load balancing)

**Examples:**
```
Input: 10 employees
├─ Partition by salary
│  ├─ Partition 0: Junior (<5000) → 2 emp
│  ├─ Partition 1: Mid (5000-7000) → 4 emp
│  └─ Partition 2: Senior (>7000) → 4 emp
└─ Process each independently
```

---

### 4. CombineTransformPipeline
**Purpose:** Master aggregation operations

**Demonstrates:**
- `Combine.globally()` for single value output
- `Combine.perKey()` for per-key aggregations
- Custom `CombineFn` implementations
- Sum, Average, Min/Max aggregations
- `GroupByKey` + ParDo for complex aggregations

**Examples:**
```
Input: Salaries [5000, 6000, 4000, 6500, 7000, 4800, ...]
├─ Sum globally → 55000
├─ Average globally → 5500
├─ Min/Max globally → 4000/8000
└─ By Department
   ├─ Ops: Sum=4800, Count=1, Avg=4800
   ├─ Eng: Sum=23000, Count=4, Avg=5750
   └─ Mgmt: Sum=14500, Count=2, Avg=7250
```

---

### 5. JoinTransformPipeline
**Purpose:** Learn joining multiple data sources

**Demonstrates:**
- `GroupByKey` as basis for joins
- Multi-source data correlation
- Department-level aggregations
- Enriching data through grouping

**Examples:**
```
Join employees by department:
Input: Employees scattered across departments
├─ Group by Dept → All Ops together, All Eng together, etc.
├─ Aggregate stats per department
└─ Output: Dept statistics with all employees
```

---

### 6. AdvancedStatsTransformPipeline
**Purpose:** Learn counting, ranking, and merging

**Demonstrates:**
- `Count.globally()` - count all elements
- `Count.perElement()` - count occurrences
- `Top.of()` - find top N globally
- `Top.perKey()` - find top N per key
- `Flatten.pCollections()` - merge PCollections

**Examples:**
```
Input: 10 employees
├─ Count globally → 10
├─ Count per age group → Young:4, Mid:4, Senior:2
├─ Top 3 earners → [8000, 7000, 6500]
├─ Top 2 per age group → Young:[4800,4500], etc.
└─ Flatten → Merged back to single collection
```

---

### 7. StarterPipeline
**Purpose:** Learn basic ETL flow

**Demonstrates:**
- Reading from text files
- Parsing CSV
- Filtering elements
- Enriching data
- Writing to files

**Flow:**
```
Read CSV → Parse → Filter age>=30 → Enrich salary → Write output
```

---

### 8. AdvancedETLPipeline
**Purpose:** Learn grouping and custom transformations

**Demonstrates:**
- `GroupByKey` operations
- Custom `PTransform` composition
- Building reusable components
- Aggregating by key

**Flow:**
```
Read CSV → Parse → GroupByKey by age
→ Calculate statistics → Write results
```

---

### 9. BeamSQLPipeline
**Purpose:** Query PCollections using SQL syntax instead of Java transforms

**Demonstrates:**
- `Schema` definition for typed PCollections
- Converting CSV data to `Row` objects
- `SqlTransform.query()` for running SQL on PCollections
- `WHERE` clause filtering
- Computed columns (`salary * 12 AS annual_salary`)
- `GROUP BY` with `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`
- `HAVING` clause for group-level filtering
- `CASE WHEN` expressions
- `JOIN` between two PCollections using `PCollectionTuple`
- `JOIN` + `GROUP BY` for cross-source aggregations

**Examples:**
```
Input: employees PCollection (name, age, salary)
├─ Ex1: SELECT WHERE salary >= 5000 → High earners
├─ Ex2: SELECT with computed annual_salary column
├─ Ex3: GROUP BY age_group → count, sum, avg, min, max
├─ Ex4: GROUP BY with HAVING avg_salary > 5000
├─ Ex5: JOIN employees with department mapping
└─ Ex6: JOIN + GROUP BY → department-level summary
```

**Key Concept - Schema & Row:**
```java
// Define schema
Schema schema = Schema.builder()
    .addStringField("name")
    .addInt32Field("age")
    .addDoubleField("salary")
    .build();

// Build a Row
Row row = Row.withSchema(schema)
    .addValues("John", 35, 5000.0)
    .build();

// Set schema on PCollection
PCollection<Row> rows = parsed.setRowSchema(schema);
```

**Key Concept - SqlTransform:**
```java
// Single PCollection query (use PCOLLECTION as table name)
rows.apply(SqlTransform.query("SELECT * FROM PCOLLECTION WHERE salary > 5000"));

// Multi-PCollection JOIN (use TupleTags as table names)
PCollectionTuple.of(new TupleTag<>("Employees"), empRows)
    .and(new TupleTag<>("Departments"), deptRows)
    .apply(SqlTransform.query(
        "SELECT e.name, d.department "
        + "FROM Employees AS e JOIN Departments AS d ON e.name = d.name"));
```

---

### 10. ExecutionConceptsPipeline
**Purpose:** Understand how Beam pipelines execute at runtime

**Demonstrates:**
- Custom `PipelineOptions` with `@Description` and `@Default`
- DoFn lifecycle: `@Setup`, `@StartBundle`, `@ProcessElement`, `@FinishBundle`, `@Teardown`
- Metrics API: `Counter` and `Distribution`
- Pipeline lifecycle: create -> apply -> run -> waitUntilFinish -> query metrics
- Serialization requirements (`Serializable` fields, `transient` for non-serializable)

**Flow:**
```
Read Events → Parse (Lifecycle Demo DoFn) → Track Metrics → Write Output
                                                          ↓
                                            Query MetricResults after completion
```

---

### 11. EventTimePipeline
**Purpose:** Learn event-time timestamp assignment and processing

**Demonstrates:**
- `WithTimestamps.of()` to assign event-time from data fields
- Accessing timestamps via `ProcessContext.timestamp()`
- Event-time vs processing-time comparison
- Timestamp-aware business logic (morning/afternoon classification)

**Flow:**
```
Read Events → Parse → WithTimestamps (assign event-time)
  ├─ Log default timestamps (before assignment)
  ├─ Log assigned timestamps (after assignment)
  ├─ Compare event-time vs processing-time
  └─ Apply time-aware business logic
```

---

### 12. WindowingTriggersPipeline
**Purpose:** Master time-based windowing and trigger strategies

**Demonstrates:**
- **Fixed Windows** (30 min) - non-overlapping time intervals
- **Sliding Windows** (60 min window, 30 min slide) - overlapping intervals
- **Session Windows** (20 min gap) - per-key activity-based grouping
- **Triggers** with `Repeatedly.forever()` and `AfterWatermark`
- **Accumulation modes** - `discardingFiredPanes()` vs `accumulatingFiredPanes()`
- **Allowed lateness** - accepting late-arriving data

**Examples:**
```
Input: 16 timestamped events (09:00 - 11:50)
├─ Fixed 30min   → [09:00-09:30], [09:30-10:00], ...
├─ Sliding 60/30 → overlapping windows, same event in multiple windows
├─ Session 20min → per-employee sessions based on activity gaps
├─ Triggered     → early firing after 3 elements (discarding mode)
└─ Accumulating  → early firing after 3 elements (accumulating mode)
```

---

### 13. GcsAvroToBigQueryPipeline
**Purpose:** Learn cloud I/O — reading Avro from GCS and writing to BigQuery

**Prerequisites:**
- GCP project with Dataflow, BigQuery, and Storage APIs enabled
- See [GCP_ENVIRONMENT_SETUP.md](GCP_ENVIRONMENT_SETUP.md) for full setup instructions

**Demonstrates:**
- **AvroIO** — read Avro files from GCS using `readGenericRecords(schema)`
- **BigQueryIO** — write `TableRow` objects to BigQuery with auto-create
- **GenericRecord** — schema-based Avro record access (no code generation)
- **DataflowPipelineOptions** — configurable GCS/BQ/Dataflow parameters
- **DataflowRunner** — execute pipeline on Google Cloud Dataflow
- **CsvToAvroConverter** — utility to convert CSV input to Avro format

**Pipeline Flow:**
```
GCS (Avro) → Filter (salary >= 5000) → Enrich → BigQuery

Enrichment adds:
├─ annual_salary   = salary × 12
├─ salary_bracket  = JUNIOR / MID / SENIOR
└─ department      = Operations / Engineering / Management
```

**Helper Utility:** `CsvToAvroConverter.java`
```bash
# Convert CSV to Avro for testing
mvn exec:java -Dexec.mainClass="com.example.CsvToAvroConverter"
# Output: input/employees.avro (1000 records)
```

---

## 📂 Output Files

After running pipelines, check the `output/` directory:

```
output/
├── map_expanded_data*              # FlatMap output
├── map_enriched_salary*            # Enriched transformation output
├── filter_high_salary*             # Filtered employees
├── filter_multi_condition*         # Multi-criteria filtering
├── filter_with_logging*            # Tracking filtered elements
├── distinct_employee_names*        # Unique names
├── partition_salary_junior*        # Junior salary bracket
├── partition_salary_mid*           # Mid salary bracket
├── partition_salary_senior*        # Senior salary bracket
├── partition_age_young*            # Young employees
├── partition_*.txt                 # Other partition outputs
├── combine_sum_per_department*     # Department totals
├── combine_avg_per_department*     # Department averages
├── combine_complex_stats*          # Complex aggregations
├── join_employees_by_dept*         # Department joins
├── join_enriched_age_salary*       # Enriched with age groups
├── count_by_age_group*             # Age group counts
├── top_earners*                    # Highest salaries
├── top_per_age_group*              # Top earners per group
├── flatten_labeled_employees*      # Merged with labels
├── processed_employees*            # Basic pipeline output
├── sql_high_earners*               # SQL WHERE filter results
├── sql_annual_salary*              # SQL computed columns
├── sql_age_group_stats*            # SQL GROUP BY aggregations
├── sql_having_high_avg*            # SQL HAVING clause results
├── sql_join_emp_dept*              # SQL JOIN results
├── sql_dept_summary*               # SQL JOIN + GROUP BY
├── exec_processed_events*          # Execution concepts output
├── event_time_stamped*             # Event-time assigned output
├── event_time_comparison*          # Event vs processing time
├── event_time_aware_logic*         # Timestamp-aware logic output
├── window_fixed*                   # Fixed window results
├── window_sliding*                 # Sliding window results
├── window_session*                 # Session window results
├── window_triggered*               # Triggered window (discarding)
├── window_accumulating*            # Triggered window (accumulating)
│
│   Cloud pipeline outputs:
├── employees.avro                  # (input/) Generated Avro file
└── BigQuery: project:dataset.enriched_employees  # Cloud output table
```

---

## 🔍 Key Transformation Patterns

### Pattern 1: Map (1-to-1)
```java
input
    .apply(MapElements.via(elem -> transform(elem)))
```

### Pattern 2: FlatMap (1-to-many)
```java
input
    .apply(ParDo.of(new DoFn<Input, Output>() {
        @ProcessElement
        public void process(ProcessContext c) {
            for (Output out : c.element().expand()) {
                c.output(out);
            }
        }
    }))
```

### Pattern 3: Filter
```java
input
    .apply(Filter.by(elem -> elem.matches(condition)))
```

### Pattern 4: GroupByKey → Aggregate
```java
kvPairs
    .apply(GroupByKey.create())
    .apply(ParDo.of(new DoFn<KV<K, Iterable<V>>, OutputType>() {
        @ProcessElement
        public void process(ProcessContext c) {
            KV<K, Iterable<V>> kv = c.element();
            // Aggregate all values for this key
            OutputType result = aggregate(kv.getValue());
            c.output(result);
        }
    }))
```

### Pattern 5: Partition
```java
PCollectionList<Element> partitions = input
    .apply(Partition.of(N, new PartitionFn<Element>() {
        public int partitionFor(Element elem, int numPartitions) {
            return choosePartition(elem);
        }
    }));

// Process each partition
partitions.get(0).apply(...);
partitions.get(1).apply(...);
```

### Pattern 6: Flatten (Merge)
```java
PCollectionList.of(collection1)
    .and(collection2)
    .and(collection3)
    .apply(Flatten.pCollections())
```

---

## 💡 Best Practices

### 1. Name Your Transforms
```java
✅ .apply("Extract Names", MapElements.via(...))
❌ .apply(MapElements.via(...))
```

### 2. Use Correct Transform Type
```java
✅ MapElements for simple conversions
✅ Filter for conditional filtering
✅ Combine for aggregations (not manual GroupByKey)
❌ ParDo for everything
```

### 3. Handle Serialization
```java
✅ Implement Serializable on custom classes
✅ Use SerializableFunction
❌ Use non-serializable objects
```

### 4. Log and Debug
```java
.apply("Debug", ParDo.of(new DoFn<Element, Element>() {
    @ProcessElement
    public void process(ProcessContext c) {
        LOG.info("Processing: {}", c.element());
        c.output(c.element());
    }
}))
```

### 5. Error Handling
```java
@ProcessElement
public void process(ProcessContext c) {
    try {
        c.output(transform(c.element()));
    } catch (Exception e) {
        LOG.error("Error: {}", e.getMessage());
        // Skip this element, don't fail pipeline
    }
}
```

---

## 🔗 References

- **[TRANSFORMATIONS_GUIDE.md](TRANSFORMATIONS_GUIDE.md)** - Comprehensive transformation reference
- **[ADVANCED_CONCEPTS.md](ADVANCED_CONCEPTS.md)** - Advanced topics
- **[Apache Beam Official Docs](https://beam.apache.org/documentation/)**
- **[Beam Programming Guide](https://beam.apache.org/documentation/concepts/programming-model/)**
- **[Transforms Catalog](https://beam.apache.org/documentation/transforms/java/overview/)**

---

## ✅ Verification ChecklistAfter running each pipeline, verify:

- ✅ Pipeline compiles without errors
- ✅ Pipeline runs to completion
- ✅ Output files are generated in `output/` directory
- ✅ Log messages show expected transformations
- ✅ Data is correctly transformed in output files

---

## 🎓 Extension Ideas

Try modifying the pipelines to:

1. **Change filtering criteria** - What if salary thresholds are different?
2. **Add new transforms** - Can you add a currency conversion step?
3. **Modify output format** - Try CSV, JSON, or custom formats
4. **Combine pipelines** - Create a mega-pipeline using multiple patterns
5. **Add error handling** - What if some data is malformed?
6. **Create custom aggregations** - Implement percentile calculations
7. **Experiment with windowing** - Add time-based operations
8. **Test with larger data** - Generate more employee records
9. **Profile performance** - Which transforms are slowest?
10. **Deploy to Cloud** - Try Pipeline 13 on Google Dataflow (see [GCP_ENVIRONMENT_SETUP.md](GCP_ENVIRONMENT_SETUP.md))

---

## 📝 Summary

You now have:
- ✅ **13 complete, working pipelines**
- ✅ **Each focused on specific transformation concepts**
- ✅ **Comprehensive documentation**
- ✅ **Practical examples with real data processing**
- ✅ **A solid foundation in Apache Beam transformations**

**Next Steps:** Pick a pipeline that interests you, run it, study the code, modify it, and experiment!
