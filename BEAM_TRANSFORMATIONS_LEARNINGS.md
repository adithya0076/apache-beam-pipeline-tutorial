# Apache Beam Transformations - Learnings Summary

**Project:** qi-etl-pipeline
**Framework:** Apache Beam 2.50.0
**Runner:** DirectRunner (local)
**Domain:** Employee data ETL processing

---

## 1. Core Concepts

### Pipeline Structure
Every Beam pipeline follows the same pattern:
```
Pipeline.create() -> Read -> Transform(s) -> Write -> run().waitUntilFinish()
```

### PCollection
- The fundamental data abstraction in Beam - an immutable, distributed collection of elements.
- Each `.apply()` produces a new PCollection (they are never modified in place).
- A single PCollection can be consumed by multiple transforms (branching).

### DoFn (Do Function)
- The base class for user-defined element-wise processing logic.
- Uses `@ProcessElement` annotation with a `ProcessContext` parameter.
- All custom classes used inside DoFn must implement `Serializable`.

---

## 2. Transformations Covered

### 2.1 ParDo (Parallel Do)
**File:** `StarterPipeline.java`, used across all pipelines
**Purpose:** General-purpose, element-wise transform. The most flexible transform in Beam.

| Aspect       | Detail                                                    |
|--------------|-----------------------------------------------------------|
| Input:Output | 1-to-0, 1-to-1, or 1-to-many                             |
| Usage        | `ParDo.of(new MyDoFn())`                                 |
| Key Benefit  | Full control - can filter, transform, and emit 0+ outputs |

**What we learned:**
- Use for CSV parsing, data enrichment, conditional filtering, and record expansion.
- Calling `c.output()` multiple times inside a single `@ProcessElement` achieves FlatMap (1-to-many) behavior.
- Skipping `c.output()` achieves filtering behavior.

---

### 2.2 MapElements
**File:** `MapTransformPipeline.java`
**Purpose:** Simple 1-to-1 element transformation.

```java
.apply("Uppercase", MapElements.via(new SimpleFunction<String, String>() {
    @Override
    public String apply(String input) { return input.toUpperCase(); }
}))
```

**What we learned:**
- Cleaner syntax than ParDo for straightforward 1-to-1 mappings.
- Uses `SimpleFunction<InputT, OutputT>` to provide type information.
- Ideal for type conversions, field extraction, and formatting.

---

### 2.3 Filter
**File:** `FilterAndDistinctPipeline.java`
**Purpose:** Keep only elements matching a predicate.

```java
.apply("Filter by Age", Filter.by(emp -> emp.age >= 30))
```

**What we learned:**
- `Filter.by()` with a lambda is the cleanest approach for simple conditions.
- For multi-condition filters or filters that need logging, use a DoFn instead.
- Filters can be chained sequentially to apply multiple criteria.

---

### 2.4 Distinct
**File:** `FilterAndDistinctPipeline.java`
**Purpose:** Remove duplicate elements from a PCollection.

```java
.apply("Distinct Names", Distinct.create())
```

**What we learned:**
- Removes exact duplicates based on element equality.
- Works on any element type that has proper equals/hashCode (or on Strings directly).
- Can be combined with filters (e.g., filter first, then deduplicate).

---

### 2.5 Partition
**File:** `PartitionTransformPipeline.java`
**Purpose:** Split one PCollection into N non-overlapping partitions.

```java
PCollectionList<Employee> partitions = employees
    .apply("Partition by Salary", Partition.of(3, new SalaryBracketPartitioner()));

partitions.get(0) // Junior
partitions.get(1) // Mid
partitions.get(2) // Senior
```

**What we learned:**
- Returns a `PCollectionList` - access individual partitions via `.get(index)`.
- Must implement `Partition.PartitionFn<T>` returning a partition index (0 to N-1).
- Each element goes to exactly one partition (mutually exclusive).
- Three strategies explored:
  - **Range-based:** salary brackets, age groups.
  - **Hash-based:** round-robin distribution for load balancing.

---

### 2.6 Combine
**File:** `CombineTransformPipeline.java`
**Purpose:** Aggregate elements into a single value (reduce operations).

#### Combine.globally() - Aggregate all elements
```java
.apply("Sum All Salaries", Combine.globally(new SumSalaryCombineFn()))
```

#### Combine.perKey() - Aggregate per key
```java
.apply("Sum by Department", Combine.perKey(new SumSalaryCombineFn()))
```

**What we learned:**
- Custom `CombineFn<InputT, AccumT, OutputT>` requires implementing 4 methods:
  - `createAccumulator()` - initial state
  - `addInput()` - fold one element into accumulator
  - `mergeAccumulators()` - merge partial results (critical for parallelism)
  - `extractOutput()` - produce final result
- Accumulator class must be `Serializable`.
- Three CombineFn implementations built: **Sum**, **Average** (sum + count), **MinMax**.
- `Combine.perKey()` works on `KV<K, V>` pairs and produces `KV<K, OutputT>`.

---

### 2.7 GroupByKey
**File:** `AdvancedETLPipeline.java`, `JoinTransformPipeline.java`
**Purpose:** Group all values sharing the same key.

```java
PCollection<KV<String, Double>> deptSalaries = ...;
deptSalaries
    .apply("Group by Department", GroupByKey.create())
    // Output: KV<String, Iterable<Double>>
```

**What we learned:**
- Input must be `KV<K, V>` pairs. Output is `KV<K, Iterable<V>>`.
- The grouped `Iterable<V>` can only be iterated once per element (stream-based).
- Foundation for join-like operations when no dedicated join transform is available.
- More flexible than Combine when you need access to all individual values.

---

### 2.8 Join (via GroupByKey pattern)
**File:** `JoinTransformPipeline.java`
**Purpose:** Combine data from related sources by a common key.

**What we learned:**
- Beam doesn't have a built-in SQL-style JOIN for basic pipelines.
- Join is implemented by: key both sources by the join field -> GroupByKey -> process grouped data.
- Three join patterns implemented:
  - **Employees by department** - group and compute department-level aggregates.
  - **Enrich with derived data** - attach computed fields (age group) to records.
  - **Aggregation join** - count employees per department.

---

### 2.9 Count
**File:** `AdvancedStatsTransformPipeline.java`
**Purpose:** Count elements globally or per key.

```java
.apply("Count All", Count.globally())          // -> PCollection<Long>
.apply("Count per Name", Count.perElement())   // -> PCollection<KV<String, Long>>
```

**What we learned:**
- `Count.globally()` returns total count as a single Long.
- `Count.perElement()` counts occurrences of each distinct element.
- Useful for quick cardinality checks and frequency analysis.

---

### 2.10 Top
**File:** `AdvancedStatsTransformPipeline.java`
**Purpose:** Find the top N elements by a custom comparator.

```java
.apply("Top 3 Salaries", Top.of(3, (e1, e2) -> Double.compare(e2.salary, e1.salary)))
// Output: PCollection<List<Employee>>
```

**What we learned:**
- `Top.of(N, comparator)` returns a `PCollection<List<T>>` (single list).
- `Top.perKey(N, comparator)` returns top N per key.
- The comparator defines sort order - reverse the comparison for descending.
- Output is a List, so a subsequent ParDo is needed to unpack individual elements.

---

### 2.11 Flatten
**File:** `AdvancedStatsTransformPipeline.java`
**Purpose:** Merge multiple PCollections into one.

```java
PCollectionList.of(youngEmployees).and(midCareerEmployees).and(seniorEmployees)
    .apply("Flatten All", Flatten.pCollections())
```

**What we learned:**
- `PCollectionList` holds the collections to merge.
- All PCollections must have the same element type.
- Useful for merging results from parallel branches back into a single stream.
- Can label elements before flattening to preserve source tracking.

---

### 2.12 Custom PTransform
**File:** `AdvancedETLPipeline.java`
**Purpose:** Encapsulate a reusable sequence of transforms.

```java
static class AggregateByAgeGroupTransform
    extends PTransform<PCollection<KV<String, Double>>, PCollection<String>> {
    @Override
    public PCollection<String> expand(PCollection<KV<String, Double>> input) {
        return input
            .apply("Group", GroupByKey.create())
            .apply("Aggregate", ParDo.of(...));
    }
}
```

**What we learned:**
- Extends `PTransform<InputT, OutputT>` and implements `expand()`.
- Promotes reusability - compose multiple transforms into a named, testable unit.
- Applied like any built-in transform: `.apply("Name", new MyTransform())`.

---

### 2.13 Beam SQL (SqlTransform)
**File:** `BeamSQLPipeline.java`
**Purpose:** Query PCollections using standard SQL syntax instead of writing Java transform logic.

**Prerequisite - Schema & Row:**
Beam SQL requires typed PCollections with a `Schema`. Data must be converted to `Row` objects.

```java
// 1. Define a schema
Schema EMPLOYEE_SCHEMA = Schema.builder()
    .addStringField("name")
    .addInt32Field("age")
    .addDoubleField("salary")
    .build();

// 2. Convert data to Rows in a DoFn
Row row = Row.withSchema(EMPLOYEE_SCHEMA)
    .addValues("John Doe", 35, 5000.0)
    .build();

// 3. Attach schema to the PCollection
PCollection<Row> employees = parsed
    .setRowSchema(EMPLOYEE_SCHEMA);
```

#### Single-source queries (use `PCOLLECTION` as table name)
```java
// WHERE filtering
employees.apply(SqlTransform.query(
    "SELECT name, salary FROM PCOLLECTION WHERE salary >= 5000"));

// Computed columns
employees.apply(SqlTransform.query(
    "SELECT name, salary * 12 AS annual_salary FROM PCOLLECTION WHERE age > 30"));

// GROUP BY with aggregates
employees.apply(SqlTransform.query(
    "SELECT "
    + "  CASE WHEN age < 30 THEN 'YOUNG' WHEN age < 40 THEN 'MID' ELSE 'SENIOR' END AS age_group, "
    + "  COUNT(*) AS emp_count, SUM(salary) AS total, AVG(salary) AS avg_sal "
    + "FROM PCOLLECTION "
    + "GROUP BY CASE WHEN age < 30 THEN 'YOUNG' WHEN age < 40 THEN 'MID' ELSE 'SENIOR' END "
    + "HAVING AVG(salary) > 5000"));
```

#### Multi-source JOIN (use `PCollectionTuple` with `TupleTag` names as table aliases)
```java
PCollectionTuple.of(new TupleTag<>("Employees"), employees)
    .and(new TupleTag<>("Departments"), departments)
    .apply(SqlTransform.query(
        "SELECT e.name, e.salary, d.department "
        + "FROM Employees AS e "
        + "JOIN Departments AS d ON e.name = d.name"));
```

**What we learned:**
- `SqlTransform.query()` is the entry point - pass any SQL string.
- For single PCollection queries, reference the input as `PCOLLECTION`.
- For multi-source JOINs, use `PCollectionTuple` and reference sources by their `TupleTag` names.
- All PCollections used in SQL must have `.setRowSchema()` applied.
- Supports standard SQL: `SELECT`, `WHERE`, `GROUP BY`, `HAVING`, `JOIN`, `CASE WHEN`, aggregate functions (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`), and computed columns.
- Output is always `PCollection<Row>` - use a DoFn to convert back to strings for file output.
- Beam SQL uses Apache Calcite under the hood as the SQL engine.
- Great alternative to writing custom `CombineFn` or `GroupByKey` logic when the operation maps naturally to SQL.

**When to use Beam SQL vs Java transforms:**

| Use Beam SQL when... | Use Java transforms when... |
|----------------------|----------------------------|
| Aggregations (GROUP BY, SUM, AVG) | Custom element-wise logic (1-to-many) |
| Filtering with complex WHERE clauses | Side outputs / multiple output tags |
| JOINing multiple datasets | Stateful processing |
| Team is more comfortable with SQL | Performance-critical hot paths |
| Rapid prototyping of query logic | Windowing and triggers |

---

### 2.14 Execution & Runtime Concepts
**File:** `ExecutionConceptsPipeline.java`
**Purpose:** Understand how Beam pipelines execute - lifecycle, metrics, custom options, serialization.

#### Custom PipelineOptions
Define your own options interface to pass configurable parameters:
```java
public interface EmployeeEventOptions extends PipelineOptions {
    @Description("Path to the input file")
    @Default.String("input/employee_events.txt")
    String getInputFile();
    void setInputFile(String value);
}

// Register and use
PipelineOptionsFactory.register(EmployeeEventOptions.class);
EmployeeEventOptions options = PipelineOptionsFactory.fromArgs(args)
    .withValidation().as(EmployeeEventOptions.class);
Pipeline pipeline = Pipeline.create(options);
```

#### DoFn Lifecycle
Beam calls these methods in order on each worker:
```
@Setup       → once per DoFn instance (init resources)
  @StartBundle  → once per bundle (reset counters)
    @ProcessElement → once per element (core logic)
  @FinishBundle  → once per bundle (flush/log)
@Teardown    → once per DoFn instance (cleanup)
```

#### Metrics API
Track custom counters and distributions across the pipeline:
```java
private final Counter totalEvents = Metrics.counter("namespace", "total_events");
private final Distribution amounts = Metrics.distribution("namespace", "amounts");

// In @ProcessElement:
totalEvents.inc();
amounts.update((long) event.amount);

// After pipeline completes:
PipelineResult result = pipeline.run();
result.waitUntilFinish();
MetricResults metrics = result.metrics();
```

**What we learned:**
- Custom options with `@Description` and `@Default` make pipelines configurable without code changes.
- DoFn lifecycle hooks let you manage resources properly (open connections in `@Setup`, close in `@Teardown`).
- All DoFn fields must be `Serializable` or marked `transient` (and initialized in `@Setup`).
- Metrics (Counter, Distribution) survive serialization and are aggregated across all workers.
- Pipeline lifecycle: create -> apply -> run -> waitUntilFinish -> query metrics.

---

### 2.15 Event-Time Processing
**File:** `EventTimePipeline.java`
**Purpose:** Assign and work with event-time timestamps on elements.

#### Key concept: Event-Time vs Processing-Time
- **Event-time:** when the event actually occurred (embedded in the data).
- **Processing-time:** when the element is being processed (wall clock now).
- In streaming, these can differ by minutes/hours (late-arriving data).
- In batch, processing-time is always "now" but event-time comes from data.

#### WithTimestamps - Assign event-time
```java
PCollection<Event> timestamped = events
    .apply("Assign Timestamps",
        WithTimestamps.of((Event e) ->
            Instant.parse(e.timestamp, formatter))
        .withAllowedTimestampSkew(Duration.standardHours(24)));
```

#### Accessing timestamps in DoFn
```java
@ProcessElement
public void processElement(ProcessContext c) {
    Instant eventTime = c.timestamp();  // the assigned event-time
    MyEvent event = c.element();
    // Use eventTime for business logic (morning vs afternoon, etc.)
}
```

**What we learned:**
- By default, all elements have the minimum timestamp (`BoundedWindow.TIMESTAMP_MIN_VALUE`).
- `WithTimestamps` is the key transform to assign meaningful event-time from your data fields.
- `.withAllowedTimestampSkew()` is needed when data isn't strictly time-ordered.
- After assignment, `c.timestamp()` in any downstream DoFn returns the event-time.
- Event-time is the foundation for windowing - windows are defined over event-time, not processing-time.

---

### 2.16 Windowing & Triggers
**File:** `WindowingTriggersPipeline.java`
**Purpose:** Divide data into time-based windows and control when results are emitted.

#### Fixed Windows
Non-overlapping, fixed-size time intervals. Each element goes to exactly one window.
```java
.apply(Window.into(FixedWindows.of(Duration.standardMinutes(30))))
// Timeline: |---30min---|---30min---|---30min---|
```

#### Sliding Windows
Overlapping windows. Each element can belong to multiple windows. Good for moving averages.
```java
.apply(Window.into(
    SlidingWindows.of(Duration.standardMinutes(60))   // window size
                  .every(Duration.standardMinutes(30)))) // slide interval
// Window 1: |--------60min--------|
// Window 2:          |--------60min--------|
```

#### Session Windows
Per-key windows based on activity gaps. A new session starts when there's a gap larger than the specified duration.
```java
.apply(Window.into(Sessions.withGapDuration(Duration.standardMinutes(20))))
// Employee A: event--event--gap>20min--event--event
//             |---session 1---|       |--session 2--|
```

#### Triggers
Control when window results are emitted. Must be wrapped in `Repeatedly.forever()` to avoid data loss.
```java
.apply(Window.<KV<String, Double>>into(FixedWindows.of(Duration.standardMinutes(60)))
    .triggering(
        Repeatedly.forever(
            AfterWatermark.pastEndOfWindow()
                .withEarlyFirings(AfterPane.elementCountAtLeast(3))))
    .withAllowedLateness(Duration.standardMinutes(10))
    .discardingFiredPanes())
```

#### Accumulation Modes
- **`discardingFiredPanes()`** — each pane only contains NEW data since the last firing.
- **`accumulatingFiredPanes()`** — each pane contains ALL data seen so far in the window.

#### Accessing Window Info in DoFn
```java
@ProcessElement
public void processElement(ProcessContext c, BoundedWindow window) {
    if (window instanceof IntervalWindow) {
        IntervalWindow iw = (IntervalWindow) window;
        // iw.start(), iw.end() give window boundaries
    }
}
```

**What we learned:**
- Windows divide a PCollection into finite chunks over event-time.
- Without windowing, `GroupByKey`/`Combine` over unbounded data would never complete.
- Fixed = non-overlapping, Sliding = overlapping, Session = per-key activity-based.
- Triggers must be wrapped in `Repeatedly.forever()` to avoid losing late data.
- `withAllowedLateness()` defines how long after the watermark Beam accepts late elements.
- `BoundedWindow` parameter in DoFn gives access to the window of each element.

---

## 3. Key Patterns & Best Practices

| Pattern | Description |
|---------|-------------|
| **Serializable POJOs** | All data classes used in transforms must implement `Serializable` |
| **Error handling in DoFn** | Use try-catch inside `@ProcessElement`, log warnings, skip bad records |
| **Branching pipelines** | A single PCollection can feed multiple independent transform chains |
| **Named transforms** | Always use `.apply("Descriptive Name", ...)` for debugging and monitoring |
| **I/O with shards** | Use `.withNumShards(1)` for single output file (dev only; remove in prod) |

---

### 2.17 Cloud I/O: GCS Avro to BigQuery
**File:** `GcsAvroToBigQueryPipeline.java` + `CsvToAvroConverter.java`
**Purpose:** Read Avro files from Google Cloud Storage, filter/enrich, and write to BigQuery.

| Aspect       | Detail                                                    |
|--------------|-----------------------------------------------------------|
| Source       | `AvroIO.readGenericRecords(schema).from("gs://...")` — reads Avro from GCS |
| Sink         | `BigQueryIO.writeTableRows().to("project:dataset.table")` — writes to BQ |
| Runner       | DataflowRunner (cloud) or DirectRunner (local with GCP credentials) |
| Options      | Extends `DataflowPipelineOptions` for `--project`, `--region`, etc. |

**Key Concepts:**

| Concept | Description |
|---------|-------------|
| **Avro GenericRecord** | Schema-based record access without code generation. Fields accessed via `record.get("name")`. |
| **Inline Avro Schema** | JSON schema string parsed by `new Schema.Parser().parse(json)`. No `.avsc` file needed. |
| **AvroIO** | `AvroIO.readGenericRecords(schema).from(path)` reads Avro files. GCS paths (`gs://`) resolved automatically. |
| **BigQueryIO** | `BigQueryIO.writeTableRows()` writes `TableRow` objects. Define schema with `TableSchema`/`TableFieldSchema`. |
| **TableRow** | BigQuery row object. Set fields via `.set("name", value)`. |
| **CreateDisposition** | `CREATE_IF_NEEDED` auto-creates the BQ table if it doesn't exist. |
| **WriteDisposition** | `WRITE_TRUNCATE` (overwrite) vs `WRITE_APPEND` (add) vs `WRITE_EMPTY` (fail if exists). |
| **DataflowPipelineOptions** | Extends `PipelineOptions` with `--project`, `--region`, `--runner`, `--tempLocation`, `--stagingLocation`. |

**What we learned:**
- `AvroIO` + `BigQueryIO` are in the `beam-sdks-java-io-google-cloud-platform` dependency.
- `DataflowRunner` is in `beam-runners-google-cloud-dataflow-java`.
- Filter BEFORE enrichment for efficiency (fewer records to process downstream).
- `GenericRecord` is simpler than generated Avro classes for learning — no build plugins needed.
- BigQuery `TableSchema` uses types: `STRING`, `INTEGER`, `FLOAT`, `BOOLEAN`, `TIMESTAMP`.
- GCP environment setup: project, APIs, IAM roles, GCS bucket, BQ dataset. See `GCP_ENVIRONMENT_SETUP.md`.

---

## 4. Transform Selection Guide

```
Need to transform each element?
  ├── Simple 1-to-1 mapping  -->  MapElements
  ├── Complex logic / 1-to-many -->  ParDo (DoFn)
  └── Only keeping some elements -->  Filter.by()

Need to aggregate?
  ├── Sum / Avg / MinMax  -->  Combine.globally() or Combine.perKey()
  ├── Count elements      -->  Count.globally() or Count.perElement()
  ├── Top N elements      -->  Top.of() or Top.perKey()
  └── Custom aggregation  -->  GroupByKey + ParDo

Need to restructure?
  ├── Split into groups   -->  Partition.of()
  ├── Merge streams       -->  Flatten.pCollections()
  ├── Remove duplicates   -->  Distinct.create()
  └── Join two datasets   -->  GroupByKey pattern or SQL JOIN

Prefer SQL syntax over Java?
  ├── Filter with WHERE   -->  SqlTransform.query("SELECT ... WHERE ...")
  ├── Aggregate with GROUP BY -->  SqlTransform.query("SELECT ... GROUP BY ...")
  └── JOIN multiple sources -->  PCollectionTuple + SqlTransform.query("... JOIN ...")

Working with time?
  ├── Assign event timestamps -->  WithTimestamps.of()
  ├── Fixed time intervals    -->  Window.into(FixedWindows.of())
  ├── Overlapping intervals   -->  Window.into(SlidingWindows.of().every())
  ├── Activity-based sessions -->  Window.into(Sessions.withGapDuration())
  └── Control emit timing     -->  .triggering(Repeatedly.forever(...))

Pipeline runtime concerns?
  ├── Configurable parameters -->  Custom PipelineOptions interface
  ├── Track counts/stats      -->  Metrics.counter() / Metrics.distribution()
  └── Resource management     -->  DoFn lifecycle (@Setup / @Teardown)

Cloud I/O (GCS + BigQuery)?
  ├── Read Avro from GCS      -->  AvroIO.readGenericRecords(schema).from("gs://...")
  ├── Write to BigQuery        -->  BigQueryIO.writeTableRows().to("project:dataset.table")
  ├── Run on Dataflow          -->  --runner=DataflowRunner
  └── Convert CSV to Avro      -->  CsvToAvroConverter utility
```

---

## 5. Pipeline Inventory

| # | Pipeline Class | Transforms Demonstrated |
|---|---------------|------------------------|
| 1 | `StarterPipeline` | ParDo, Filter, TextIO read/write |
| 2 | `MapTransformPipeline` | MapElements, ParDo (map & flatmap), chained maps |
| 3 | `FilterAndDistinctPipeline` | Filter.by(), multi-condition DoFn filter, Distinct |
| 4 | `PartitionTransformPipeline` | Partition (salary, age, round-robin strategies) |
| 5 | `CombineTransformPipeline` | Combine.globally(), Combine.perKey(), custom CombineFn, GroupByKey |
| 6 | `JoinTransformPipeline` | GroupByKey-based joins, enrichment patterns |
| 7 | `AdvancedETLPipeline` | KV transforms, GroupByKey, custom PTransform |
| 8 | `AdvancedStatsTransformPipeline` | Count, Top, Flatten, PCollectionList |
| 9 | `BeamSQLPipeline` | Schema, Row, SqlTransform, SQL JOIN, GROUP BY, HAVING |
| 10 | `ExecutionConceptsPipeline` | PipelineOptions, DoFn lifecycle, Metrics API, serialization |
| 11 | `EventTimePipeline` | WithTimestamps, event-time vs processing-time, timestamp access |
| 12 | `WindowingTriggersPipeline` | Fixed/Sliding/Session windows, triggers, accumulation modes |
| 13 | `GcsAvroToBigQueryPipeline` | AvroIO (GCS), BigQueryIO, GenericRecord, DataflowRunner |
| — | `CsvToAvroConverter` | Utility: converts CSV to Avro for pipeline testing |

---

## 6. Running the Pipelines

```bash
# Compile
mvn compile

# Run any pipeline
mvn compile exec:java -Dexec.mainClass=com.example.<PipelineClassName>

# Examples
mvn compile exec:java -Dexec.mainClass=com.example.StarterPipeline
mvn compile exec:java -Dexec.mainClass=com.example.BeamSQLPipeline
mvn compile exec:java -Dexec.mainClass=com.example.ExecutionConceptsPipeline
mvn compile exec:java -Dexec.mainClass=com.example.EventTimePipeline
mvn compile exec:java -Dexec.mainClass=com.example.WindowingTriggersPipeline

# Pipeline 13: GCS Avro -> BigQuery (requires GCP setup)
mvn exec:java -Dexec.mainClass="com.example.CsvToAvroConverter"
mvn exec:java -Dexec.mainClass="com.example.GcsAvroToBigQueryPipeline" \
  -Dexec.args="--runner=DataflowRunner --project=PROJECT --region=us-central1 \
    --inputAvro=gs://BUCKET/input/employees.avro \
    --outputTable=PROJECT:dataset.enriched_employees \
    --tempLocation=gs://BUCKET/temp --stagingLocation=gs://BUCKET/staging"
```

Input data:
- `input/employees.txt` — used by pipelines 1-9 (batch CSV data)
- `input/employee_events.txt` — used by pipelines 10-12 (timestamped event data)
- `input/employees.avro` — generated by CsvToAvroConverter, used by pipeline 13 (cloud I/O)

Results are written to `output/` (local pipelines) or BigQuery (pipeline 13).

**Notes:**
- Beam SQL pipeline requires `beam-sdks-java-extensions-sql` Maven dependency.
- GCS/BigQuery pipeline requires `beam-sdks-java-io-google-cloud-platform` + GCP setup. See `GCP_ENVIRONMENT_SETUP.md`.
