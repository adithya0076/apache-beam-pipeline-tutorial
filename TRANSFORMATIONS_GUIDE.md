# Complete Guide to Apache Beam Transformations

## Overview

Apache Beam provides a rich set of transformations to process data in your pipelines. This guide covers all major transformation types with examples and use cases.

## Table of Contents

1. [Basic Transformations](#basic-transformations)
2. [Map & FlatMap](#map--flatmap)
3. [Filter & Distinct](#filter--distinct)
4. [Partition](#partition)
5. [Grouping & Combining](#grouping--combining)
6. [Counting & Statistics](#counting--statistics)
7. [Joining](#joining)
8. [Flattening](#flattening)
9. [Best Practices](#best-practices)

---

## Basic Transformations

### ParDo - Parallel Do
Applies a user-defined function (DoFn) to each element independently.

```java
pipeline
    .apply(ParDo.of(new MyDoFn()))
```

**When to use:**
- Custom transformations on each element
- 1-to-1, 1-to-many, or conditional output
- Complex business logic
- Logging/side effects

**Example:** [MapTransformPipeline.java](src/main/java/com/example/MapTransformPipeline.java)

### MapElements - Simple Mapping
One-to-one transformation with SimpleFunction or lambda.

```java
pipeline
    .apply(MapElements.via(new SimpleFunction<InputType, OutputType>() {
        public OutputType apply(InputType input) {
            return transform(input);
        }
    }))
```

**When to use:**
- Simple type conversions
- Single-line transformations
- Lambda functions

---

## Map & FlatMap

### MapElements (1-to-1)
Transform each element to exactly one output element.

**Input:** Employee → **Output:** SalaryInfo

```java
employees
    .apply("Format Salary",
        MapElements.via(emp -> String.format("%s: $%.2f", emp.name, emp.salary)))
```

### ParDo (1-to-many / FlatMap)
Transform each element to zero, one, or multiple output elements.

**Input:** Employee → **Output:** Name, AgeGroup, SalaryBracket, Benefits

```java
employees
    .apply("Expand Employee Data",
        ParDo.of(new DoFn<Employee, String>() {
            @ProcessElement
            public void process(ProcessContext c) {
                Employee emp = c.element();
                c.output("EMPLOYEE:" + emp.name);
                c.output("AGE:" + (emp.age < 30 ? "YOUNG" : "SENIOR"));
                c.output("SALARY:" + emp.salary);
            }
        }))
```

**Key difference from Map:**
- Map: 1 element → 1 element (always)
- FlatMap: 1 element → 0, 1, or many elements

**Use cases:**
- Exploding data: Single row → Multiple rows
- Conditional output: Output only when condition met
- Parsing complex data: One record → Multiple fields

See: [MapTransformPipeline.java](src/main/java/com/example/MapTransformPipeline.java)

---

## Filter & Distinct

### Filter
Keep only elements matching a condition.

```java
employees
    .apply("Age >= 30", Filter.by(emp -> emp.age >= 30))
```

**Input:** 10 employees → **Output:** 6 employees (age >= 30)

**Multi-condition filtering:**
```java
employees
    .apply("Complex Filter",
        ParDo.of(new DoFn<Employee, Employee>() {
            @ProcessElement
            public void process(ProcessContext c) {
                Employee emp = c.element();
                if (emp.age >= 30 && emp.age <= 40 && emp.salary > 5000) {
                    c.output(emp);  // Only output if conditions met
                }
            }
        }))
```

### Distinct
Remove duplicate elements (keeps unique values only).

```java
names
    .apply(Distinct.create())
```

**Input:** ["John", "Jane", "John", "Robert"] → **Output:** ["John", "Jane", "Robert"]

**Use cases:**
- Remove duplicate records
- Get unique values from a stream
- Data deduplication

See: [FilterAndDistinctPipeline.java](src/main/java/com/example/FilterAndDistinctPipeline.java)

---

## Partition

Split one PCollection into N independent partitions.

```java
PCollectionList<Employee> partitions = employees
    .apply("Split", Partition.of(3, new Partition.PartitionFn<Employee>() {
        @Override
        public int partitionFor(Employee emp, int numPartitions) {
            if (emp.salary < 5000) return 0;      // Junior
            else if (emp.salary < 7000) return 1; // Mid
            else return 2;                         // Senior
        }
    }));

// Process each partition independently
partitions.get(0).apply(/* junior processing */);
partitions.get(1).apply(/* mid processing */);
partitions.get(2).apply(/* senior processing */);
```

**Key points:**
- **Why Partition?** Distribute data for parallel processing by buckets
- **Different from Filter:** Creates explicit separate collections
- **Use cases:**
  - Load balancing across workers
  - Different processing pipelines for different data categories
  - Conditional branching in pipelines

### Partition Strategies

**1. By salary bracket:**
```java
int partitionFor(Employee emp, int numPartitions) {
    if (emp.salary < 5000) return 0;
    else if (emp.salary < 7000) return 1;
    else return 2;
}
```

**2. By age group:**
```java
int partitionFor(Employee emp, int numPartitions) {
    if (emp.age < 30) return 0;
    else if (emp.age < 40) return 1;
    else return 2;
}
```

**3. Round-robin (load balancing):**
```java
int partitionFor(Employee emp, int numPartitions) {
    return Math.abs(emp.name.hashCode()) % numPartitions;
}
```

See: [PartitionTransformPipeline.java](src/main/java/com/example/PartitionTransformPipeline.java)

---

## Grouping & Combining

### GroupByKey
Group values by key.

```java
employees
    .apply("Extract Dept-Salary",
        MapElements.via(emp -> KV.of(emp.department, emp.salary)))
    .apply("Group by Department", GroupByKey.create())
    // Output: KV<String, Iterable<Double>>
```

**Input:**
```
(Eng, 5000)
(Eng, 6000)
(Ops, 4000)
```

**Output:**
```
(Eng, [5000, 6000])
(Ops, [4000])
```

### Combine - Global
Combine all elements into a single value.

```java
// Sum all salaries
salaries
    .apply(Combine.globally(new SumSalaryCombineFn()))
    // Output: Single Long value with total

// Average
salaries
    .apply(Combine.globally(new AverageSalaryCombineFn()))
    // Output: Single Double value with average
```

### Combine - Per Key
Combine values for each key.

```java
kvPairs
    .apply(Combine.perKey(new SumSalaryCombineFn()))
    // Input: KV<String, Double> (many per key)
    // Output: KV<String, Double> (one per key with combined value)
```

### Custom CombineFn
```java
static class SumSalaryCombineFn extends Combine.CombineFn<Double, SumAccumulator, Double> {
    static class SumAccumulator {
        double sum = 0;
    }

    @Override
    public SumAccumulator createAccumulator() {
        return new SumAccumulator();
    }

    @Override
    public SumAccumulator addInput(SumAccumulator acc, Double salary) {
        acc.sum += salary;
        return acc;
    }

    @Override
    public SumAccumulator mergeAccumulators(Iterable<SumAccumulator> accs) {
        SumAccumulator merged = createAccumulator();
        for (SumAccumulator acc : accs) {
            merged.sum += acc.sum;
        }
        return merged;
    }

    @Override
    public Double extractOutput(SumAccumulator acc) {
        return acc.sum;
    }
}
```

See: [CombineTransformPipeline.java](src/main/java/com/example/CombineTransformPipeline.java)

---

## Counting & Statistics

### Count.globally()
Count total elements in PCollection.

```java
employees
    .apply("Count All", Count.globally())
    // Output: Single Long with total count
```

### Count.perElement()
Count occurrences of each unique element.

```java
names
    .apply("Count per Name", Count.perElement())
    // Input: "John", "Jane", "John", "John"
    // Output: KV("John", 3), KV("Jane", 1)
```

### Top.of()
Find top N elements globally.

```java
employees
    .apply("Top 3 Earners",
        Top.of(3, (e1, e2) -> Double.compare(e2.salary, e1.salary)))
    // Output: List<Employee> with 3 highest earners
```

### Top.perKey()
Find top N elements per key.

```java
kvPairs  // KV<Department, Employee>
    .apply("Top 2 per Department",
        Top.perKey(2, (e1, e2) -> Double.compare(e2.salary, e1.salary)))
    // Output: KV<Department, List<Employee>> (top 2 per dept)
```

See: [AdvancedStatsTransformPipeline.java](src/main/java/com/example/AdvancedStatsTransformPipeline.java)

---

## Joining

Join multiple PCollections by key.

### Two-way Join using CoGroupByKey
```java
TupleTag<Employee> empTag = new TupleTag<>();
TupleTag<Department> deptTag = new TupleTag<>();

employees          // KV<deptName, Employee>
    .apply(KeyedPCollectionTuple
        .of(empTag, employees)
        .and(deptTag, departments)
        .apply(CoGbk.create()))
    .apply(ParDo.of(new DoFn<KV<String, CoGbk.Result>, String>() {
        @ProcessElement
        public void process(ProcessContext c) {
            KV<String, CoGbk.Result> elem = c.element();
            String deptName = elem.getKey();
            
            Iterable<Employee> emps = elem.getValue().getAll(empTag);
            Iterable<Department> depts = elem.getValue().getAll(deptTag);
            
            for (Department dept : depts) {
                for (Employee emp : emps) {
                    // Process joined records
                    c.output(String.format("%s - %s", emp.name, dept.budget));
                }
            }
        }
    }))
```

### Three-way Join
```java
KeyedPCollectionTuple
    .of(empTag, employees)
    .and(deptTag, departments)
    .and(managerTag, managers)
    .apply(CoGbk.create())
```

**Key Points:**
- **By key:** Only elements with matching keys are joined
- **Output:** Empty if one PCollection missing the key
- **TupleTag:** Unique identifier for each PCollection in join

See: [JoinTransformPipeline.java](src/main/java/com/example/JoinTransformPipeline.java)

---

## Flattening

Merge multiple PCollections into one.

```java
PCollectionList<Employee> collections = PCollectionList
    .of(youngEmployees)
    .and(midCareerEmployees)
    .and(seniorEmployees);

collections
    .apply("Merge All Groups", Flatten.pCollections())
    .apply(/* your transforms */)
```

**Use cases:**
- Combine results from branching pipelines
- Merge data from multiple sources
- Reassemble data after processing separate partitions

### Flattening with Source Tracking
```java
PCollection<String> young = youngEmps
    .apply("Label Young", MapElements.via(emp -> "YOUNG:" + emp.name));

PCollection<String> senior = seniorEmps
    .apply("Label Senior", MapElements.via(emp -> "SENIOR:" + emp.name));

PCollectionList.of(young)
    .and(senior)
    .apply("Merge Labeled", Flatten.pCollections())
    // Output distinguishes source with labels
```

See: [AdvancedStatsTransformPipeline.java](src/main/java/com/example/AdvancedStatsTransformPipeline.java)

---

## Advanced Transformations

### Side Inputs
Pass additional data to transformations (broadcast variables).

```java
PCollection<Employee> employees = ...;
PCollection<String> allowedNames = ...;  // Small reference data

employees
    .apply("Filter by Reference",
        ParDo.of(new DoFn<Employee, Employee>() {
            // Access reference data in processElement
        }).withSideInputs(allowedNames))
```

### Windowing
Group elements by time windows (for streaming).

```java
elements
    .apply(Window.into(FixedWindows.of(Duration.standardSeconds(10))))
    .apply(/* aggregate per window */)
```

### State and Timers
Maintain state across multiple elements (for streaming).

```java
ParDo.of(new DoFn<KV<String, Integer>, String>() {
    @StateId("count")
    private final StateSpec<ValueState<Integer>> countSpec =
        StateSpecs.value(VarIntCoder.of());

    @ProcessElement
    public void process(ProcessContext c, @State("count") ValueState<Integer> count) {
        // Access and modify state
    }
})
```

---

## Transformation Comparison Table

| Transform | Input | Output | Use Case |
|-----------|-------|--------|----------|
| **ParDo** | Element | 0-N elements | Custom logic, 1-to-many |
| **MapElements** | Element | 1 element | Simple type conversion |
| **Filter** | Element | 0-1 element | Conditional filtering |
| **Distinct** | Element | 0-1 unique | Remove duplicates |
| **Partition** | PCollection | N PCollections | Split by category |
| **GroupByKey** | KV pairs | KV<K, Iterable<V>> | Group by key |
| **Combine.globally()** | Elements | 1 value | Aggregate all |
| **Combine.perKey()** | KV pairs | KV<K, Value> | Aggregate per key |
| **Count.globally()** | Elements | Long | Count total |
| **Count.perElement()** | Elements | KV<E, Long> | Count each value |
| **Top.of()** | Elements | List<E> | N largest |
| **CoGroupByKey** | Multiple KV | KV<K, Result> | Join PCollections |
| **Flatten** | N PCollections | 1 PCollection | Merge collections |

---

## Pipeline Examples

### Example 1: Simple ETL
```
Read → Parse → Filter → Transform → Write
```
See: [StarterPipeline.java](src/main/java/com/example/StarterPipeline.java)

### Example 2: Aggregation
```
Read → Filter → GroupByKey → Combine → Write
```
See: [AdvancedETLPipeline.java](src/main/java/com/example/AdvancedETLPipeline.java)

### Example 3: Complex Analysis
```
Read → Filter → Partition → Process Each → Combine → Write
```
See: [PartitionTransformPipeline.java](src/main/java/com/example/PartitionTransformPipeline.java)

---

## Best Practices

### 1. Use Correct Transform Type
- **MapElements** for simple conversions
- **ParDo** for complex logic
- **Filter** for filtering (not ParDo)
- **Combine** for aggregations (more efficient than GroupByKey + ParDo)

### 2. Optimize Performance
```java
// ❌ Inefficient: Manual aggregation
.apply(GroupByKey.create())
.apply(ParDo.of(/* manual sum */))

// ✅ Better: Use Combine
.apply(Combine.perKey(new SumCombineFn()))
```

### 3. Handle Serialization
```java
// All classes used in transforms must be Serializable
static class MyData implements Serializable {
    // ...
}
```

### 4. Use Named Transforms
```java
// ✅ Good: Descriptive names for debugging
.apply("Extract Department", MapElements.via(...))
.apply("Filter High Salary", Filter.by(...))
.apply("Group by Dept", GroupByKey.create())

// ❌ Avoid: Generic names
.apply(MapElements.via(...))
.apply(Filter.by(...))
```

### 5. Logging and Debugging
```java
.apply("Debug Log", ParDo.of(new DoFn<Element, Element>() {
    @ProcessElement
    public void process(ProcessContext c) {
        LOG.info("Processing: {}", c.element());
        c.output(c.element());
    }
}))
```

### 6. Error Handling
```java
@ProcessElement
public void process(ProcessContext c) {
    try {
        c.output(transform(c.element()));
    } catch (Exception e) {
        LOG.error("Error processing element: {}", c.element(), e);
        // Don't fail the pipeline - skip this element
    }
}
```

---

## Running All Transform Examples

```bash
# Compile all
mvn clean compile

# Run each pipeline
mvn exec:java -Dexec.mainClass="com.example.MapTransformPipeline"
mvn exec:java -Dexec.mainClass="com.example.FilterAndDistinctPipeline"
mvn exec:java -Dexec.mainClass="com.example.PartitionTransformPipeline"
mvn exec:java -Dexec.mainClass="com.example.CombineTransformPipeline"
mvn exec:java -Dexec.mainClass="com.example.JoinTransformPipeline"
mvn exec:java -Dexec.mainClass="com.example.AdvancedStatsTransformPipeline"
```

Check output files in `output/` directory.

---

## Further Learning

- [Apache Beam Transforms Documentation](https://beam.apache.org/documentation/transforms/java/overview/)
- [Beam Programming Guide](https://beam.apache.org/documentation/concepts/programming-model/)
- [Beam Examples Repository](https://github.com/apache/beam/tree/master/examples)

---

## Index of Pipelines

| Pipeline | Concepts | File |
|----------|----------|------|
| Starter ETL | Basic Read/Parse/Filter/Write | [StarterPipeline.java](src/main/java/com/example/StarterPipeline.java) |
| Advanced ETL | GroupByKey, Aggregation | [AdvancedETLPipeline.java](src/main/java/com/example/AdvancedETLPipeline.java) |
| Map Transform | MapElements, ParDo, FlatMap | [MapTransformPipeline.java](src/main/java/com/example/MapTransformPipeline.java) |
| Filter & Distinct | Filter, Distinct, Conditions | [FilterAndDistinctPipeline.java](src/main/java/com/example/FilterAndDistinctPipeline.java) |
| Partition | Partitioning Strategies | [PartitionTransformPipeline.java](src/main/java/com/example/PartitionTransformPipeline.java) |
| Combine | Custom Aggregations | [CombineTransformPipeline.java](src/main/java/com/example/CombineTransformPipeline.java) |
| Join | CoGroupByKey, Multi-way Joins | [JoinTransformPipeline.java](src/main/java/com/example/JoinTransformPipeline.java) |
| Statistics | Count, Top, Flatten | [AdvancedStatsTransformPipeline.java](src/main/java/com/example/AdvancedStatsTransformPipeline.java) |
