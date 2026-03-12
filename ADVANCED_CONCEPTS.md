# Advanced ETL Concepts Guide

Companion guide to `AdvancedETLPipeline.java` - demonstrates intermediate Beam concepts.

## What This Pipeline Does

Reads employee data and computes salary statistics grouped by age categories:
- **<30**: Employees under 30
- **30-40**: Employees 30-40 years old  
- **40+**: Employees 40 and above

Output includes: age group, total salary, count, average salary.

## Advanced Concepts Demonstrated

### 1. **Key-Value Transforms (KV)**

```java
KV<String, Double> kvPair = KV.of("30-40", 5000.0);
```

Beam treats key-value pairs specially for:
- **Grouping** - GroupByKey collects all values with the same key
- **Joining** - Combine data from multiple sources
- **Windowing** - Process KV pairs within time windows

### 2. **MapElements - Convert Between Types**

Simple transformation without custom DoFn:
```java
input.apply(MapElements.via(new SimpleFunction<InputType, OutputType>() {
    public OutputType apply(InputType in) { 
        return transform(in); 
    }
}))
```

Similar to `map()` in functional programming.

### 3. **GroupByKey - Aggregation**

```java
input
    .apply(GroupByKey.create())
    // Output type: KV<K, Iterable<V>>
```

Critical operation for:
- Summing values by key
- Counting occurrences
- Computing min/max
- Any group-level aggregation

**How it works:**
1. Takes: `PCollection<KV<K, V>>`
2. Groups by key: `KV<K, V>` → `KV<K, Iterable<V>>`
3. Example: 
   - Input: `(age-group: "30-40", salary: 5000)`, `(age-group: "30-40", salary: 5500)`
   - Output: `(age-group: "30-40", [5000, 5500])`

### 4. **Custom PTransform - Composition**

```java
static class AggregateByAgeGroupTransform 
    extends PTransform<PCollection<KV<String, Double>>, PCollection<String>> {
    
    @Override
    public PCollection<String> expand(PCollection<KV<String, Double>> input) {
        return input
            .apply(GroupByKey.create())
            .apply(/* more transforms */);
    }
}
```

Benefits:
- Reusable transform logic
- Encapsulate complex pipelines
- Compose transforms together
- Generic input/output types

Used in pipeline:
```java
.apply("Aggregate", new AggregateByAgeGroupTransform())
```

### 5. **Iterable Processing**

In DoFn, iterate over grouped values:
```java
DoFn<KV<String, Iterable<Double>>, String>() {
    @ProcessElement
    public void processElement(ProcessContext c) {
        KV<String, Iterable<Double>> element = c.element();
        for (Double salary : element.getValue()) {
            // Process each value in the group
        }
    }
}
```

**Why not List?** 
- Iterable is lazy/streaming
- Works with distributed data
- Doesn't require loading all values into memory

## Complete Pipeline Flow

```
Input: employees.txt
│
├─> Parse CSV → Employee objects
│
├─> Extract (ageGroup, salary) → KV pairs
│   "30-40" → 5000
│   "30-40" → 5500
│   "<30"  → 4000
│   "40+"  → 6500
│   ...
│
├─> GroupByKey → Group by age
│   "30-40" → [5000, 5500, 5600, 5900]
│   "<30"   → [4000, 4200, 4500, 4800]
│   "40+"   → [6500, 8000]
│
├─> Calculate Stats
│   "30-40" → "30-40,23000.00,4,5750.00"
│   "<30"   → "<30,17500.00,4,4375.00"
│   "40+"   → "40+,14500.00,2,7250.00"
│
└─> Write to output file
```

## Running the Advanced Pipeline

```bash
# From project root
mvn exec:java -Dexec.mainClass="com.example.AdvancedETLPipeline"
```

Check output:
```bash
cat output/salary_stats-00000-of-00001
```

## Common Aggregation Patterns

### Sum by Group
```java
input
    .apply(GroupByKey.create())
    .apply(ParDo.of(new DoFn<KV<String, Iterable<Double>>, KV<String, Double>>() {
        @ProcessElement
        public void process(ProcessContext c) {
            double sum = 0;
            for (Double val : c.element().getValue()) {
                sum += val;
            }
            c.output(KV.of(c.element().getKey(), sum));
        }
    }))
```

### Count by Group
```java
input
    .apply(GroupByKey.create())
    .apply(ParDo.of(new DoFn<KV<String, Iterable<?> >, KV<String, Integer>>() {
        @ProcessElement
        public void process(ProcessContext c) {
            int count = 0;
            for (Object val : c.element().getValue()) {
                count++;
            }
            c.output(KV.of(c.element().getKey(), count));
        }
    }))
```

### Min/Max by Group
```java
input
    .apply(GroupByKey.create())
    .apply(ParDo.of(new DoFn<KV<String, Iterable<Double>>, KV<String, Double>>() {
        @ProcessElement
        public void process(ProcessContext c) {
            double max = Double.MIN_VALUE;
            for (Double val : c.element().getValue()) {
                max = Math.max(max, val);
            }
            c.output(KV.of(c.element().getKey(), max));
        }
    }))
```

## Beam Built-in Combine Transforms

Instead of manual GroupByKey + ParDo, use:
```java
import org.apache.beam.sdk.transforms.Combine;

input
    .apply(Combine.perKey(new Combine.CombineFn<Double, ?, Double>() {
        // Implement createAccumulator(), addInput(), mergeAccumulators(), 
        // extractOutput(), getDefaultValue()
    }))
```

## Practice Exercises

1. **Modify the pipeline** to compute median salary by age group
2. **Add a filter** to only show age groups with > 3 employees
3. **Create a new PTransform** for percentile calculations
4. **Use Combine** instead of manual GroupByKey aggregation
5. **Add windowing** to process data in batches

## Next Steps

- Learn **Side Inputs** for passing configuration data
- Explore **Stateful Processing** for complex state management
- Study **Windowing** for time-based aggregations
- Understand **Runners** - how Beam executes on different platforms
