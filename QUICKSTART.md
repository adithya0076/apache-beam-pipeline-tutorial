# Quick Start Guide

## Project Structure

```
qi-etl-pipeline/
├── pom.xml                                    # Maven config (Beam dependencies)
├── README.md                                  # Core concepts & basic pipeline
├── ADVANCED_CONCEPTS.md                       # Advanced concepts guide
├── input/
│   └── employees.txt                          # Sample input data
├── output/                                    # Generated output files
│   ├── processed_employees-00000-of-00001    # Basic pipeline output
│   └── salary_stats-00000-of-00001           # Advanced pipeline output
└── src/main/java/com/example/
    ├── StarterPipeline.java                  # Basic ETL (Extract, Transform, Load)
    └── AdvancedETLPipeline.java              # Advanced ETL (Aggregations)
```

## Two Pipeline Examples

### 1. **StarterPipeline.java** - Basic ETL
Best for learning: Read → Parse → Filter → Enrich → Write

**What it does:**
- Reads CSV employee data
- Filters: keeps only employees aged 30+
- Enriches: calculates annual salary & benefits tier
- Writes: processed data to output file

**Run:**
```bash
mvn exec:java -Dexec.mainClass="com.example.StarterPipeline"
```

**Key concepts:** ParDo, TextIO, Filter, Serializable POJO

**Output:** [output/processed_employees-00000-of-00001](output/processed_employees-00000-of-00001)

---

### 2. **AdvancedETLPipeline.java** - Aggregations
For intermediate concepts: Extract KV pairs → Group → Aggregate → Write

**What it does:**
- Parses employee data
- Groups employees by age category
- Computes: total salary, count, average salary per group
- Writes: aggregated statistics

**Run:**
```bash
mvn exec:java -Dexec.mainClass="com.example.AdvancedETLPipeline"
```

**Key concepts:** KV pairs, GroupByKey, Custom PTransform, Iteration

**Output:** [output/salary_stats-00000-of-00001](output/salary_stats-00000-of-00001)

---

## How to Build

```bash
# Compile both pipelines
mvn clean compile

# Or skip tests if needed
mvn clean compile -DskipTests
```

## How to Run

```bash
# Run basic pipeline
mvn exec:java -Dexec.mainClass="com.example.StarterPipeline"

# Run advanced pipeline
mvn exec:java -Dexec.mainClass="com.example.AdvancedETLPipeline"

# Run with logging
mvn exec:java -Dexec.mainClass="com.example.StarterPipeline" -e
```

## Check Results

```bash
# View basic pipeline output
cat output/processed_employees-00000-of-00001

# View aggregated stats
cat output/salary_stats-00000-of-00001

# List all outputs
ls -la output/
```

## Learning Path

1. **Start here:** Read [README.md](README.md)
   - Understand Pipeline, PCollection, Transforms
   - Learn ParDo, Filter, TextIO
   - See how data flows through transforms

2. **Then study:** [ADVANCED_CONCEPTS.md](ADVANCED_CONCEPTS.md)
   - Key-Value pairs (KV)
   - GroupByKey aggregation
   - Custom PTransform composition
   - Common aggregation patterns

3. **Modify the code:**
   - Change filtering criteria in StarterPipeline
   - Add new transforms (e.g., uppercase names)
   - Create custom age groupings in AdvancedETLPipeline
   - Implement different aggregations

4. **Next topics (when ready):**
   - Windowing (time-based processing)
   - Side Inputs (pass configuration)
   - Combine transforms (optimized aggregations)
   - Different Runners (Dataflow, Spark, Flink)

## Important Files to Review

| File | Purpose |
|------|---------|
| [src/main/java/com/example/StarterPipeline.java](src/main/java/com/example/StarterPipeline.java) | Basic pipeline code - start here |
| [src/main/java/com/example/AdvancedETLPipeline.java](src/main/java/com/example/AdvancedETLPipeline.java) | Advanced pipeline - aggregations |
| [input/employees.txt](input/employees.txt) | Sample data (CSV format) |
| [README.md](README.md) | Core Beam concepts explanation |
| [ADVANCED_CONCEPTS.md](ADVANCED_CONCEPTS.md) | Advanced Beam concepts |
| [pom.xml](pom.xml) | Maven dependencies (Beam 2.50.0) |

## Sample Data

The `input/employees.txt` file contains 10 employees with name, age, salary:
- 4 employees < 30 years old
- 4 employees 30-40 years old  
- 2 employees 40+ years old

Modify to test with different data!

## Troubleshooting

**Build fails:**
```bash
# Clean and rebuild
mvn clean compile
```

**Serialization error:**
- Ensure custom classes implement `Serializable`
- See Employee class in both pipelines

**File not found:**
- Run from project root directory
- Check paths: `input/employees.txt` and `output/`
- Both directories are already created

**No output file:**
- Pipeline might have failed silently
- Check error messages: `mvn exec:java ... -e`
- Verify input file exists and has correct format

## Java Version

Project uses Java 8 (specified in pom.xml). If you have issues:
```xml
<!-- In pom.xml, look for: -->
<source>1.8</source>
<target>1.8</target>
```

## Questions? 

Refer to:
- [Apache Beam Programming Guide](https://beam.apache.org/documentation/concepts/programming-model/)
- [Beam Transforms Catalog](https://beam.apache.org/documentation/transforms/java/overview/)
- Comments in the source code
