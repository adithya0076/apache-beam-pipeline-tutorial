# Apache Beam ETL Pipeline - Core Concepts Study

A simple ETL (Extract, Transform, Load) pipeline built with Apache Beam to demonstrate core data processing concepts.

## What This Pipeline Does

**Extract:** Reads employee data from `input/employees.txt` (CSV format)  
**Transform:** Parses, filters, and enriches the data  
**Load:** Writes processed results to `output/processed_employees`

## Input Data Format

```
name,age,salary
John Doe,35,5000
Jane Smith,28,4500
...
```

## Output Data Format

Employees aged 30+ with calculated annual salary and benefits tier:
```
John Doe,35,5000.00,60000.00,Standard
Robert Johnson,42,6500.00,78000.00,Standard
...
```

## Apache Beam Core Concepts Demonstrated

### 1. **Pipeline**
```java
Pipeline pipeline = Pipeline.create(
    PipelineOptionsFactory.fromArgs(args).withValidation().create());
```
The main execution engine that runs transformations on data.

### 2. **PCollection (Parallel Collection)**
An immutable distributed dataset that flows through the pipeline.
- Created by reading from files: `TextIO.read()`
- Produced by transforms: `ParDo.of()`, `Filter.by()`
- Sunk by writing: `TextIO.write()`

### 3. **Transforms**
Operations that process PCollections:

#### **ParDo - Parallel Do**
```java
.apply("Parse CSV", ParDo.of(new CSVToEmployeeDoFn()))
```
Applies a DoFn (function) to each element independently. Used for:
- Parse data (CSV → Objects)
- Enrich data (add calculated fields)
- Complex transformations

#### **Filter**
```java
.apply("Filter by Age", Filter.by(emp -> emp.age >= 30))
```
Keeps only elements matching a condition.

#### **TextIO (I/O Connector)**
```java
// Read
TextIO.read().from("input/employees.txt")

// Write
TextIO.write().to("output/processed_employees").withNumShards(1)
```
Reads from/writes to files.

### 4. **DoFn (Custom Transform Function)**
```java
static class CSVToEmployeeDoFn extends DoFn<String, Employee> {
    @ProcessElement
    public void processElement(ProcessContext c) {
        // Input: c.element() - one line of CSV
        // Output: c.output() - parsed Employee object
    }
}
```
- Generic: `DoFn<InputType, OutputType>`
- `@ProcessElement` - method called for each input element
- `ProcessContext c` - provides access to element and output

### 5. **Data Types & Serialization**
```java
static class Employee implements Serializable {
    String name;
    int age;
    double salary;
}
```
Custom classes must implement `Serializable` for Beam to:
- Send data across distributed workers
- Checkpoint intermediate results

### 6. **Execution Model**
```java
pipeline.run().waitUntilFinish();
```
- `run()` - submits the pipeline (doesn't execute immediately)
- `waitUntilFinish()` - blocks until completion
- By default uses DirectRunner (local execution)

## Running the Pipeline

### Build
```bash
mvn clean compile
```

### Run
```bash
mvn exec:java -Dexec.mainClass="com.example.StarterPipeline"
```

### Output Location
Check `output/processed_employees-00000-of-00001` for results

## Pipeline Flow Diagram

```
Input File (employees.txt)
         ↓
    Read Text Lines
         ↓
   Parse CSV → Employee objects
         ↓
   Filter (age >= 30)
         ↓
   Enrich (add benefits tier, annual salary)
         ↓
   Write Output File
```

## Key Files

- `src/main/java/com/example/StarterPipeline.java` - Main ETL pipeline
- `input/employees.txt` - Sample input data
- `output/processed_employees-*` - Output results
- `pom.xml` - Maven configuration with Apache Beam dependencies

## Additional Concepts to Explore

1. **Windowing** - Process data in time-based windows
2. **Aggregations** - GroupByKey, Combine
3. **Side Inputs** - Pass additional data to transforms
4. **Stateful Processing** - Maintain state between elements
5. **Custom Coders** - Serialize complex data types
6. **Different Runners** - Dataflow, Spark, Flink

## Dependencies

- Apache Beam SDK 2.50.0
- Java 8+
- Maven

## References

- [Apache Beam Concepts](https://beam.apache.org/documentation/concepts/programming-model/)
- [Beam Java SDK](https://beam.apache.org/documentation/sdks/java/)
- [Transforms Catalog](https://beam.apache.org/documentation/transforms/java/overview/)
