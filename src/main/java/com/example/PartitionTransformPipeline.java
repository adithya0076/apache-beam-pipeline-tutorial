package com.example;

import java.io.Serializable;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Partition;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Partition Transformation in Apache Beam
 * 
 * <p>Demonstrates:
 * - Partition: Split one PCollection into N partitions based on logic
 * - Processing different partitions independently
 * - Combining results from multiple partitions
 * 
 * <p>Use case: Split employees into salary brackets and process separately
 */
public class PartitionTransformPipeline {
  private static final Logger LOG = LoggerFactory.getLogger(PartitionTransformPipeline.class);

  static class Employee implements Serializable {
    String name;
    int age;
    double salary;

    public Employee(String name, int age, double salary) {
      this.name = name;
      this.age = age;
      this.salary = salary;
    }

    @Override
    public String toString() {
      return String.format("%s,%d,%.2f", name, age, salary);
    }
  }

  // Parse CSV
  static class ParseCSVDoFn extends DoFn<String, Employee> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      String line = c.element();
      if (line.isEmpty() || line.startsWith("name")) return;

      try {
        String[] parts = line.split(",");
        if (parts.length == 3) {
          c.output(new Employee(
              parts[0].trim(),
              Integer.parseInt(parts[1].trim()),
              Double.parseDouble(parts[2].trim())
          ));
        }
      } catch (NumberFormatException e) {
        LOG.warn("Parse error: {}", line);
      }
    }
  }

  // PARTITION STRATEGY 1: Partition by salary bracket
  // 3 partitions: Junior (<5000), Mid (5000-7000), Senior (>7000)
  static class SalaryBracketPartitioner implements Partition.PartitionFn<Employee> {
    @Override
    public int partitionFor(Employee emp, int numPartitions) {
      if (emp.salary < 5000) {
        return 0; // Junior
      } else if (emp.salary <= 7000) {
        return 1; // Mid
      } else {
        return 2; // Senior
      }
    }
  }

  // PARTITION STRATEGY 2: Partition by age group
  // 3 partitions: Young (<30), Mid (30-40), Senior (40+)
  static class AgeGroupPartitioner implements Partition.PartitionFn<Employee> {
    @Override
    public int partitionFor(Employee emp, int numPartitions) {
      if (emp.age < 30) {
        return 0; // Young
      } else if (emp.age <= 40) {
        return 1; // Mid-career
      } else {
        return 2; // Senior
      }
    }
  }

  // PARTITION STRATEGY 3: Round-robin partition by name hash
  // Distributes employees evenly across partitions
  static class RoundRobinPartitioner implements Partition.PartitionFn<Employee> {
    @Override
    public int partitionFor(Employee emp, int numPartitions) {
      int hashCode = emp.name.hashCode();
      return Math.abs(hashCode) % numPartitions;
    }
  }

  // Process each salary partition
  static class ProcessSalaryPartitionDoFn extends DoFn<Employee, String> {
    private final String bracket;

    public ProcessSalaryPartitionDoFn(String bracket) {
      this.bracket = bracket;
    }

    @ProcessElement
    public void pbracketrocessElement(ProcessContext c) {
      Employee emp = c.element();
      String result = String.format("%s [%s]: %s - %.2f",
          bracket, emp.name, emp.age, emp.salary);
      LOG.info("Salary Bracket: {}", result);
      c.output(result);
    }
  }

  // Process each age partition
  static class ProcessAgePartitionDoFn extends DoFn<Employee, String> {
    private final String ageGroup;

    public ProcessAgePartitionDoFn(String ageGroup) {
      this.ageGroup = ageGroup;
    }

    @ProcessElement
    public void processElement(ProcessContext c) {
      Employee emp = c.element();
      String result = String.format("%s [%s]: %s - %.2f",
          ageGroup, emp.name, emp.age, emp.salary);
      LOG.info("Age Group: {}", result);
      c.output(result);
    }
  }

  public static void main(String[] args) {
    Pipeline pipeline = Pipeline.create(
        PipelineOptionsFactory.fromArgs(args).withValidation().create());

    // Read and parse
    PCollection<Employee> employees = pipeline
        .apply("Read", TextIO.read().from("input/employees.txt"))
        .apply("Parse CSV", ParDo.of(new ParseCSVDoFn()));

    // EXAMPLE 1: Partition by Salary Bracket (3 partitions)
    LOG.info("=== PARTITION BY SALARY BRACKET ===");
    PCollectionList<Employee> salaryPartitions = employees
        .apply("Partition by Salary", Partition.of(3, new SalaryBracketPartitioner()));

    // Process Junior bracket
    salaryPartitions.get(0)
        .apply("Process Junior Salary",
            ParDo.of(new ProcessSalaryPartitionDoFn("JUNIOR (<5000)")))
        .apply("Write Junior",
            TextIO.write().to("output/partition_salary_junior").withNumShards(1));

    // Process Mid bracket
    salaryPartitions.get(1)
        .apply("Process Mid Salary",
            ParDo.of(new ProcessSalaryPartitionDoFn("MID (5000-7000)")))
        .apply("Write Mid",
            TextIO.write().to("output/partition_salary_mid").withNumShards(1));

    // Process Senior bracket
    salaryPartitions.get(2)
        .apply("Process Senior Salary",
            ParDo.of(new ProcessSalaryPartitionDoFn("SENIOR (>7000)")))
        .apply("Write Senior",
            TextIO.write().to("output/partition_salary_senior").withNumShards(1));

    // EXAMPLE 2: Partition by Age Group (3 partitions)
    LOG.info("=== PARTITION BY AGE GROUP ===");
    PCollectionList<Employee> agePartitions = employees
        .apply("Partition by Age", Partition.of(3, new AgeGroupPartitioner()));

    // Process Young employees
    agePartitions.get(0)
        .apply("Process Young",
            ParDo.of(new ProcessAgePartitionDoFn("YOUNG (<30)")))
        .apply("Write Young",
            TextIO.write().to("output/partition_age_young").withNumShards(1));

    // Process Mid-career employees
    agePartitions.get(1)
        .apply("Process Mid-Career",
            ParDo.of(new ProcessAgePartitionDoFn("MID-CAREER (30-40)")))
        .apply("Write Mid-Career",
            TextIO.write().to("output/partition_age_midcareer").withNumShards(1));

    // Process Senior employees
    agePartitions.get(2)
        .apply("Process Senior",
            ParDo.of(new ProcessAgePartitionDoFn("SENIOR (40+)")))
        .apply("Write Senior",
            TextIO.write().to("output/partition_age_senior").withNumShards(1));

    // EXAMPLE 3: Round-robin distribution (useful for load balancing)
    LOG.info("=== ROUND-ROBIN PARTITION ===");
    PCollectionList<Employee> roundRobinPartitions = employees
        .apply("Partition Round-Robin", Partition.of(4, new RoundRobinPartitioner()));

    for (int i = 0; i < 4; i++) {
      final int partitionIndex = i;
      roundRobinPartitions.get(i)
          .apply("Format Partition " + i,
              ParDo.of(new DoFn<Employee, String>() {
                @ProcessElement
                public void process(ProcessContext c) {
                  Employee emp = c.element();
                  c.output(String.format("PARTITION_%d:%s", partitionIndex, emp));
                }
              }))
          .apply("Write Partition " + i,
              TextIO.write().to("output/partition_rr_" + i).withNumShards(1));
    }

    pipeline.run().waitUntilFinish();
    LOG.info("Partition Transform Pipeline completed!");
  }
}
