package com.example;

import java.io.Serializable;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Advanced ETL Pipeline demonstrating more Beam concepts:
 * - Key-Value transformations
 * - GroupByKey aggregation
 * - Custom PTransform composition
 * 
 * <p>Computes statistics: salary aggregates by age group
 */
public class AdvancedETLPipeline {
  private static final Logger LOG = LoggerFactory.getLogger(AdvancedETLPipeline.class);

  static class Employee implements Serializable {
    String name;
    int age;
    double salary;

    public Employee(String name, int age, double salary) {
      this.name = name;
      this.age = age;
      this.salary = salary;
    }
  }

  static class AgeGroupSalaryStats implements Serializable {
    String ageGroup;
    double totalSalary;
    int count;
    double avgSalary;

    public AgeGroupSalaryStats(String ageGroup, double totalSalary, int count) {
      this.ageGroup = ageGroup;
      this.totalSalary = totalSalary;
      this.count = count;
      this.avgSalary = totalSalary / count;
    }

    @Override
    public String toString() {
      return String.format("%s,%.2f,%d,%.2f", ageGroup, totalSalary, count, avgSalary);
    }
  }

  // Parse CSV line to Employee
  static class ParseEmployeeDoFn extends DoFn<String, Employee> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      String line = c.element();
      if (line.isEmpty() || line.startsWith("name")) return;

      try {
        String[] parts = line.split(",");
        if (parts.length == 3) {
          String name = parts[0].trim();
          int age = Integer.parseInt(parts[1].trim());
          double salary = Double.parseDouble(parts[2].trim());
          c.output(new Employee(name, age, salary));
        }
      } catch (NumberFormatException e) {
        LOG.warn("Failed to parse: {}", line);
      }
    }
  }

  // Convert Employee to KV<String, Double> (key=ageGroup, value=salary)
  static class ExtractAgeGroupSalaryDoFn extends DoFn<Employee, KV<String, Double>> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      Employee emp = c.element();
      String ageGroup = emp.age < 30 ? "<30" : (emp.age < 40 ? "30-40" : "40+");
      c.output(KV.of(ageGroup, emp.salary));
    }
  }

  // Custom PTransform: Aggregate salaries by age group
  static class AggregateByAgeGroupTransform
      extends PTransform<PCollection<KV<String, Double>>, PCollection<String>> {

    @Override
    public PCollection<String> expand(PCollection<KV<String, Double>> input) {
      return input
          .apply("Group by Age Group", GroupByKey.create())
          .apply("Calculate Stats",
              ParDo.of(new DoFn<KV<String, Iterable<Double>>, String>() {
                @ProcessElement
                public void processElement(ProcessContext c) {
                  KV<String, Iterable<Double>> element = c.element();
                  String ageGroup = element.getKey();
                  Iterable<Double> salaries = element.getValue();

                  double total = 0;
                  int count = 0;
                  for (Double salary : salaries) {
                    total += salary;
                    count++;
                  }

                  AgeGroupSalaryStats stats = new AgeGroupSalaryStats(ageGroup, total, count);
                  LOG.info("Age Group Stats: {}", stats);
                  c.output(stats.toString());
                }
              }));
    }
  }

  public static void main(String[] args) {
    Pipeline pipeline = Pipeline.create(
        PipelineOptionsFactory.fromArgs(args).withValidation().create());

    pipeline
        .apply("Read Employees", TextIO.read().from("input/employees.txt"))
        .apply("Parse CSV", ParDo.of(new ParseEmployeeDoFn()))
        .apply("Extract Age Group & Salary",
            ParDo.of(new ExtractAgeGroupSalaryDoFn()))
        .apply("Aggregate by Age Group", new AggregateByAgeGroupTransform())
        .apply("Write Stats",
            TextIO.write().to("output/salary_stats").withNumShards(1));

    pipeline.run().waitUntilFinish();
    LOG.info("Advanced ETL Pipeline completed!");
  }
}
