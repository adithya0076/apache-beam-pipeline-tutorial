package com.example;

import java.io.Serializable;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Map and FlatMap Transformations in Apache Beam
 * 
 * <p>Demonstrates:
 * - MapElements: Simple 1-to-1 transformations
 * - ParDo with map-like logic: Custom 1-to-1 transformations
 * - FlatMap logic via ParDo: 1-to-many transformations
 * 
 * <p>Use case: Transform employee data - uppercase names, parse fields,
 * and expand data into multiple records
 */
public class MapTransformPipeline {
  private static final Logger LOG = LoggerFactory.getLogger(MapTransformPipeline.class);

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

  // TRANSFORMATION 1: MapElements - Simple 1-to-1 string transformation
  // Converts CSV line to uppercase
  static class UppercaseTransform extends SimpleFunction<String, String> {
    @Override
    public String apply(String input) {
      return input.toUpperCase();
    }
  }

  // TRANSFORMATION 2: ParDo mapping - 1-to-1 transformation
  // Parse CSV to Employee object
  static class ParseCSVToEmployeeDoFn extends DoFn<String, Employee> {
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

  // TRANSFORMATION 3: Map to Key-Value (name -> salary mapping)
  static class ToSalaryStringDoFn extends DoFn<Employee, String> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      Employee emp = c.element();
      String formatted = String.format(
          "%s earns %.2f monthly (%.2f annually)",
          emp.name, emp.salary, emp.salary * 12
      );
      LOG.info("Mapped: {}", formatted);
      c.output(formatted);
    }
  }

  // TRANSFORMATION 4: FlatMap - 1-to-many transformation
  // Expands employee into multiple records: name, age info, and salary info
  static class ExpandEmployeeDataDoFn extends DoFn<Employee, String> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      Employee emp = c.element();

      // Output 1: Basic employee info
      c.output("EMPLOYEE:" + emp.name);

      // Output 2: Age category
      String ageCategory = emp.age < 30 ? "YOUNG" : (emp.age < 40 ? "MID_CAREER" : "SENIOR");
      c.output("AGE_CAT:" + ageCategory);

      // Output 3: Salary bracket
      String salaryBracket = emp.salary < 5000 ? "JUNIOR_SALARY"
          : (emp.salary < 7000 ? "MID_SALARY" : "SENIOR_SALARY");
      c.output("SALARY_BRACKET:" + salaryBracket);

      // Output 4: Benefits per level
      String benefits = emp.salary < 5000 ? "BENEFITS:Basic" : "BENEFITS:Premium";
      c.output(benefits);
    }
  }

  // TRANSFORMATION 5: Chain multiple maps
  // Uppercase name + calculate tax
  static class EnrichedSalaryDoFn extends DoFn<Employee, String> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      Employee emp = c.element();
      double taxRate = emp.age < 30 ? 0.15 : 0.20;
      double afterTax = emp.salary * (1 - taxRate);

      String result = String.format(
          "%s|Age:%d|Gross:%.2f|Tax:%.1f%%|AfterTax:%.2f",
          emp.name.toUpperCase(), emp.age, emp.salary, taxRate * 100, afterTax
      );

      LOG.info("Enriched: {}", result);
      c.output(result);
    }
  }

  public static void main(String[] args) {
    Pipeline pipeline = Pipeline.create(
        PipelineOptionsFactory.fromArgs(args).withValidation().create());

    // Step 0: Read input
    PCollection<String> lines = pipeline
        .apply("Read", TextIO.read().from("input/employees.txt"));

    // EXAMPLE 1: MapElements - Simple uppercase transformation
    lines
        .apply("Transform 1: Uppercase", MapElements.via(new UppercaseTransform()))
        .apply("Log Uppercase", ParDo.of(new DoFn<String, String>() {
          @ProcessElement
          public void process(ProcessContext c) {
            LOG.debug("Uppercase: {}", c.element());
          }
        }));

    // EXAMPLE 2: ParDo mapping - Parse CSV to objects
    PCollection<Employee> employees = lines
        .apply("Transform 2: Parse CSV", ParDo.of(new ParseCSVToEmployeeDoFn()));

    // EXAMPLE 3: Map Employee -> Salary String
    employees
        .apply("Transform 3: Map to Salary Info", ParDo.of(new ToSalaryStringDoFn()));

    // EXAMPLE 4: FlatMap - Expand employee to multiple records
    employees
        .apply("Transform 4: FlatMap/Expand", ParDo.of(new ExpandEmployeeDataDoFn()))
        .apply("Write Expanded Data",
            TextIO.write().to("output/map_expanded_data").withNumShards(1));

    // EXAMPLE 5: Chained Maps - Multiple transformations
    employees
        .apply("Transform 5: Enriched Salary", ParDo.of(new EnrichedSalaryDoFn()))
        .apply("Write Enriched",
            TextIO.write().to("output/map_enriched_salary").withNumShards(1));

    pipeline.run().waitUntilFinish();
    LOG.info("Map Transform Pipeline completed!");
  }
}
