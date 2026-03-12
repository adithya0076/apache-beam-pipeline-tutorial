package com.example;

import java.io.Serializable;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Distinct;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.ParDo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Filter and Distinct Transformations in Apache Beam
 * 
 * <p>Demonstrates:
 * - Filter: Keep only elements matching a condition
 * - Distinct: Remove duplicate elements
 * - Combining filters with other transforms
 * - Custom filtering logic in DoFn
 * 
 * <p>Use case: Filter employees by criteria and remove duplicates
 */
public class FilterAndDistinctPipeline {
  private static final Logger LOG = LoggerFactory.getLogger(FilterAndDistinctPipeline.class);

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

  // FILTER 1 & 2: Filters are now done inline with lambda expressions

  // FILTER 3: Custom multi-condition filter using DoFn
  // Filters employees: age 30-40 AND salary > 5000
  static class MultiConditionFilterDoFn extends DoFn<Employee, Employee> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      Employee emp = c.element();
      if (emp.age >= 30 && emp.age <= 40 && emp.salary > 5000) {
        LOG.info("Multi-filter passed: {}", emp);
        c.output(emp);
      }
    }
  }

  // FILTER 4: With logging - track what gets filtered
  static class FilterWithLoggingDoFn extends DoFn<Employee, Employee> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      Employee emp = c.element();
      if (emp.salary >= 6000) {
        LOG.info("High earner: {} -> {}", emp.name, emp.salary);
        c.output(emp);
      } else {
        LOG.info("Filtered out: {} (salary: {})", emp.name, emp.salary);
      }
    }
  }

  // DISTINCT: Remove duplicate employees by name
  // (Even though input shouldn't have true duplicates, this demonstrates the concept)
  static class EmployeeNameExtractor extends DoFn<Employee, String> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      c.output(c.element().name);
    }
  }

  // Count filter - only keep if name length > 5 chars
  static class NameLengthFilterDoFn extends DoFn<String, String> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      String name = c.element();
      if (name.replaceAll("\\s", "").length() > 5) { // > 5 chars excluding spaces
        LOG.info("Name passed length filter: {}", name);
        c.output(name);
      }
    }
  }

  public static void main(String[] args) {
    Pipeline pipeline = Pipeline.create(
        PipelineOptionsFactory.fromArgs(args).withValidation().create());

    // Read and parse
    org.apache.beam.sdk.values.PCollection<Employee> employees = pipeline
        .apply("Read", TextIO.read().from("input/employees.txt"))
        .apply("Parse CSV", ParDo.of(new ParseCSVDoFn()));

    // EXAMPLE 1: Simple Filter - Age >= 30
    employees
        .apply("Filter 1: Age >= 30", Filter.by(emp -> emp.age >= 30))
        .apply("Log Age Filter", ParDo.of(new DoFn<Employee, Void>() {
          @ProcessElement
          public void process(ProcessContext c) {
            LOG.info("Age Filter Result: {}", c.element());
          }
        }));

    // EXAMPLE 2: Filter - High Salary (> 5000)
    employees
        .apply("Filter 2: High Salary", Filter.by(emp -> emp.salary > 5000))
        .apply("Map to String", ParDo.of(new DoFn<Employee, String>() {
          @ProcessElement
          public void process(ProcessContext c) {
            c.output(c.element().toString());
          }
        }))
        .apply("Write High Salary",
            TextIO.write().to("output/filter_high_salary").withNumShards(1));

    // EXAMPLE 3: Multi-condition Filter using DoFn
    // Age 30-40 AND Salary > 5000
    employees
        .apply("Filter 3: Multi-Condition", ParDo.of(new MultiConditionFilterDoFn()))
        .apply("Map to String 3", ParDo.of(new DoFn<Employee, String>() {
          @ProcessElement
          public void process(ProcessContext c) {
            c.output(c.element().toString());
          }
        }))
        .apply("Write Multi-Condition",
            TextIO.write().to("output/filter_multi_condition").withNumShards(1));

    // EXAMPLE 4: Filter with detailed logging
    employees
        .apply("Filter 4: Track Changes", ParDo.of(new FilterWithLoggingDoFn()))
        .apply("Map to String 4", ParDo.of(new DoFn<Employee, String>() {
          @ProcessElement
          public void process(ProcessContext c) {
            c.output(c.element().toString());
          }
        }))
        .apply("Write Filtered with logging",
            TextIO.write().to("output/filter_with_logging").withNumShards(1));

    // EXAMPLE 5: Distinct - Remove duplicates
    org.apache.beam.sdk.values.PCollection<String> employeeNames = employees
        .apply("Extract Names", ParDo.of(new EmployeeNameExtractor()));

    employeeNames
        .apply("Distinct Names", Distinct.create())
        .apply("Write Distinct Names",
            TextIO.write().to("output/distinct_employee_names").withNumShards(1));

    // EXAMPLE 6: Filter on distinct results
    employeeNames
        .apply("Filter by Name Length",
            ParDo.of(new NameLengthFilterDoFn()))
        .apply("Distinct Long Names", Distinct.create())
        .apply("Write Filtered Distinct",
            TextIO.write().to("output/filter_distinct_names").withNumShards(1));

    pipeline.run().waitUntilFinish();
    LOG.info("Filter and Distinct Pipeline completed!");
  }
}
