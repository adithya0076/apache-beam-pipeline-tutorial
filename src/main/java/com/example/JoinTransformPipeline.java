package com.example;

import java.io.Serializable;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Join Transformations in Apache Beam
 * 
 * <p>Demonstrates:
 * - GroupByKey as basis for joins
 * - Combining data from multiple sources by key
 * - Relational join patterns
 * 
 * <p>Use case: Join employee data with department statistics
 */
public class JoinTransformPipeline {
  private static final Logger LOG = LoggerFactory.getLogger(JoinTransformPipeline.class);

  static class Employee implements Serializable {
    String name;
    int age;
    double salary;
    String department;

    public Employee(String name, int age, double salary, String department) {
      this.name = name;
      this.age = age;
      this.salary = salary;
      this.department = department;
    }
  }

  // Parse employee CSV and assign department
  static class ParseEmployeeCSVDoFn extends DoFn<String, Employee> {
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
          String dept;
          if (salary < 5000) {
            dept = "Operations";
          } else if (salary < 6500) {
            dept = "Engineering";
          } else {
            dept = "Management";
          }
          c.output(new Employee(name, age, salary, dept));
        }
      } catch (NumberFormatException e) {
        LOG.warn("Parse error: {}", line);
      }
    }
  }

  public static void main(String[] args) {
    Pipeline pipeline = Pipeline.create(
        PipelineOptionsFactory.fromArgs(args).withValidation().create());

    // Parse employees
    PCollection<Employee> employees = pipeline
        .apply("Read", TextIO.read().from("input/employees.txt"))
        .apply("Parse CSV", ParDo.of(new ParseEmployeeCSVDoFn()));

    // EXAMPLE 1: Join-like operation using GroupByKey
    // Group employees by department to calculate per-department statistics
    LOG.info("=== JOIN: EMPLOYEES BY DEPARTMENT ===");

    employees
        .apply("Extract Dept-Employee",
            MapElements.via(new SimpleFunction<Employee, KV<String, String>>() {
              @Override
              public KV<String, String> apply(Employee emp) {
                return KV.of(
                    emp.department,
                    String.format("%s:%d:%.2f", emp.name, emp.age, emp.salary)
                );
              }
            }))
        .apply("Group by Department", GroupByKey.create())
        .apply("Join With Dept Stats",
            ParDo.of(new DoFn<KV<String, Iterable<String>>, String>() {
              @ProcessElement
              public void process(ProcessContext c) {
                KV<String, Iterable<String>> element = c.element();
                String department = element.getKey();
                Iterable<String> employeeData = element.getValue();

                // Calculate aggregates
                double totalSalary = 0;
                int count = 0;
                StringBuilder names = new StringBuilder();

                for (String empStr : employeeData) {
                  String[] parts = empStr.split(":");
                  double salary = Double.parseDouble(parts[2]);
                  totalSalary += salary;
                  count += 1;
                  names.append(parts[0]).append(",");
                }

                double avgSalary = totalSalary / count;
                String joinedResult = String.format(
                    "DEPT:%s|Employees:[%s]|Count:%d|Total:%.2f|Avg:%.2f",
                    department,
                    names.toString().replaceAll(",$", ""),
                    count,
                    totalSalary,
                    avgSalary
                );
                LOG.info("Join Result: {}", joinedResult);
                c.output(joinedResult);
              }
            }))
        .apply("Write Join Results",
            TextIO.write().to("output/join_employees_by_dept").withNumShards(1));

    // EXAMPLE 2: Join employees with derived age group info
    LOG.info("=== JOIN: ENRICH WITH AGE GROUP ===");

    employees
        .apply("Extract Name-Salary",
            MapElements.via(new SimpleFunction<Employee, KV<String, double[]>>() {
              @Override
              public KV<String, double[]> apply(Employee emp) {
                return KV.of(emp.name, new double[]{emp.salary, emp.age});
              }
            }))
        .apply("Format with Age Group",
            ParDo.of(new DoFn<KV<String, double[]>, String>() {
              @ProcessElement
              public void process(ProcessContext c) {
                KV<String, double[]> kv = c.element();
                double salary = kv.getValue()[0];
                int age = (int) kv.getValue()[1];
                String ageGroup = age < 30 ? "<30" : (age < 40 ? "30-40" : "40+");
                String result = String.format("%s|Salary:%.2f|AgeGroup:%s", kv.getKey(), salary, ageGroup);
                LOG.info("Enriched: {}", result);
                c.output(result);
              }
            }))
        .apply("Write Enriched",
            TextIO.write().to("output/join_enriched_age_salary").withNumShards(1));

    // EXAMPLE 3: Department-level join aggregation
    LOG.info("=== AGGREGATION JOIN: DEPT STATISTICS ===");

    employees
        .apply("Extract Dept-Count",
            MapElements.via(new SimpleFunction<Employee, KV<String, Integer>>() {
              @Override
              public KV<String, Integer> apply(Employee emp) {
                return KV.of(emp.department, 1);
              }
            }))
        .apply("Count per Dept", GroupByKey.create())
        .apply("Calculate Dept Stats",
            ParDo.of(new DoFn<KV<String, Iterable<Integer>>, String>() {
              @ProcessElement
              public void process(ProcessContext c) {
                KV<String, Iterable<Integer>> kv = c.element();
                int count = 0;
                for (Integer i : kv.getValue()) {
                  count += i;
                }
                String result = String.format("DEPT:%s|EMPLOYEE_COUNT:%d", kv.getKey(), count);
                LOG.info("Aggregation: {}", result);
                c.output(result);
              }
            }))
        .apply("Write Dept Counts",
            TextIO.write().to("output/join_dept_counts").withNumShards(1));

    pipeline.run().waitUntilFinish();
    LOG.info("Join Transform Pipeline completed!");
  }
}
