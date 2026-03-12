package com.example;

import java.io.Serializable;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.transforms.Top;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Count, Top, and Flatten Transformations in Apache Beam
 * 
 * <p>Demonstrates:
 * - Count: Count elements globally or per key
 * - Top: Find top N elements by custom comparator
 * - Flatten: Merge multiple PCollections into one
 * - Statistical transforms
 * 
 * <p>Use case: Count employees, find top earners, merge data streams
 */
public class AdvancedStatsTransformPipeline {
  private static final Logger LOG = LoggerFactory.getLogger(AdvancedStatsTransformPipeline.class);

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

  public static void main(String[] args) {
    Pipeline pipeline = Pipeline.create(
        PipelineOptionsFactory.fromArgs(args).withValidation().create());

    // Read and parse employees
    PCollection<Employee> employees = pipeline
        .apply("Read", TextIO.read().from("input/employees.txt"))
        .apply("Parse CSV", ParDo.of(new ParseCSVDoFn()));

    // EXAMPLE 1: Count.globally() - Total employee count
    LOG.info("=== COUNT GLOBALLY ===");
    employees
        .apply("Count All Employees", Count.globally())
        .apply("Log Count", ParDo.of(new DoFn<Long, Void>() {
          @ProcessElement
          public void process(ProcessContext c) {
            LOG.info("Total Employee Count: {}", c.element());
          }
        }));

    // EXAMPLE 2: Count.perElement() - Count by employee name
    LOG.info("=== COUNT PER ELEMENT ===");
    employees
        .apply("Extract Names",
            MapElements.via(new SimpleFunction<Employee, String>() {
              @Override
              public String apply(Employee emp) {
                return emp.name;
              }
            }))
        .apply("Count per Name", Count.perElement())
        .apply("Log Name Counts", ParDo.of(new DoFn<KV<String, Long>, Void>() {
          @ProcessElement
          public void process(ProcessContext c) {
            KV<String, Long> kv = c.element();
            LOG.info("Name: {}, Count: {}", kv.getKey(), kv.getValue());
          }
        }));

    // EXAMPLE 3: Count by age group
    LOG.info("=== COUNT BY AGE GROUP ===");
    employees
        .apply("Extract Age Group",
            MapElements.via(new SimpleFunction<Employee, String>() {
              @Override
              public String apply(Employee emp) {
                return emp.age < 30 ? "YOUNG" : (emp.age < 40 ? "MID" : "SENIOR");
              }
            }))
        .apply("Count Age Groups", Count.perElement())
        .apply("Log Age Group Counts", ParDo.of(new DoFn<KV<String, Long>, String>() {
          @ProcessElement
          public void process(ProcessContext c) {
            KV<String, Long> kv = c.element();
            String result = String.format("%s: %d employees", kv.getKey(), kv.getValue());
            LOG.info("Age Group Count: {}", result);
            c.output(result);
          }
        }))
        .apply("Write Age Group Counts",
            TextIO.write().to("output/count_by_age_group").withNumShards(1));

    // EXAMPLE 4: Top.of() - Top 3 earners globally
    LOG.info("=== TOP N ELEMENTS ===");
    employees
        .apply("Top 3 Salaries",
            Top.of(3, (Employee e1, Employee e2) -> {
              // Sort by salary descending
              return Double.compare(e2.salary, e1.salary);
            }))
        .apply("Flatten Top Results",
            ParDo.of(new DoFn<java.util.List<Employee>, String>() {
              @ProcessElement
              public void process(ProcessContext c) {
                for (Employee emp : c.element()) {
                  String result = String.format("TOP EARNER: %s - %.2f", emp.name, emp.salary);
                  LOG.info("Top Result: {}", result);
                  c.output(result);
                }
              }
            }))
        .apply("Write Top Earners",
            TextIO.write().to("output/top_earners").withNumShards(1));

    // EXAMPLE 5: Top per key - Top earner per age group
    LOG.info("=== TOP PER KEY ===");
    employees
        .apply("Extract Age Group KV",
            MapElements.via(new SimpleFunction<Employee, KV<String, Employee>>() {
              @Override
              public KV<String, Employee> apply(Employee emp) {
                String ageGroup = emp.age < 30 ? "YOUNG" : (emp.age < 40 ? "MID" : "SENIOR");
                return KV.of(ageGroup, emp);
              }
            }))
        .apply("Top 2 per Age Group",
            Top.perKey(2, (Employee e1, Employee e2) -> {
              return Double.compare(e2.salary, e1.salary);
            }))
        .apply("Log Top Per Key", ParDo.of(new DoFn<KV<String, java.util.List<Employee>>, String>() {
          @ProcessElement
          public void process(ProcessContext c) {
            KV<String, java.util.List<Employee>> kv = c.element();
            StringBuilder sb = new StringBuilder();
            sb.append(String.format("Top earners in %s: ", kv.getKey()));
            for (Employee emp : kv.getValue()) {
              sb.append(String.format("%s(%.2f) ", emp.name, emp.salary));
            }
            String result = sb.toString();
            LOG.info("Top Per Key: {}", result);
            c.output(result);
          }
        }))
        .apply("Write Top Per Key",
            TextIO.write().to("output/top_per_age_group").withNumShards(1));

    // EXAMPLE 6: Flatten - Merge multiple PCollections
    LOG.info("=== FLATTEN MULTIPLE PCOLLECTIONS ===");

    // Create multiple filtered PCollections
    PCollection<Employee> youngEmployees = employees
        .apply("Filter Young",
            ParDo.of(new DoFn<Employee, Employee>() {
              @ProcessElement
              public void process(ProcessContext c) {
                if (c.element().age < 30) {
                  c.output(c.element());
                }
              }
            }));

    PCollection<Employee> midCareerEmployees = employees
        .apply("Filter Mid-Career",
            ParDo.of(new DoFn<Employee, Employee>() {
              @ProcessElement
              public void process(ProcessContext c) {
                if (c.element().age >= 30 && c.element().age < 40) {
                  c.output(c.element());
                }
              }
            }));

    PCollection<Employee> seniorEmployees = employees
        .apply("Filter Senior",
            ParDo.of(new DoFn<Employee, Employee>() {
              @ProcessElement
              public void process(ProcessContext c) {
                if (c.element().age >= 40) {
                  c.output(c.element());
                }
              }
            }));

    // Flatten all back together
    PCollectionList<Employee> employeeCollections = PCollectionList
        .of(youngEmployees)
        .and(midCareerEmployees)
        .and(seniorEmployees);

    employeeCollections
        .apply("Flatten All Groups", Flatten.pCollections())
        .apply("Count Flattened", Count.globally())
        .apply("Log Flattened Count", ParDo.of(new DoFn<Long, Void>() {
          @ProcessElement
          public void process(ProcessContext c) {
            LOG.info("Total after Flatten: {}", c.element());
          }
        }));

    // Flatten with labels for tracking
    LOG.info("=== FLATTEN WITH SOURCE TRACKING ===");
    PCollection<String> youngLabeled = youngEmployees
        .apply("Label Young",
            MapElements.via(new SimpleFunction<Employee, String>() {
              @Override
              public String apply(Employee emp) {
                return "YOUNG:" + emp.name;
              }
            }));

    PCollection<String> midLabeled = midCareerEmployees
        .apply("Label Mid",
            MapElements.via(new SimpleFunction<Employee, String>() {
              @Override
              public String apply(Employee emp) {
                return "MID:" + emp.name;
              }
            }));

    PCollection<String> seniorLabeled = seniorEmployees
        .apply("Label Senior",
            MapElements.via(new SimpleFunction<Employee, String>() {
              @Override
              public String apply(Employee emp) {
                return "SENIOR:" + emp.name;
              }
            }));

    PCollectionList.of(youngLabeled)
        .and(midLabeled)
        .and(seniorLabeled)
        .apply("Flatten Labeled",
            Flatten.pCollections())
        .apply("Write Flattened Labeled",
            TextIO.write().to("output/flatten_labeled_employees").withNumShards(1));

    pipeline.run().waitUntilFinish();
    LOG.info("Advanced Stats Pipeline completed!");
  }
}
