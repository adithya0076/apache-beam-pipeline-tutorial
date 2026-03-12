package com.example;

import java.io.Serializable;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Combine;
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
 * Combine Transformations in Apache Beam
 * 
 * <p>Demonstrates:
 * - Combine.globally(): Combine all elements into single value
 * - Combine.perKey(): Combine elements with same key
 * - Custom CombineFn for complex aggregations
 * - Reduce operations
 * 
 * <p>Use case: Aggregate employee salary data by department and globally
 */
public class CombineTransformPipeline {
  private static final Logger LOG = LoggerFactory.getLogger(CombineTransformPipeline.class);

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

    @Override
    public String toString() {
      return String.format("%s,%d,%.2f,%s", name, age, salary, department);
    }
  }

  // Parse CSV and add department based on salary
  static class ParseEnrichedCSVDoFn extends DoFn<String, Employee> {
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
          
          // Assign department based on salary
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

  // COMBINE 1: Custom CombineFn for sum aggregation
  static class SumSalaryCombineFn extends Combine.CombineFn<Double, SumSalaryCombineFn.Accumulator, Double> {
    static class Accumulator implements Serializable {
      double sum = 0;
    }

    @Override
    public Accumulator createAccumulator() {
      return new Accumulator();
    }

    @Override
    public Accumulator addInput(Accumulator accumulator, Double input) {
      accumulator.sum += input;
      return accumulator;
    }

    @Override
    public Accumulator mergeAccumulators(Iterable<Accumulator> accumulators) {
      Accumulator merged = createAccumulator();
      for (Accumulator acc : accumulators) {
        merged.sum += acc.sum;
      }
      return merged;
    }

    @Override
    public Double extractOutput(Accumulator accumulator) {
      return accumulator.sum;
    }
  }

  // COMBINE 2: Custom CombineFn for average calculation
  static class  AverageSalaryCombineFn
      extends Combine.CombineFn<Double, AverageSalaryCombineFn.AverageAccumulator, Double> {
    
    static class AverageAccumulator implements Serializable {
      double sum = 0;
      int count = 0;
    }

    @Override
    public AverageAccumulator createAccumulator() {
      return new AverageAccumulator();
    }

    @Override
    public AverageAccumulator addInput(AverageAccumulator accumulator, Double input) {
      accumulator.sum += input;
      accumulator.count++;
      return accumulator;
    }

    @Override
    public AverageAccumulator mergeAccumulators(Iterable<AverageAccumulator> accumulators) {
      AverageAccumulator merged = createAccumulator();
      for (AverageAccumulator acc : accumulators) {
        merged.sum += acc.sum;
        merged.count += acc.count;
      }
      return merged;
    }

    @Override
    public Double extractOutput(AverageAccumulator accumulator) {
      return accumulator.count == 0 ? 0 : accumulator.sum / accumulator.count;
    }
  }

  // COMBINE 3: Custom CombineFn for min/max
  static class MinMaxCombineFn extends Combine.CombineFn<Double, MinMaxCombineFn.MinMaxAccumulator, String> {
    static class MinMaxAccumulator implements Serializable {
      double min = Double.MAX_VALUE;
      double max = Double.MIN_VALUE;
    }

    @Override
    public MinMaxAccumulator createAccumulator() {
      return new MinMaxAccumulator();
    }

    @Override
    public MinMaxAccumulator addInput(MinMaxAccumulator accumulator, Double input) {
      accumulator.min = Math.min(accumulator.min, input);
      accumulator.max = Math.max(accumulator.max, input);
      return accumulator;
    }

    @Override
    public MinMaxAccumulator mergeAccumulators(Iterable<MinMaxAccumulator> accumulators) {
      MinMaxAccumulator merged = createAccumulator();
      for (MinMaxAccumulator acc : accumulators) {
        merged.min = Math.min(merged.min, acc.min);
        merged.max = Math.max(merged.max, acc.max);
      }
      return merged;
    }

    @Override
    public String extractOutput(MinMaxAccumulator accumulator) {
      return String.format("Min:%.2f,Max:%.2f", accumulator.min, accumulator.max);
    }
  }

  public static void main(String[] args) {
    Pipeline pipeline = Pipeline.create(
        PipelineOptionsFactory.fromArgs(args).withValidation().create());

    // Read and parse with enriched data
    PCollection<Employee> employees = pipeline
        .apply("Read", TextIO.read().from("input/employees.txt"))
        .apply("Parse Enriched", ParDo.of(new ParseEnrichedCSVDoFn()));

    // EXAMPLE 1: Combine.globally() - Sum all salaries
    LOG.info("=== COMBINE GLOBALLY: SUM ===");
    employees
        .apply("Extract Salaries 1",
            MapElements.via(new SimpleFunction<Employee, Double>() {
              @Override
              public Double apply(Employee emp) {
                return emp.salary;
              }
            }))
        .apply("Sum All Salaries",
            Combine.globally(new SumSalaryCombineFn()))
        .apply("Log Global Sum", ParDo.of(new DoFn<Double, Void>() {
          @ProcessElement
          public void process(ProcessContext c) {
            LOG.info("Total Salary (All Employees): {}", c.element());
          }
        }));

    // EXAMPLE 2: Combine.globally() - Average salary
    LOG.info("=== COMBINE GLOBALLY: AVERAGE ===");
    employees
        .apply("Extract Salaries 2",
            MapElements.via(new SimpleFunction<Employee, Double>() {
              @Override
              public Double apply(Employee emp) {
                return emp.salary;
              }
            }))
        .apply("Average Salary",
            Combine.globally(new AverageSalaryCombineFn()))
        .apply("Log Global Average", ParDo.of(new DoFn<Double, Void>() {
          @ProcessElement
          public void process(ProcessContext c) {
            LOG.info("Average Salary (All Employees): {}", c.element());
          }
        }));

    // EXAMPLE 3: Combine.globally() - Min/Max
    LOG.info("=== COMBINE GLOBALLY: MIN/MAX ===");
    employees
        .apply("Extract Salaries 3",
            MapElements.via(new SimpleFunction<Employee, Double>() {
              @Override
              public Double apply(Employee emp) {
                return emp.salary;
              }
            }))
        .apply("Min-Max Salary",
            Combine.globally(new MinMaxCombineFn()))
        .apply("Log Min-Max", ParDo.of(new DoFn<String, Void>() {
          @ProcessElement
          public void process(ProcessContext c) {
            LOG.info("Min-Max Salary: {}", c.element());
          }
        }));

    // EXAMPLE 4: Combine.perKey() - Sum salary per department
    LOG.info("=== COMBINE PER KEY: SUM BY DEPARTMENT ===");
    employees
        .apply("Extract Dept-Salary",
            ParDo.of(new DoFn<Employee, KV<String, Double>>() {
              @ProcessElement
              public void process(ProcessContext c) {
                Employee emp = c.element();
                c.output(KV.of(emp.department, emp.salary));
              }
            }))
        .apply("Sum by Department",
            Combine.perKey(new SumSalaryCombineFn()))
        .apply("Format Dept Sum", ParDo.of(new DoFn<KV<String, Double>, String>() {
          @ProcessElement
          public void process(ProcessContext c) {
            KV<String, Double> kv = c.element();
            String result = String.format("%s:%.2f", kv.getKey(), kv.getValue());
            LOG.info("Department Sum: {}", result);
            c.output(result);
          }
        }))
        .apply("Write Dept Sum",
            TextIO.write().to("output/combine_sum_per_department").withNumShards(1));

    // EXAMPLE 5: Combine.perKey() - Average salary per department
    LOG.info("=== COMBINE PER KEY: AVERAGE BY DEPARTMENT ===");
    employees
        .apply("Extract Dept-Salary 2",
            ParDo.of(new DoFn<Employee, KV<String, Double>>() {
              @ProcessElement
              public void process(ProcessContext c) {
                Employee emp = c.element();
                c.output(KV.of(emp.department, emp.salary));
              }
            }))
        .apply("Average by Department",
            Combine.perKey(new AverageSalaryCombineFn()))
        .apply("Log Dept Avg", ParDo.of(new DoFn<KV<String, Double>, String>() {
          @ProcessElement
          public void process(ProcessContext c) {
            KV<String, Double> kv = c.element();
            String result = String.format("%s:%.2f", kv.getKey(), kv.getValue());
            LOG.info("Avg by Department: {}", result);
            c.output(result);
          }
        }))
        .apply("Write Dept Avg",
            TextIO.write().to("output/combine_avg_per_department").withNumShards(1));

    // EXAMPLE 6: GroupByKey + ParDo for more complex aggregation
    LOG.info("=== GROUP + CUSTOM AGGREGATION ===");
    employees
        .apply("Extract Dept-Salary 3",
            ParDo.of(new DoFn<Employee, KV<String, Double>>() {
              @ProcessElement
              public void process(ProcessContext c) {
                Employee emp = c.element();
                c.output(KV.of(emp.department, emp.salary));
              }
            }))
        .apply("Group by Department", GroupByKey.create())
        .apply("Calculate Stats",
            ParDo.of(new DoFn<KV<String, Iterable<Double>>, String>() {
              @ProcessElement
              public void process(ProcessContext c) {
                KV<String, Iterable<Double>> kv = c.element();
                double sum = 0;
                double count = 0;
                for (Double salary : kv.getValue()) {
                  sum += salary;
                  count++;
                }
                String result = String.format(
                    "%s:Sum:%.2f,Count:%.0f,Avg:%.2f",
                    kv.getKey(), sum, count, sum / count
                );
                LOG.info("Dept Stats: {}", result);
                c.output(result);
              }
            }))
        .apply("Write Complex Stats",
            TextIO.write().to("output/combine_complex_stats").withNumShards(1));

    pipeline.run().waitUntilFinish();
    LOG.info("Combine Transform Pipeline completed!");
  }
}
