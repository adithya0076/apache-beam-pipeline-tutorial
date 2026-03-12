/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.example;

import java.io.Serializable;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.ParDo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Simple ETL Pipeline to demonstrate Apache Beam core concepts.
 * 
 * <p>This pipeline demonstrates:
 * - READ: Extract data from input text file
 * - TRANSFORM: Parse CSV data, filter, and enrich
 * - WRITE: Store processed data to output file
 * 
 * <p>Input format: name,age,salary (comma-separated values)
 * <p>Output: Records with age >= 30 and calculated annual salary info
 */
public class StarterPipeline {
  private static final Logger LOG = LoggerFactory.getLogger(StarterPipeline.class);

  // POJO to represent Employee data (must be Serializable for Beam)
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

  // Custom DoFn for parsing CSV to Employee objects
  static class CSVToEmployeeDoFn extends DoFn<String, Employee> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      String line = c.element();
      
      // Skip empty lines and headers
      if (line.isEmpty() || line.startsWith("name")) {
        return;
      }

      try {
        String[] parts = line.split(",");
        if (parts.length == 3) {
          String name = parts[0].trim();
          int age = Integer.parseInt(parts[1].trim());
          double salary = Double.parseDouble(parts[2].trim());
          c.output(new Employee(name, age, salary));
        }
      } catch (NumberFormatException e) {
        LOG.warn("Failed to parse line: {}", line);
      }
    }
  }

  // Custom DoFn for enriching employee data
  static class EnrichEmployeeDoFn extends DoFn<Employee, String> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      Employee emp = c.element();
      
      // Calculate annual salary and add benefits info
      double annualSalary = emp.salary * 12;
      String benefits = annualSalary > 600000 ? "Premium" : "Standard";
      
      String enrichedRecord = String.format(
          "%s,%d,%.2f,%.2f,%s",
          emp.name, emp.age, emp.salary, annualSalary, benefits
      );
      
      LOG.info("Processed: {}", enrichedRecord);
      c.output(enrichedRecord);
    }
  }

  public static void main(String[] args) {
    // Create pipeline with options from command line
    Pipeline pipeline = Pipeline.create(
        PipelineOptionsFactory.fromArgs(args).withValidation().create());

    // ETL Pipeline Flow
    pipeline
        // READ: Extract data from input file
        .apply("Read from File", TextIO.read().from("input/employees.txt"))
        
        // TRANSFORM 1: Parse CSV to Employee objects
        .apply("Parse CSV", ParDo.of(new CSVToEmployeeDoFn()))
        
        // TRANSFORM 2: Filter employees with age >= 30
        .apply("Filter by Age", Filter.by(emp -> emp.age >= 30))
        
        // TRANSFORM 3: Enrich employee data
        .apply("Enrich Data", ParDo.of(new EnrichEmployeeDoFn()))
        
        // WRITE: Store processed data to output file
        .apply("Write to File", TextIO.write()
            .to("output/processed_employees")
            .withNumShards(1));

    // Run the pipeline
    pipeline.run().waitUntilFinish();
    
    LOG.info("ETL Pipeline completed successfully!");
  }
}
