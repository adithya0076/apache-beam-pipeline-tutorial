package com.example;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.sql.SqlTransform;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Beam SQL Transformations in Apache Beam
 *
 * <p>Demonstrates:
 * - Defining a Schema for structured data
 * - Converting raw CSV lines into Beam Rows
 * - Using SqlTransform for SQL queries on PCollections
 * - Filtering with WHERE clauses
 * - Aggregation with GROUP BY, SUM, AVG, COUNT
 * - Joining two PCollections using SQL JOIN
 * - Subqueries and HAVING clauses
 *
 * <p>Use case: Query employee data using familiar SQL syntax
 * instead of writing custom DoFn/Combine logic
 */
public class BeamSQLPipeline {
  private static final Logger LOG = LoggerFactory.getLogger(BeamSQLPipeline.class);

  // Define the schema for employee data
  static final Schema EMPLOYEE_SCHEMA = Schema.builder()
      .addStringField("name")
      .addInt32Field("age")
      .addDoubleField("salary")
      .build();

  // Define a schema for department mapping (derived from salary brackets)
  static final Schema DEPT_SCHEMA = Schema.builder()
      .addStringField("name")
      .addStringField("department")
      .build();

  // Parse CSV line into a Beam Row matching EMPLOYEE_SCHEMA
  static class ParseCSVToRowDoFn extends DoFn<String, Row> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      String line = c.element();
      if (line.isEmpty() || line.startsWith("name")) return;

      try {
        String[] parts = line.split(",");
        if (parts.length == 3) {
          Row row = Row.withSchema(EMPLOYEE_SCHEMA)
              .addValues(
                  parts[0].trim(),
                  Integer.parseInt(parts[1].trim()),
                  Double.parseDouble(parts[2].trim()))
              .build();
          c.output(row);
        }
      } catch (NumberFormatException e) {
        LOG.warn("Parse error: {}", line);
      }
    }
  }

  // Build department mapping rows from the same employee data
  static class BuildDeptMappingDoFn extends DoFn<String, Row> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      String line = c.element();
      if (line.isEmpty() || line.startsWith("name")) return;

      try {
        String[] parts = line.split(",");
        if (parts.length == 3) {
          String name = parts[0].trim();
          double salary = Double.parseDouble(parts[2].trim());

          String dept;
          if (salary < 5000) {
            dept = "Operations";
          } else if (salary < 6500) {
            dept = "Engineering";
          } else {
            dept = "Management";
          }

          Row row = Row.withSchema(DEPT_SCHEMA)
              .addValues(name, dept)
              .build();
          c.output(row);
        }
      } catch (NumberFormatException e) {
        LOG.warn("Parse error: {}", line);
      }
    }
  }

  // Format a Row back to a readable string for output.
  // Uses typed accessors to avoid Calcite internal type cast issues.
  static class RowToStringDoFn extends DoFn<Row, String> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      Row row = c.element();
      Schema schema = row.getSchema();
      StringBuilder sb = new StringBuilder();
      for (int i = 0; i < schema.getFieldCount(); i++) {
        if (i > 0) sb.append(" | ");
        Schema.Field field = schema.getField(i);
        sb.append(field.getName()).append("=");
        switch (field.getType().getTypeName()) {
          case STRING:
            sb.append(row.getString(i));
            break;
          case INT32:
            sb.append(row.getInt32(i));
            break;
          case INT64:
            sb.append(row.getInt64(i));
            break;
          case DOUBLE:
            sb.append(row.getDouble(i));
            break;
          case FLOAT:
            sb.append(row.getFloat(i));
            break;
          default:
            sb.append(String.valueOf(row.getValue(i)));
            break;
        }
      }
      String result = sb.toString();
      LOG.info("SQL Result: {}", result);
      c.output(result);
    }
  }

  public static void main(String[] args) {
    Pipeline pipeline = Pipeline.create(
        PipelineOptionsFactory.fromArgs(args).withValidation().create());

    // Read raw lines
    PCollection<String> lines = pipeline
        .apply("Read CSV", TextIO.read().from("input/employees.txt"));

    // Convert to Row PCollection with schema
    PCollection<Row> employees = lines
        .apply("Parse to Rows", ParDo.of(new ParseCSVToRowDoFn()))
        .setRowSchema(EMPLOYEE_SCHEMA);

    // ===================================================================
    // EXAMPLE 1: SELECT with WHERE - Filter high earners
    // ===================================================================
    LOG.info("=== SQL: SELECT WHERE ===");
    employees
        .apply("SQL: High Earners",
            SqlTransform.query(
                "SELECT name, age, salary FROM PCOLLECTION WHERE salary >= 5000"))
        .apply("Format Ex1", ParDo.of(new RowToStringDoFn()))
        .apply("Write Ex1",
            TextIO.write().to("output/sql_high_earners").withNumShards(1));

    // ===================================================================
    // EXAMPLE 2: SELECT with ORDER BY and computed column
    // ===================================================================
    LOG.info("=== SQL: Computed Columns ===");
    employees
        .apply("SQL: Annual Salary",
            SqlTransform.query(
                "SELECT name, salary, salary * 12 AS annual_salary "
                + "FROM PCOLLECTION "
                + "WHERE age > 30"))
        .apply("Format Ex2", ParDo.of(new RowToStringDoFn()))
        .apply("Write Ex2",
            TextIO.write().to("output/sql_annual_salary").withNumShards(1));

    // ===================================================================
    // EXAMPLE 3: GROUP BY with aggregate functions
    // ===================================================================
    LOG.info("=== SQL: GROUP BY Aggregations ===");
    employees
        .apply("SQL: Age Group Stats",
            SqlTransform.query(
                "SELECT "
                + "  CASE "
                + "    WHEN age < 30 THEN 'YOUNG' "
                + "    WHEN age < 40 THEN 'MID' "
                + "    ELSE 'SENIOR' "
                + "  END AS age_group, "
                + "  COUNT(*) AS emp_count, "
                + "  SUM(salary) AS total_salary, "
                + "  AVG(salary) AS avg_salary, "
                + "  MIN(salary) AS min_salary, "
                + "  MAX(salary) AS max_salary "
                + "FROM PCOLLECTION "
                + "GROUP BY "
                + "  CASE "
                + "    WHEN age < 30 THEN 'YOUNG' "
                + "    WHEN age < 40 THEN 'MID' "
                + "    ELSE 'SENIOR' "
                + "  END"))
        .apply("Format Ex3", ParDo.of(new RowToStringDoFn()))
        .apply("Write Ex3",
            TextIO.write().to("output/sql_age_group_stats").withNumShards(1));

    // ===================================================================
    // EXAMPLE 4: HAVING clause - Groups with average salary > 5000
    // ===================================================================
    LOG.info("=== SQL: GROUP BY with HAVING ===");
    employees
        .apply("SQL: High Avg Groups",
            SqlTransform.query(
                "SELECT "
                + "  CASE "
                + "    WHEN age < 30 THEN 'YOUNG' "
                + "    WHEN age < 40 THEN 'MID' "
                + "    ELSE 'SENIOR' "
                + "  END AS age_group, "
                + "  COUNT(*) AS emp_count, "
                + "  AVG(salary) AS avg_salary "
                + "FROM PCOLLECTION "
                + "GROUP BY "
                + "  CASE "
                + "    WHEN age < 30 THEN 'YOUNG' "
                + "    WHEN age < 40 THEN 'MID' "
                + "    ELSE 'SENIOR' "
                + "  END "
                + "HAVING AVG(salary) > 5000"))
        .apply("Format Ex4", ParDo.of(new RowToStringDoFn()))
        .apply("Write Ex4",
            TextIO.write().to("output/sql_having_high_avg").withNumShards(1));

    // ===================================================================
    // EXAMPLE 5: JOIN two PCollections using SQL
    // ===================================================================
    LOG.info("=== SQL: JOIN ===");

    // Build department mapping PCollection
    PCollection<Row> departments = lines
        .apply("Parse Dept Mapping", ParDo.of(new BuildDeptMappingDoFn()))
        .setRowSchema(DEPT_SCHEMA);

    // Join employees with departments using SQL
    PCollectionTuple.of(new TupleTag<>("Employees"), employees)
        .and(new TupleTag<>("Departments"), departments)
        .apply("SQL: Join Emp-Dept",
            SqlTransform.query(
                "SELECT e.name, e.age, e.salary, d.department "
                + "FROM Employees AS e "
                + "JOIN Departments AS d "
                + "ON e.name = d.name"))
        .apply("Format Ex5", ParDo.of(new RowToStringDoFn()))
        .apply("Write Ex5",
            TextIO.write().to("output/sql_join_emp_dept").withNumShards(1));

    // ===================================================================
    // EXAMPLE 6: JOIN with aggregation - Department salary summary
    // ===================================================================
    LOG.info("=== SQL: JOIN + GROUP BY ===");

    PCollectionTuple.of(new TupleTag<>("Employees"), employees)
        .and(new TupleTag<>("Departments"), departments)
        .apply("SQL: Dept Summary",
            SqlTransform.query(
                "SELECT "
                + "  d.department, "
                + "  COUNT(*) AS headcount, "
                + "  SUM(e.salary) AS total_salary, "
                + "  AVG(e.salary) AS avg_salary "
                + "FROM Employees AS e "
                + "JOIN Departments AS d ON e.name = d.name "
                + "GROUP BY d.department"))
        .apply("Format Ex6", ParDo.of(new RowToStringDoFn()))
        .apply("Write Ex6",
            TextIO.write().to("output/sql_dept_summary").withNumShards(1));

    pipeline.run().waitUntilFinish();
    LOG.info("Beam SQL Pipeline completed!");
  }
}
