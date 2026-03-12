package com.example;

import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import java.util.Arrays;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.runners.dataflow.options.DataflowPipelineOptions;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.AvroIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * GCS Avro to BigQuery Pipeline
 *
 * <p>Demonstrates:
 * - Reading Avro files from Google Cloud Storage using AvroIO
 * - Filtering and enriching data with computed columns
 * - Writing enriched data to BigQuery using BigQueryIO
 * - Custom PipelineOptions extending DataflowPipelineOptions
 * - Running on both DirectRunner (local) and DataflowRunner (cloud)
 *
 * <p>Pipeline flow:
 *   GCS (Avro) -> Filter (salary >= threshold) -> Enrich -> BigQuery
 *
 * <p>Avro Schema (GenericRecord approach - no code generation):
 *   { name: string, age: int, salary: double }
 *
 * <p>BigQuery Output Schema (enriched):
 *   { name, age, salary, annual_salary, salary_bracket, department }
 *
 * <p>Prerequisites:
 *   1. Convert CSV to Avro: mvn exec:java -Dexec.mainClass="com.example.CsvToAvroConverter"
 *   2. Upload to GCS: gsutil cp input/employees.avro gs://YOUR_BUCKET/input/
 *   3. GCP auth: gcloud auth application-default login
 *
 * <p>Run (DirectRunner):
 *   mvn exec:java -Dexec.mainClass="com.example.GcsAvroToBigQueryPipeline" \
 *     -Dexec.args="--runner=DirectRunner --inputAvro=input/employees.avro \
 *       --outputTable=PROJECT:dataset.enriched_employees \
 *       --project=PROJECT --tempLocation=gs://BUCKET/temp"
 *
 * <p>Run (DataflowRunner):
 *   mvn exec:java -Dexec.mainClass="com.example.GcsAvroToBigQueryPipeline" \
 *     -Dexec.args="--runner=DataflowRunner --project=PROJECT --region=us-central1 \
 *       --inputAvro=gs://BUCKET/input/employees.avro \
 *       --outputTable=PROJECT:dataset.enriched_employees \
 *       --tempLocation=gs://BUCKET/temp --stagingLocation=gs://BUCKET/staging"
 */
public class GcsAvroToBigQueryPipeline {
  private static final Logger LOG = LoggerFactory.getLogger(GcsAvroToBigQueryPipeline.class);

  // ===================================================================
  // AVRO SCHEMA (inline JSON, parsed once)
  // Using GenericRecord approach — no .avsc file or code generation needed.
  // This keeps the pipeline self-contained in a single .java file.
  // ===================================================================
  static final String EMPLOYEE_AVRO_SCHEMA_JSON = "{"
      + "\"type\": \"record\","
      + "\"name\": \"Employee\","
      + "\"namespace\": \"com.example.avro\","
      + "\"fields\": ["
      + "  {\"name\": \"name\", \"type\": \"string\"},"
      + "  {\"name\": \"age\", \"type\": \"int\"},"
      + "  {\"name\": \"salary\", \"type\": \"double\"}"
      + "]"
      + "}";

  static final org.apache.avro.Schema EMPLOYEE_AVRO_SCHEMA =
      new org.apache.avro.Schema.Parser().parse(EMPLOYEE_AVRO_SCHEMA_JSON);

  // ===================================================================
  // CUSTOM PIPELINE OPTIONS
  // Extends DataflowPipelineOptions to inherit --project, --region,
  // --runner, --tempLocation, --stagingLocation automatically.
  // When running with DirectRunner, the Dataflow-specific options
  // are simply unused.
  // ===================================================================
  public interface GcsAvroToBigQueryOptions extends DataflowPipelineOptions {

    @Description("GCS path to input Avro file(s), e.g. gs://bucket/path/*.avro")
    String getInputAvro();
    void setInputAvro(String value);

    @Description("BigQuery output table in format: project:dataset.table")
    String getOutputTable();
    void setOutputTable(String value);

    @Description("Minimum salary threshold for filtering (default: 5000)")
    @Default.Double(5000.0)
    double getMinSalary();
    void setMinSalary(double value);
  }

  // ===================================================================
  // BIGQUERY TABLE SCHEMA
  // Defines the output table structure with original + enriched columns.
  // BigQuery types: STRING, INTEGER, FLOAT, BOOLEAN, TIMESTAMP, etc.
  // ===================================================================
  static TableSchema buildBigQuerySchema() {
    return new TableSchema().setFields(Arrays.asList(
        new TableFieldSchema().setName("name").setType("STRING").setMode("REQUIRED"),
        new TableFieldSchema().setName("age").setType("INTEGER").setMode("REQUIRED"),
        new TableFieldSchema().setName("salary").setType("FLOAT").setMode("REQUIRED"),
        new TableFieldSchema().setName("annual_salary").setType("FLOAT").setMode("REQUIRED"),
        new TableFieldSchema().setName("salary_bracket").setType("STRING").setMode("REQUIRED"),
        new TableFieldSchema().setName("department").setType("STRING").setMode("REQUIRED")
    ));
  }

  // ===================================================================
  // DoFn: ENRICH + CONVERT
  // Reads fields from Avro GenericRecord, computes enrichment columns,
  // and outputs a BigQuery TableRow.
  //
  // Enrichment logic:
  //   annual_salary   = salary × 12
  //   salary_bracket  = JUNIOR (<5000) | MID (5000-7000) | SENIOR (>7000)
  //   department      = Operations (<5000) | Engineering (5000-6500) | Management (>=6500)
  // ===================================================================
  static class EnrichAndConvertDoFn extends DoFn<GenericRecord, TableRow> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      GenericRecord record = c.element();

      try {
        String name = record.get("name").toString();
        int age = (int) record.get("age");
        double salary = (double) record.get("salary");

        // Compute enrichment fields
        double annualSalary = salary * 12;

        String salaryBracket;
        if (salary < 5000) {
          salaryBracket = "JUNIOR";
        } else if (salary <= 7000) {
          salaryBracket = "MID";
        } else {
          salaryBracket = "SENIOR";
        }

        String department;
        if (salary < 5000) {
          department = "Operations";
        } else if (salary < 6500) {
          department = "Engineering";
        } else {
          department = "Management";
        }

        // Build BigQuery TableRow
        TableRow row = new TableRow()
            .set("name", name)
            .set("age", age)
            .set("salary", salary)
            .set("annual_salary", annualSalary)
            .set("salary_bracket", salaryBracket)
            .set("department", department);

        LOG.info("Enriched: {} | age={} | salary={} | bracket={} | dept={} | annual={}",
            name, age, salary, salaryBracket, department, annualSalary);

        c.output(row);
      } catch (Exception e) {
        LOG.warn("Failed to process Avro record: {}", record, e);
      }
    }
  }

  // ===================================================================
  // MAIN PIPELINE
  // ===================================================================
  public static void main(String[] args) {
    // Register and parse custom options
    PipelineOptionsFactory.register(GcsAvroToBigQueryOptions.class);
    GcsAvroToBigQueryOptions options = PipelineOptionsFactory.fromArgs(args)
        .withValidation()
        .as(GcsAvroToBigQueryOptions.class);

    LOG.info("=== GCS Avro to BigQuery Pipeline ===");
    LOG.info("Input Avro: {}", options.getInputAvro());
    LOG.info("Output Table: {}", options.getOutputTable());
    LOG.info("Min Salary Filter: {}", options.getMinSalary());

    Pipeline pipeline = Pipeline.create(options);

    // STEP 1: READ — Avro files from GCS (or local path)
    // AvroIO.readGenericRecords() reads Avro files and returns GenericRecord objects.
    // The schema tells Beam how to deserialize the binary Avro data.
    // GCS paths (gs://...) are automatically resolved by Beam's GCS filesystem.
    PCollection<GenericRecord> employees = pipeline
        .apply("Read Avro from GCS",
            AvroIO.readGenericRecords(EMPLOYEE_AVRO_SCHEMA)
                .from(options.getInputAvro()));

    // STEP 2: FILTER — Keep employees with salary >= minSalary threshold
    // Filter is applied BEFORE enrichment for efficiency (fewer records to process).
    final double minSalary = options.getMinSalary();
    PCollection<GenericRecord> filtered = employees
        .apply("Filter by Salary",
            Filter.by(record -> (double) record.get("salary") >= minSalary));

    // STEP 3: ENRICH + CONVERT — Add computed columns and convert to BigQuery TableRow
    PCollection<TableRow> enriched = filtered
        .apply("Enrich and Convert to TableRow",
            ParDo.of(new EnrichAndConvertDoFn()));

    // STEP 4: WRITE — To BigQuery
    // CreateDisposition.CREATE_IF_NEEDED: auto-creates the table if it doesn't exist
    // WriteDisposition.WRITE_TRUNCATE: overwrites existing data on each run (batch-friendly)
    // For append mode, use WRITE_APPEND instead.
    enriched
        .apply("Write to BigQuery",
            BigQueryIO.writeTableRows()
                .to(options.getOutputTable())
                .withSchema(buildBigQuerySchema())
                .withCreateDisposition(
                    BigQueryIO.Write.CreateDisposition.CREATE_IF_NEEDED)
                .withWriteDisposition(
                    BigQueryIO.Write.WriteDisposition.WRITE_TRUNCATE));

    // Run pipeline and wait for completion
    pipeline.run().waitUntilFinish();
    LOG.info("GCS Avro to BigQuery Pipeline completed!");
  }
}
