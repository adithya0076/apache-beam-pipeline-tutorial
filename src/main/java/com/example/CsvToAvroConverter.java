package com.example;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import org.apache.avro.Schema;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DatumWriter;

/**
 * Utility to convert employees.txt (CSV) to Avro format.
 *
 * <p>This converter reads the CSV employee data and writes it as an Avro file
 * using the same schema defined in GcsAvroToBigQueryPipeline. The output
 * Avro file can then be uploaded to GCS for pipeline testing.
 *
 * <p>Usage:
 *   mvn exec:java -Dexec.mainClass="com.example.CsvToAvroConverter"
 *
 * <p>Custom paths:
 *   mvn exec:java -Dexec.mainClass="com.example.CsvToAvroConverter" \
 *     -Dexec.args="input/employees.txt input/employees.avro"
 *
 * <p>After conversion, upload to GCS:
 *   gsutil cp input/employees.avro gs://YOUR_BUCKET/input/
 */
public class CsvToAvroConverter {

  static final Schema SCHEMA = new Schema.Parser().parse(
      GcsAvroToBigQueryPipeline.EMPLOYEE_AVRO_SCHEMA_JSON);

  public static void main(String[] args) throws IOException {
    String inputCsv = args.length > 0 ? args[0] : "input/employees.txt";
    String outputAvro = args.length > 1 ? args[1] : "input/employees.avro";

    System.out.printf("Converting %s -> %s%n", inputCsv, outputAvro);
    System.out.printf("Avro schema: %s%n", SCHEMA.toString(true));

    DatumWriter<GenericRecord> datumWriter = new GenericDatumWriter<>(SCHEMA);
    DataFileWriter<GenericRecord> dataFileWriter = new DataFileWriter<>(datumWriter);
    dataFileWriter.create(SCHEMA, new File(outputAvro));

    int count = 0;
    int errors = 0;
    try (BufferedReader reader = new BufferedReader(new FileReader(inputCsv))) {
      String line;
      while ((line = reader.readLine()) != null) {
        // Skip header and empty lines
        if (line.isEmpty() || line.startsWith("name")) continue;

        try {
          String[] parts = line.split(",");
          if (parts.length == 3) {
            GenericRecord record = new GenericData.Record(SCHEMA);
            record.put("name", parts[0].trim());
            record.put("age", Integer.parseInt(parts[1].trim()));
            record.put("salary", Double.parseDouble(parts[2].trim()));
            dataFileWriter.append(record);
            count++;
          }
        } catch (NumberFormatException e) {
          System.err.printf("Parse error on line: %s%n", line);
          errors++;
        }
      }
    }

    dataFileWriter.close();

    File outputFile = new File(outputAvro);
    System.out.printf("%nConversion complete!%n");
    System.out.printf("  Records written: %d%n", count);
    System.out.printf("  Parse errors: %d%n", errors);
    System.out.printf("  Output file: %s (%d bytes)%n", outputAvro, outputFile.length());
    System.out.printf("%nNext steps:%n");
    System.out.printf("  1. Upload to GCS: gsutil cp %s gs://YOUR_BUCKET/input/%n", outputAvro);
    System.out.printf("  2. Run pipeline:  mvn exec:java -Dexec.mainClass=\"com.example.GcsAvroToBigQueryPipeline\" ...%n");
  }
}
