package com.example;

import java.io.Serializable;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.WithTimestamps;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Instant;
import org.joda.time.format.DateTimeFormat;
import org.joda.time.format.DateTimeFormatter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Event-Time Processing in Apache Beam
 *
 * <p>Demonstrates:
 * - WithTimestamps: Assign event-time timestamps to elements
 * - Accessing timestamps in DoFn via ProcessContext.timestamp()
 * - Event-time vs processing-time difference
 * - Timestamp-aware processing patterns
 *
 * <p>Key Concept: Every element in Beam has an associated timestamp.
 * By default, all elements get the minimum timestamp (BoundedWindow.TIMESTAMP_MIN_VALUE).
 * WithTimestamps lets you assign meaningful event-time timestamps from your data.
 *
 * <p>Use case: Parse timestamped employee events and process them
 * with event-time awareness
 */
public class EventTimePipeline {
  private static final Logger LOG = LoggerFactory.getLogger(EventTimePipeline.class);
  private static final DateTimeFormatter TIMESTAMP_FMT =
      DateTimeFormat.forPattern("yyyy-MM-dd'T'HH:mm:ss");

  // Event POJO
  static class EmployeeEvent implements Serializable {
    String timestamp;
    String employeeName;
    String eventType;
    double amount;

    public EmployeeEvent(String timestamp, String employeeName,
                         String eventType, double amount) {
      this.timestamp = timestamp;
      this.employeeName = employeeName;
      this.eventType = eventType;
      this.amount = amount;
    }

    @Override
    public String toString() {
      return String.format("%s,%s,%s,%.2f", timestamp, employeeName, eventType, amount);
    }
  }

  // Parse CSV lines to EmployeeEvent objects
  static class ParseEventDoFn extends DoFn<String, EmployeeEvent> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      String line = c.element();
      if (line.isEmpty() || line.startsWith("timestamp")) return;

      try {
        String[] parts = line.split(",");
        if (parts.length == 4) {
          c.output(new EmployeeEvent(
              parts[0].trim(),
              parts[1].trim(),
              parts[2].trim(),
              Double.parseDouble(parts[3].trim())));
        }
      } catch (NumberFormatException e) {
        LOG.warn("Parse error: {}", line);
      }
    }
  }

  // =====================================================================
  // CONCEPT 1: Inspecting Timestamps Before Assignment
  // Before WithTimestamps, elements have the default minimum timestamp.
  // =====================================================================
  static class LogDefaultTimestampDoFn extends DoFn<EmployeeEvent, EmployeeEvent> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      EmployeeEvent event = c.element();
      // c.timestamp() returns the element's current event-time timestamp
      Instant elementTimestamp = c.timestamp();
      LOG.info("[BEFORE WithTimestamps] {} -> element timestamp: {}",
          event.employeeName, elementTimestamp);
      c.output(event);
    }
  }

  // =====================================================================
  // CONCEPT 2: Inspecting Timestamps After Assignment
  // After WithTimestamps, elements carry meaningful event-time timestamps.
  // =====================================================================
  static class LogAssignedTimestampDoFn extends DoFn<EmployeeEvent, String> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      EmployeeEvent event = c.element();
      Instant eventTime = c.timestamp();

      // Now c.timestamp() returns the event-time we assigned
      String result = String.format(
          "EVENT_TIME=%s | EMPLOYEE=%s | TYPE=%s | AMOUNT=%.2f",
          eventTime, event.employeeName, event.eventType, event.amount);

      LOG.info("[AFTER WithTimestamps] {}", result);
      c.output(result);
    }
  }

  // =====================================================================
  // CONCEPT 3: Event-Time vs Processing-Time
  // Event-time: when the event actually occurred (from the data)
  // Processing-time: when the element is being processed (wall clock)
  // In streaming, these can differ significantly (late data).
  // In batch, processing-time is always "now".
  // =====================================================================
  static class EventVsProcessingTimeDoFn extends DoFn<EmployeeEvent, String> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      EmployeeEvent event = c.element();

      Instant eventTime = c.timestamp();         // From the data (assigned via WithTimestamps)
      Instant processingTime = Instant.now();     // Wall clock (when we're processing)

      long lagMillis = processingTime.getMillis() - eventTime.getMillis();
      long lagDays = lagMillis / (1000 * 60 * 60 * 24);

      String result = String.format(
          "EMPLOYEE=%s | EVENT_TIME=%s | PROCESSING_TIME=%s | LAG=%d days",
          event.employeeName, eventTime, processingTime, lagDays);

      LOG.info("[EVENT vs PROCESSING TIME] {}", result);
      c.output(result);
    }
  }

  // =====================================================================
  // CONCEPT 4: Timestamp-Aware Business Logic
  // Use event-time to make business decisions
  // (e.g., morning vs afternoon events)
  // =====================================================================
  static class TimestampAwareLogicDoFn extends DoFn<EmployeeEvent, String> {
    @ProcessElement
    public void processElement(ProcessContext c) {
      EmployeeEvent event = c.element();
      Instant eventTime = c.timestamp();

      // Extract hour from event timestamp
      int hour = eventTime.toDateTime().getHourOfDay();
      String period = hour < 10 ? "EARLY_MORNING" : (hour < 11 ? "MID_MORNING" : "LATE_MORNING");

      String result = String.format(
          "%s | %s | %s | Amount=%.2f | Period=%s",
          event.timestamp, event.employeeName, event.eventType, event.amount, period);

      LOG.info("[TIMESTAMP-AWARE] {}", result);
      c.output(result);
    }
  }

  public static void main(String[] args) {
    Pipeline pipeline = Pipeline.create(
        PipelineOptionsFactory.fromArgs(args).withValidation().create());

    // Read and parse events
    PCollection<EmployeeEvent> rawEvents = pipeline
        .apply("Read Events", TextIO.read().from("input/employee_events.txt"))
        .apply("Parse Events", ParDo.of(new ParseEventDoFn()));

    // ===================================================================
    // EXAMPLE 1: Log timestamps BEFORE assignment (default timestamps)
    // ===================================================================
    LOG.info("=== BEFORE TIMESTAMP ASSIGNMENT ===");
    rawEvents
        .apply("Log Default Timestamps", ParDo.of(new LogDefaultTimestampDoFn()));

    // ===================================================================
    // EXAMPLE 2: Assign event-time timestamps using WithTimestamps
    // This is the KEY transform - it tells Beam "use this field as the
    // event time for each element"
    // ===================================================================
    LOG.info("=== ASSIGNING EVENT-TIME TIMESTAMPS ===");
    PCollection<EmployeeEvent> timestampedEvents = rawEvents
        .apply("Assign Event Timestamps",
            WithTimestamps.of((EmployeeEvent event) -> {
              // Parse the timestamp string from our data into a Joda Instant
              return Instant.parse(event.timestamp, TIMESTAMP_FMT);
            })
            // Allow timestamps to go backwards (our data might not be strictly ordered)
            .withAllowedTimestampSkew(org.joda.time.Duration.standardHours(24)));

    // ===================================================================
    // EXAMPLE 3: Log timestamps AFTER assignment (meaningful event-time)
    // ===================================================================
    timestampedEvents
        .apply("Log Assigned Timestamps", ParDo.of(new LogAssignedTimestampDoFn()))
        .apply("Write Stamped Events",
            TextIO.write().to("output/event_time_stamped").withNumShards(1));

    // ===================================================================
    // EXAMPLE 4: Event-Time vs Processing-Time comparison
    // ===================================================================
    LOG.info("=== EVENT-TIME vs PROCESSING-TIME ===");
    timestampedEvents
        .apply("Compare Event vs Processing Time",
            ParDo.of(new EventVsProcessingTimeDoFn()))
        .apply("Write Time Comparison",
            TextIO.write().to("output/event_time_comparison").withNumShards(1));

    // ===================================================================
    // EXAMPLE 5: Timestamp-aware business logic
    // ===================================================================
    LOG.info("=== TIMESTAMP-AWARE LOGIC ===");
    timestampedEvents
        .apply("Apply Time-Aware Logic", ParDo.of(new TimestampAwareLogicDoFn()))
        .apply("Write Time-Aware Output",
            TextIO.write().to("output/event_time_aware_logic").withNumShards(1));

    pipeline.run().waitUntilFinish();
    LOG.info("Event-Time Pipeline completed!");
  }
}
