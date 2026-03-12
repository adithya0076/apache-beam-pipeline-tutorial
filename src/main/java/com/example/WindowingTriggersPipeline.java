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
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.transforms.WithTimestamps;
import org.apache.beam.sdk.transforms.windowing.AfterPane;
import org.apache.beam.sdk.transforms.windowing.AfterWatermark;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.Repeatedly;
import org.apache.beam.sdk.transforms.windowing.Sessions;
import org.apache.beam.sdk.transforms.windowing.SlidingWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.joda.time.format.DateTimeFormat;
import org.joda.time.format.DateTimeFormatter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Windowing and Triggers in Apache Beam
 *
 * <p>Demonstrates:
 * - Fixed Windows: divide timeline into fixed-size intervals
 * - Sliding Windows: overlapping windows with a slide interval
 * - Session Windows: per-key windows based on activity gaps
 * - Triggers: control when window results are emitted
 * - Allowed Lateness: accept late-arriving data
 * - Accumulation Modes: DISCARDING vs ACCUMULATING fired panes
 *
 * <p>Key Concept: Windows divide a PCollection into finite chunks based
 * on element timestamps. Without windowing, a GroupByKey or Combine
 * over unbounded data would never complete.
 *
 * <p>Use case: Aggregate employee payment events using time-based windows
 */
public class WindowingTriggersPipeline {
  private static final Logger LOG = LoggerFactory.getLogger(WindowingTriggersPipeline.class);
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

  // Parse CSV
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

  // Format windowed KV results to string with window info
  static class FormatWindowedResultDoFn extends DoFn<KV<String, Double>, String> {
    @ProcessElement
    public void processElement(ProcessContext c, BoundedWindow window) {
      KV<String, Double> kv = c.element();
      String windowInfo;
      if (window instanceof IntervalWindow) {
        IntervalWindow iw = (IntervalWindow) window;
        windowInfo = String.format("[%s to %s]", iw.start(), iw.end());
      } else {
        windowInfo = window.toString();
      }

      String result = String.format("WINDOW=%s | KEY=%s | TOTAL=%.2f",
          windowInfo, kv.getKey(), kv.getValue());
      LOG.info("Windowed result: {}", result);
      c.output(result);
    }
  }

  // Format grouped results with window info
  static class FormatGroupedWindowDoFn extends DoFn<KV<String, Iterable<Double>>, String> {
    @ProcessElement
    public void processElement(ProcessContext c, BoundedWindow window) {
      KV<String, Iterable<Double>> kv = c.element();
      String windowInfo;
      if (window instanceof IntervalWindow) {
        IntervalWindow iw = (IntervalWindow) window;
        windowInfo = String.format("[%s to %s]", iw.start(), iw.end());
      } else {
        windowInfo = window.toString();
      }

      double sum = 0;
      int count = 0;
      for (Double val : kv.getValue()) {
        sum += val;
        count++;
      }

      String result = String.format("WINDOW=%s | EMPLOYEE=%s | EVENTS=%d | TOTAL=%.2f",
          windowInfo, kv.getKey(), count, sum);
      LOG.info("Session result: {}", result);
      c.output(result);
    }
  }

  public static void main(String[] args) {
    Pipeline pipeline = Pipeline.create(
        PipelineOptionsFactory.fromArgs(args).withValidation().create());

    // Read, parse, and assign timestamps
    PCollection<EmployeeEvent> events = pipeline
        .apply("Read Events", TextIO.read().from("input/employee_events.txt"))
        .apply("Parse Events", ParDo.of(new ParseEventDoFn()))
        .apply("Assign Timestamps",
            WithTimestamps.of((EmployeeEvent event) ->
                Instant.parse(event.timestamp, TIMESTAMP_FMT))
            .withAllowedTimestampSkew(Duration.standardHours(24)));

    // Create KV pairs: key=eventType, value=amount
    PCollection<KV<String, Double>> eventTypeAmounts = events
        .apply("Extract Type-Amount",
            MapElements.via(new SimpleFunction<EmployeeEvent, KV<String, Double>>() {
              @Override
              public KV<String, Double> apply(EmployeeEvent event) {
                return KV.of(event.eventType, event.amount);
              }
            }));

    // Create KV pairs: key=employeeName, value=amount
    PCollection<KV<String, Double>> employeeAmounts = events
        .apply("Extract Employee-Amount",
            MapElements.via(new SimpleFunction<EmployeeEvent, KV<String, Double>>() {
              @Override
              public KV<String, Double> apply(EmployeeEvent event) {
                return KV.of(event.employeeName, event.amount);
              }
            }));

    // =================================================================
    // WINDOW 1: Fixed Windows (30 minutes)
    // Divides the timeline into non-overlapping, fixed-size intervals.
    // Each element falls into exactly ONE window.
    //
    // Timeline:  |---30min---|---30min---|---30min---|
    //            09:00-09:30  09:30-10:00  10:00-10:30 ...
    // =================================================================
    LOG.info("=== FIXED WINDOWS (30 min) ===");
    eventTypeAmounts
        .apply("Fixed Window 30min",
            Window.into(FixedWindows.of(Duration.standardMinutes(30))))
        .apply("Sum per Type (Fixed)",
            Combine.perKey(Sum.ofDoubles()))
        .apply("Format Fixed Results", ParDo.of(new FormatWindowedResultDoFn()))
        .apply("Write Fixed Windows",
            TextIO.write().to("output/window_fixed").withNumShards(1));

    // =================================================================
    // WINDOW 2: Sliding Windows (60 min window, 30 min slide)
    // Creates overlapping windows. Each element can fall into
    // MULTIPLE windows. Useful for moving averages / rolling sums.
    //
    // Window 1: |--------60min--------|
    // Window 2:          |--------60min--------|
    //           09:00    09:30        10:00     10:30
    // =================================================================
    LOG.info("=== SLIDING WINDOWS (60 min window, 30 min slide) ===");
    eventTypeAmounts
        .apply("Sliding Window 60/30",
            Window.into(SlidingWindows.of(Duration.standardMinutes(60))
                .every(Duration.standardMinutes(30))))
        .apply("Sum per Type (Sliding)",
            Combine.perKey(Sum.ofDoubles()))
        .apply("Format Sliding Results", ParDo.of(new FormatWindowedResultDoFn()))
        .apply("Write Sliding Windows",
            TextIO.write().to("output/window_sliding").withNumShards(1));

    // =================================================================
    // WINDOW 3: Session Windows (gap duration: 20 minutes)
    // Groups elements per KEY based on activity. A new session starts
    // when there's a gap larger than the specified duration.
    // Each KEY has its own independent session windows.
    //
    // Employee A: event--event--gap>20min--event--event
    //             |---session 1---|       |--session 2--|
    // =================================================================
    LOG.info("=== SESSION WINDOWS (20 min gap) ===");
    employeeAmounts
        .apply("Session Window 20min",
            Window.into(Sessions.withGapDuration(Duration.standardMinutes(20))))
        .apply("Group by Employee (Session)",
            GroupByKey.create())
        .apply("Format Session Results", ParDo.of(new FormatGroupedWindowDoFn()))
        .apply("Write Session Windows",
            TextIO.write().to("output/window_session").withNumShards(1));

    // =================================================================
    // WINDOW 4: Fixed Windows with Trigger
    // Triggers control WHEN results are emitted for a window.
    // Default trigger: fire once when watermark passes end of window.
    //
    // Repeatedly.forever(): wraps a trigger so it keeps firing
    //   (required by Beam to avoid silently dropping data)
    // AfterWatermark: fire when watermark passes window end
    //   .withEarlyFirings: emit early results (useful in streaming)
    //   .withLateFirings: emit updates when late data arrives
    //
    // Accumulation Mode:
    //   DISCARDING: each pane only contains new data since last firing
    //   ACCUMULATING: each pane contains ALL data seen so far
    // =================================================================
    LOG.info("=== FIXED WINDOWS WITH TRIGGER ===");
    eventTypeAmounts
        .apply("Fixed Window with Trigger",
            Window.<KV<String, Double>>into(
                FixedWindows.of(Duration.standardMinutes(60)))
                .triggering(
                    Repeatedly.forever(
                        AfterWatermark.pastEndOfWindow()
                            .withEarlyFirings(
                                AfterPane.elementCountAtLeast(3))))
                .withAllowedLateness(Duration.standardMinutes(10))
                .discardingFiredPanes())
        .apply("Sum per Type (Triggered)",
            Combine.perKey(Sum.ofDoubles()))
        .apply("Format Triggered Results", ParDo.of(new FormatWindowedResultDoFn()))
        .apply("Write Triggered Windows",
            TextIO.write().to("output/window_triggered").withNumShards(1));

    // =================================================================
    // WINDOW 5: Fixed Windows with Accumulating Mode
    // Same window but with ACCUMULATING mode - each pane includes
    // ALL data from the window, not just new data.
    // =================================================================
    LOG.info("=== FIXED WINDOWS WITH ACCUMULATING MODE ===");
    eventTypeAmounts
        .apply("Fixed Window Accumulating",
            Window.<KV<String, Double>>into(
                FixedWindows.of(Duration.standardMinutes(60)))
                .triggering(
                    Repeatedly.forever(
                        AfterWatermark.pastEndOfWindow()
                            .withEarlyFirings(
                                AfterPane.elementCountAtLeast(3))))
                .withAllowedLateness(Duration.standardMinutes(10))
                .accumulatingFiredPanes())
        .apply("Sum per Type (Accumulating)",
            Combine.perKey(Sum.ofDoubles()))
        .apply("Format Accumulating Results", ParDo.of(new FormatWindowedResultDoFn()))
        .apply("Write Accumulating Windows",
            TextIO.write().to("output/window_accumulating").withNumShards(1));

    pipeline.run().waitUntilFinish();
    LOG.info("Windowing & Triggers Pipeline completed!");
  }
}
