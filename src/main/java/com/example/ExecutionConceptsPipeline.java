package com.example;

import java.io.Serializable;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricResults;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Execution & Runtime Concepts in Apache Beam
 *
 * <p>Demonstrates:
 * - Custom PipelineOptions with @Description and @Default
 * - DoFn Lifecycle: @Setup, @StartBundle, @ProcessElement, @FinishBundle, @Teardown
 * - Metrics API: Counter, Distribution
 * - Pipeline Lifecycle: create -> apply -> run -> waitUntilFinish -> query metrics
 * - Serialization requirements for DoFn fields
 *
 * <p>Use case: Process employee events while tracking execution metrics
 */
public class ExecutionConceptsPipeline {
  private static final Logger LOG = LoggerFactory.getLogger(ExecutionConceptsPipeline.class);

  // =====================================================================
  // CONCEPT 1: Custom PipelineOptions
  // Define your own options interface to pass parameters to the pipeline.
  // These can be set via command-line args: --inputFile=path --minAmount=1000
  // =====================================================================
  public interface EmployeeEventOptions extends PipelineOptions {
    @Description("Path to the input employee events file")
    @Default.String("input/employee_events.txt")
    String getInputFile();
    void setInputFile(String value);

    @Description("Minimum amount to process (filter threshold)")
    @Default.Integer(0)
    int getMinAmount();
    void setMinAmount(int value);

    @Description("Output directory prefix")
    @Default.String("output/exec_processed_events")
    String getOutputPrefix();
    void setOutputPrefix(String value);
  }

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

  // =====================================================================
  // CONCEPT 2: DoFn Lifecycle Methods
  // Beam calls these methods in a specific order:
  //   @Setup (once per DoFn instance)
  //   -> @StartBundle (once per bundle of elements)
  //     -> @ProcessElement (once per element)
  //   -> @FinishBundle (once per bundle)
  //   @Teardown (once per DoFn instance, for cleanup)
  // =====================================================================
  static class LifecycleDemoDoFn extends DoFn<String, EmployeeEvent> {
    // CONCEPT 5: Serialization
    // DoFn instances are serialized and sent to workers.
    // All fields must be Serializable OR marked transient and initialized in @Setup.
    private final int minAmount; // Serializable (primitive)
    private transient int bundleElementCount; // transient - reset each bundle

    public LifecycleDemoDoFn(int minAmount) {
      this.minAmount = minAmount;
    }

    @Setup
    public void setup() {
      // Called ONCE when the DoFn instance is first created on a worker.
      // Use for one-time initialization: DB connections, loading configs, etc.
      LOG.info("[LIFECYCLE] @Setup - DoFn instance created. minAmount={}", minAmount);
    }

    @StartBundle
    public void startBundle() {
      // Called at the START of each bundle of elements.
      // A bundle is a group of elements processed together.
      bundleElementCount = 0;
      LOG.info("[LIFECYCLE] @StartBundle - New bundle started");
    }

    @ProcessElement
    public void processElement(ProcessContext c) {
      // Called for EACH element in the bundle.
      String line = c.element();
      if (line.isEmpty() || line.startsWith("timestamp")) return;

      try {
        String[] parts = line.split(",");
        if (parts.length == 4) {
          String timestamp = parts[0].trim();
          String name = parts[1].trim();
          String eventType = parts[2].trim();
          double amount = Double.parseDouble(parts[3].trim());

          if (amount >= minAmount) {
            bundleElementCount++;
            c.output(new EmployeeEvent(timestamp, name, eventType, amount));
          }
        }
      } catch (NumberFormatException e) {
        LOG.warn("[LIFECYCLE] Parse error: {}", line);
      }
    }

    @FinishBundle
    public void finishBundle() {
      // Called at the END of each bundle.
      // Use for flushing batch operations, logging bundle stats, etc.
      LOG.info("[LIFECYCLE] @FinishBundle - Bundle complete. Processed {} elements",
          bundleElementCount);
    }

    @Teardown
    public void teardown() {
      // Called ONCE when the DoFn instance is being destroyed.
      // Use for cleanup: closing connections, releasing resources.
      LOG.info("[LIFECYCLE] @Teardown - DoFn instance destroyed");
    }
  }

  // =====================================================================
  // CONCEPT 3: Metrics API
  // Track custom metrics during pipeline execution.
  // Metrics survive serialization and are aggregated across all workers.
  // =====================================================================
  static class MetricsDemoDoFn extends DoFn<EmployeeEvent, String> {
    // Counter: counts occurrences (increment by 1 or N)
    private final Counter totalEvents = Metrics.counter("pipeline_metrics", "total_events");
    private final Counter salaryEvents = Metrics.counter("pipeline_metrics", "salary_events");
    private final Counter bonusEvents = Metrics.counter("pipeline_metrics", "bonus_events");

    // Distribution: tracks min, max, sum, count of values
    private final Distribution amountDistribution =
        Metrics.distribution("pipeline_metrics", "amount_distribution");

    @ProcessElement
    public void processElement(ProcessContext c) {
      EmployeeEvent event = c.element();

      // Increment counters
      totalEvents.inc();
      if ("SALARY".equals(event.eventType)) {
        salaryEvents.inc();
      } else {
        bonusEvents.inc();
      }

      // Track amount distribution
      amountDistribution.update((long) event.amount);

      // Format output
      String result = String.format("[%s] %s | %s | Amount: %.2f",
          event.eventType, event.employeeName, event.timestamp, event.amount);
      LOG.info("Metrics processed: {}", result);
      c.output(result);
    }
  }

  // =====================================================================
  // CONCEPT 4: Pipeline Lifecycle
  // create -> apply transforms -> run -> waitUntilFinish -> query metrics
  // =====================================================================
  public static void main(String[] args) {
    // STEP 1: Register custom options and create pipeline
    PipelineOptionsFactory.register(EmployeeEventOptions.class);
    EmployeeEventOptions options = PipelineOptionsFactory.fromArgs(args)
        .withValidation()
        .as(EmployeeEventOptions.class);

    LOG.info("=== Pipeline Configuration ===");
    LOG.info("Input: {}", options.getInputFile());
    LOG.info("Min Amount: {}", options.getMinAmount());
    LOG.info("Output: {}", options.getOutputPrefix());

    // STEP 2: Create pipeline with custom options
    Pipeline pipeline = Pipeline.create(options);

    // STEP 3: Apply transforms
    PCollection<String> lines = pipeline
        .apply("Read Events", TextIO.read().from(options.getInputFile()));

    PCollection<EmployeeEvent> events = lines
        .apply("Parse with Lifecycle Demo",
            ParDo.of(new LifecycleDemoDoFn(options.getMinAmount())));

    events
        .apply("Track Metrics", ParDo.of(new MetricsDemoDoFn()))
        .apply("Write Output",
            TextIO.write().to(options.getOutputPrefix()).withNumShards(1));

    // STEP 4: Run the pipeline and wait for completion
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    // STEP 5: Query metrics after pipeline completes
    LOG.info("=== Pipeline Metrics ===");
    MetricResults metrics = result.metrics();

    // Query counters
    metrics.queryMetrics(MetricsFilter.builder()
            .addNameFilter(MetricNameFilter.inNamespace("pipeline_metrics"))
            .build())
        .getCounters()
        .forEach(counter -> {
          LOG.info("Counter [{}]: {}",
              counter.getName().getName(),
              counter.getAttempted());
        });

    // Query distributions
    metrics.queryMetrics(MetricsFilter.builder()
            .addNameFilter(MetricNameFilter.inNamespace("pipeline_metrics"))
            .build())
        .getDistributions()
        .forEach(dist -> {
          LOG.info("Distribution [{}]: count={}, sum={}, min={}, max={}, mean={}",
              dist.getName().getName(),
              dist.getAttempted().getCount(),
              dist.getAttempted().getSum(),
              dist.getAttempted().getMin(),
              dist.getAttempted().getMax(),
              dist.getAttempted().getMean());
        });

    LOG.info("Execution Concepts Pipeline completed!");
  }
}
