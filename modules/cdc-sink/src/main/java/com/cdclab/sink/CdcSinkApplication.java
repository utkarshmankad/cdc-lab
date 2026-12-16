package com.cdclab.sink;

import com.cdclab.observability.CommonMetrics;
import com.cdclab.observability.ProcessMemoryMetrics;
import com.cdclab.sink.bronze.EnvelopeParser;
import com.cdclab.sink.bronze.IcebergBronzeWriter;
import com.cdclab.sink.decode.ConfluentAvroDecoder;
import com.cdclab.sink.decode.SchemaRegistrySchemaLookup;
import com.cdclab.sink.dlq.DlqRouter;
import com.cdclab.sink.lakehouse.LakehouseBootstrap;
import com.cdclab.sink.lakehouse.LakehouseBootstrapMain;
import com.cdclab.sink.lakehouse.LakehouseTables;
import com.cdclab.sink.lakehouse.TableDefinition;
import com.cdclab.sink.maintenance.TableMaintenance;
import com.cdclab.sink.metrics.MetricsServer;
import com.cdclab.sink.metrics.SinkMetrics;
import com.cdclab.sink.pipeline.BatchProcessor;
import com.cdclab.sink.pipeline.SinkLoop;
import com.cdclab.sink.silver.IcebergSilverWriter;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.UptimeMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.io.IOException;
import java.net.http.HttpClient;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * Wires and runs the sink: lakehouse bootstrap, {@code cdc.dlq} creation, metrics endpoint, and the
 * poll loop on its own thread.
 */
public final class CdcSinkApplication implements AutoCloseable {

  /** Longest time without a poll before {@code /health} reports DOWN. */
  public static final Duration MAX_POLL_SILENCE = Duration.ofMinutes(2);

  private static final String APPLICATION = "cdc-sink";
  private static final int DLQ_PARTITIONS = 3;

  private final RESTCatalog catalog;
  private final KafkaProducer<byte[], byte[]> producer;
  private final PrometheusMeterRegistry registry;
  private final SinkLoop loop;
  private final Thread loopThread;
  private final MetricsServer metricsServer;
  private volatile boolean stopRequested;

  private CdcSinkApplication(
      RESTCatalog catalog,
      KafkaProducer<byte[], byte[]> producer,
      PrometheusMeterRegistry registry,
      SinkLoop loop,
      Thread loopThread,
      MetricsServer metricsServer) {
    this.catalog = catalog;
    this.producer = producer;
    this.registry = registry;
    this.loop = loop;
    this.loopThread = loopThread;
    this.metricsServer = metricsServer;
  }

  /**
   * Bootstraps the lakehouse, ensures {@code cdc.dlq}, and starts consuming.
   *
   * @param config validated configuration
   * @param instance metric instance label (for example the host name)
   * @return the running application
   * @throws IOException if the metrics port cannot be bound
   */
  public static CdcSinkApplication start(SinkConfig config, String instance) throws IOException {
    Objects.requireNonNull(config, "config");
    RESTCatalog catalog = LakehouseBootstrapMain.restCatalog(catalogProperties(config));
    new LakehouseBootstrap().bootstrap(catalog);
    ensureDlqTopic(config);

    PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    CommonMetrics.configure(registry, APPLICATION, instance);
    new JvmMemoryMetrics().bindTo(registry);
    new JvmThreadMetrics().bindTo(registry);
    new ProcessMemoryMetrics().bindTo(registry);
    // process_start_time_seconds: the restart alert counts its changes.
    new UptimeMetrics().bindTo(registry);
    SinkMetrics metrics = new SinkMetrics(registry);
    metrics.registerTopics(config.topics());

    KafkaProducer<byte[], byte[]> producer =
        new KafkaProducer<>(
            producerProperties(config), new ByteArraySerializer(), new ByteArraySerializer());
    KafkaConsumer<byte[], byte[]> consumer =
        new KafkaConsumer<>(
            consumerProperties(config), new ByteArrayDeserializer(), new ByteArrayDeserializer());
    IcebergSilverWriter silver = new IcebergSilverWriter(catalog, 1, config.silverIndexMaxKeys());
    BatchProcessor processor =
        new BatchProcessor(
            new EnvelopeParser(
                new ConfluentAvroDecoder(
                    new SchemaRegistrySchemaLookup(
                        config.schemaRegistry(), HttpClient.newHttpClient()))),
            new IcebergBronzeWriter(catalog, 1),
            silver,
            new DlqRouter(producer, Clock.systemUTC()),
            metrics,
            config.topicTables(),
            Clock.systemUTC());
    TableMaintenance maintenance =
        new TableMaintenance(
            catalog,
            silver,
            metrics,
            LakehouseTables.all().stream().map(TableDefinition::identifier).toList(),
            1,
            config.compactionMinFiles(),
            config.snapshotMaxAge(),
            Clock.systemUTC());
    SinkLoop loop =
        new SinkLoop(
            consumer,
            config.topics(),
            processor,
            metrics,
            config.maxPollRecords(),
            config.flushInterval(),
            duration -> Thread.sleep(duration.toMillis()),
            Clock.systemUTC(),
            maintenance::run);
    Thread loopThread = new Thread(loop, "cdc-sink-loop");
    // Bind the port before consuming, so a port conflict cannot leave a loop without metrics.
    MetricsServer server =
        new MetricsServer(
            config.metricsPort(),
            registry,
            () -> loopThread.isAlive() && loop.healthy(MAX_POLL_SILENCE));
    loopThread.start();
    return new CdcSinkApplication(catalog, producer, registry, loop, loopThread, server);
  }

  /**
   * The port of {@code /metrics} and {@code /health}.
   *
   * @return the bound port
   */
  public int metricsPort() {
    return metricsServer.port();
  }

  /**
   * Waits for the poll loop to end (after {@link #close()} or a fatal error).
   *
   * @param timeout longest wait
   * @return {@code true} if the loop has ended
   * @throws InterruptedException if interrupted while waiting
   */
  public boolean awaitTermination(Duration timeout) throws InterruptedException {
    loopThread.join(timeout.toMillis());
    return !loopThread.isAlive();
  }

  /** Requests the end of the loop after the batch in progress. Returns at once. */
  public void stop() {
    stopRequested = true;
    loop.stop();
  }

  /**
   * Whether the loop was asked to end.
   *
   * @return {@code false} if it ended, or will end, only because of a fatal error
   */
  public boolean stopRequested() {
    return stopRequested;
  }

  /** Stops consuming after the batch in progress, then releases every resource. */
  @Override
  public void close() throws IOException {
    stop();
    try {
      loopThread.join(TimeUnit.SECONDS.toMillis(30));
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    } finally {
      metricsServer.close();
      producer.close(Duration.ofSeconds(10));
      registry.close();
      catalog.close();
    }
  }

  static Map<String, String> catalogProperties(SinkConfig config) {
    Map<String, String> properties = new HashMap<>();
    properties.put(CatalogProperties.URI, config.icebergRestUri().toString());
    properties.put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO");
    properties.put("s3.endpoint", config.s3Endpoint().toString());
    properties.put("s3.path-style-access", "true");
    properties.put("s3.access-key-id", config.s3AccessKeyId());
    properties.put("s3.secret-access-key", config.s3SecretAccessKey());
    properties.put("client.region", config.s3Region());
    return properties;
  }

  static Properties consumerProperties(SinkConfig config) {
    Properties properties = new Properties();
    properties.putAll(config.kafkaSecurity());
    properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
    properties.put(ConsumerConfig.GROUP_ID_CONFIG, config.groupId());
    properties.put(ConsumerConfig.CLIENT_ID_CONFIG, APPLICATION);
    properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    properties.put(
        ConsumerConfig.MAX_POLL_RECORDS_CONFIG, Integer.toString(config.maxPollRecords()));
    properties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    // Debezium creates its topics (3 partitions); a subscription must never create them first with
    // the broker defaults. The short metadata age picks new topics up within seconds.
    properties.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
    properties.put(ConsumerConfig.METADATA_MAX_AGE_CONFIG, "5000");
    return properties;
  }

  static Properties producerProperties(SinkConfig config) {
    Properties properties = new Properties();
    properties.putAll(config.kafkaSecurity());
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
    properties.put(ProducerConfig.CLIENT_ID_CONFIG, APPLICATION + "-dlq");
    properties.put(ProducerConfig.ACKS_CONFIG, "all");
    properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    return properties;
  }

  static void ensureDlqTopic(SinkConfig config) {
    Properties properties = new Properties();
    properties.putAll(config.kafkaSecurity());
    properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
    properties.put(AdminClientConfig.CLIENT_ID_CONFIG, APPLICATION + "-admin");
    try (Admin admin = Admin.create(properties)) {
      NewTopic topic =
          new NewTopic(DlqRouter.DLQ_TOPIC, DLQ_PARTITIONS, (short) config.dlqReplicationFactor())
              .configs(
                  Map.of("min.insync.replicas", Integer.toString(config.dlqMinInsyncReplicas())));
      admin.createTopics(List.of(topic)).all().get(60, TimeUnit.SECONDS);
    } catch (ExecutionException failure) {
      if (!(failure.getCause() instanceof TopicExistsException)) {
        throw new IllegalStateException("cannot create " + DlqRouter.DLQ_TOPIC, failure.getCause());
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(
          "interrupted while creating " + DlqRouter.DLQ_TOPIC, interrupted);
    } catch (java.util.concurrent.TimeoutException timeout) {
      throw new IllegalStateException("timed out creating " + DlqRouter.DLQ_TOPIC, timeout);
    }
  }
}
