package com.jusmore.kafka;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.OutputStream;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.fail;

@Testcontainers(disabledWithoutDocker = true)
class VirtualThreadKafkaConsumerIntegrationTest {

  @Container
  private static final KafkaContainer KAFKA =
        new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.0"));

  @Test
  @ResourceLock(Resources.SYSTEM_OUT)
  void consumesPreexistingRecordsAndCommitsOnGracefulShutdown() throws Exception {
    String id = UUID.randomUUID().toString();
    String topic = "consumer-test-" + id;
    String group = "consumer-group-" + id;
    TopicPartition partition = new TopicPartition(topic, 0);

    Properties adminProperties = new Properties();
    adminProperties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
    adminProperties.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
    adminProperties.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "20000");

    try (Admin admin = Admin.create(adminProperties)) {
      admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
            .all().get(20, TimeUnit.SECONDS);

      Properties producerProperties = new Properties();
      producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
      producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
      producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
      producerProperties.put(ProducerConfig.ACKS_CONFIG, "all");
      producerProperties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000");
      producerProperties.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "20000");
      producerProperties.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");

      Set<String> expectedLines = new HashSet<>();
      long expectedNextOffset = -1;
      try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProperties)) {
        for (int i = 0; i < 4; i++) {
          String key = "key-" + id + "-" + i;
          String value = "value-" + id + "-" + i;
          RecordMetadata metadata = producer.send(new ProducerRecord<>(topic, 0, key, value))
                .get(20, TimeUnit.SECONDS);
          expectedLines.add("Verarbeitet: " + topic + "-0 offset " + metadata.offset()
                + " key " + key + " value " + value);
          expectedNextOffset = metadata.offset() + 1;
        }
      }

      PrintStream originalOut = System.out;
      try (ProcessingOutput output = new ProcessingOutput(topic, expectedLines)) {
        System.setOut(output);
        try {
          try (ConsumerRunner runner = new ConsumerRunner(KAFKA.getBootstrapServers(), topic, group)) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
            while (!output.await(200, TimeUnit.MILLISECONDS)) {
              runner.failIfExited();
              if (System.nanoTime() >= deadline) {
                fail("Timed out waiting for all records; observed " + output.lines());
              }
            }
            runner.stop();
          }
        } finally {
          System.setOut(originalOut);
        }

        assertEquals(expectedLines.size(), output.lines().size(), "Unexpected or duplicate processing");
        assertEquals(expectedLines, new HashSet<>(output.lines()));
      }

      Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(group)
            .partitionsToOffsetAndMetadata().get(20, TimeUnit.SECONDS);
      assertNotNull(committed.get(partition), "Shutdown must commit the processed partition");
      assertEquals(expectedNextOffset, committed.get(partition).offset());
    }
  }

  private static final class ProcessingOutput extends PrintStream {
    private final String prefix;
    private final Set<String> remaining;
    private final List<String> lines = new ArrayList<>();
    private final CountDownLatch processed;

    private ProcessingOutput(String topic, Set<String> expected) {
      super(OutputStream.nullOutputStream(), true);
      prefix = "Verarbeitet: " + topic + "-";
      remaining = ConcurrentHashMap.newKeySet();
      remaining.addAll(expected);
      processed = new CountDownLatch(expected.size());
    }

    @Override
    public synchronized void println(String line) {
      if (line.startsWith(prefix)) {
        lines.add(line);
        if (remaining.remove(line)) {
          processed.countDown();
        }
      }
    }

    private boolean await(long timeout, TimeUnit unit) throws InterruptedException {
      return processed.await(timeout, unit);
    }

    private synchronized List<String> lines() {
      return List.copyOf(lines);
    }
  }

  private static final class ConsumerRunner implements AutoCloseable {
    private final VirtualThreadKafkaConsumer consumer;
    private final FutureTask<Void> result;
    private final Thread worker;
    private boolean stopped;

    private ConsumerRunner(String bootstrapServers, String topic, String group) throws Exception {
      consumer = new VirtualThreadKafkaConsumer(bootstrapServers, topic, group, 4);
      // The production shutdown path does not close its KafkaConsumer if no offsets exist.
      Field field = VirtualThreadKafkaConsumer.class.getDeclaredField("kafkaConsumer");
      field.setAccessible(true);
      KafkaConsumer<?, ?> client = (KafkaConsumer<?, ?>) field.get(consumer);
      result = new FutureTask<>(() -> {
        try {
          consumer.run();
        } finally {
          client.close(Duration.ofSeconds(5));
        }
        return null;
      });
      worker = new Thread(result, "kafka-integration-consumer");
      worker.setDaemon(true);
      worker.start();
    }

    private void failIfExited() throws Exception {
      if (result.isDone()) {
        result.get();
        fail("Consumer exited before all records were processed");
      }
    }

    private void stop() throws Exception {
      if (!stopped) {
        stopped = true;
        try {
          if (!result.isDone()) {
            consumer.close();
          }
        } finally {
          awaitWorker();
        }
      }
    }

    private void awaitWorker() throws Exception {
      boolean interrupted = Thread.interrupted();
      AssertionError failure = null;
      try {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(100);
        while (true) {
          try {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
              throw new TimeoutException();
            }
            result.get(remaining, TimeUnit.NANOSECONDS);
            break;
          } catch (InterruptedException e) {
            interrupted = true;
          } catch (TimeoutException e) {
            worker.interrupt();
            failure = new AssertionError("Consumer did not stop within the timeout", e);
            break;
          } catch (ExecutionException e) {
            failure = new AssertionError("Consumer worker failed", e.getCause());
            break;
          }
        }

        deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (worker.isAlive() && System.nanoTime() < deadline) {
          try {
            TimeUnit.NANOSECONDS.timedJoin(worker, deadline - System.nanoTime());
          } catch (InterruptedException e) {
            interrupted = true;
          }
        }
        if (worker.isAlive()) {
          throw new AssertionError("Consumer thread did not exit", failure);
        }
        if (failure != null) {
          throw failure;
        }
        if (interrupted) {
          throw new InterruptedException("Interrupted while stopping the consumer");
        }
      } finally {
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
      }
    }

    @Override
    public void close() throws Exception {
      stop();
    }
  }
}
