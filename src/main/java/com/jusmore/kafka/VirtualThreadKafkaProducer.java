package com.jusmore.kafka;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;


import java.util.List;
import java.util.Properties;
import java.util.concurrent.*;

public class VirtualThreadKafkaProducer implements AutoCloseable {
  private final Producer<String, String> kafkaProducer;
  private final ExecutorService executorService;
  private final Semaphore inFlightLimiter;

  public VirtualThreadKafkaProducer(
        String bootstrapServers, int maxInflight
  ) {
    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.ACKS_CONFIG, "all");
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    props.put(ProducerConfig.LINGER_MS_CONFIG, "5");
    props.put(ProducerConfig.BATCH_SIZE_CONFIG, Integer.toString(maxInflight));

    this.kafkaProducer = new KafkaProducer<>(props);
    this.executorService = Executors.newVirtualThreadPerTaskExecutor();
    this.inFlightLimiter = new Semaphore(100); // Limit to 100 in-flight messages
  }

  //paketprivat konstruktor für Tests z.B MockProducer

  VirtualThreadKafkaProducer(Producer<String, String> producer, int maxInflight) {
    this.kafkaProducer = producer;
    this.executorService = Executors.newVirtualThreadPerTaskExecutor();
    this.inFlightLimiter = new Semaphore(100);
  }

  public CompletableFuture<RecordMetadata> sendAsync(String topic, String key, String value) {
    return CompletableFuture.supplyAsync(() -> {
      try {
        inFlightLimiter.acquire();
        CompletableFuture<RecordMetadata> resultFuture = new CompletableFuture<>();
        ProducerRecord<String, String> producerRecord = new ProducerRecord<>(topic, key, value);
        kafkaProducer.send(producerRecord, (metadata, exception) -> {
          inFlightLimiter.release();
          if(exception != null) {
            resultFuture.completeExceptionally(exception);
          } else {
            resultFuture.complete(metadata);
          }
        });
        return resultFuture.join(); // Wait for the send to complete
      } catch (InterruptedException e) {
        inFlightLimiter.release();
        Thread.currentThread().interrupt();
        throw new CompletionException(e);
      } catch (RuntimeException e) {
        inFlightLimiter.release();
        throw e;
      }
    }, executorService);
  }

  public List<RecordMetadata> sendBatchAndWait(String topic, List<KeyValue> items) {
    List<CompletableFuture<RecordMetadata>> futures = items.stream()
          .map((item) -> sendAsync(topic, item.key(), item.value()))
          .toList();
    return futures.stream()
          .map(CompletableFuture::join)
          .toList();
  }


  @Override
  public void close() throws Exception {

  }

  static record KeyValue(String key, String value) {}
}
