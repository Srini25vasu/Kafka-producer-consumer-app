package com.jusmore.kafka;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;


import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class VirtualThreadKafkaConsumer implements Runnable, AutoCloseable {

  private final KafkaConsumer<String, String> kafkaConsumer;
  private final String topic;
  private final ExecutorService executorService;
  /*
  Ein Semaphore ist eine java Synchronisationsklasse aus dem Paket java.util.concurrent, die
  die über einen Zähler für Geneihmigungen begrenzt, wie viele Threads gleichzeitig die
  gemeinsame genutzte Resource zugegreifen werden dürfen
   */
  private final Semaphore concurrencyLimiter;
  private final ConcurrentHashMap<TopicPartition, PartitionOffsetTracker> trackers = new ConcurrentHashMap<>();
  private final AtomicBoolean isRunning = new AtomicBoolean(true);

  public VirtualThreadKafkaConsumer(
        String bootstrapServers,
        String topic,
        String groupId,
        int maxConcurrentRecords
  ) {
    Properties properties = new Properties();
    properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    properties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
    properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    /*
    ConsumerConfig.MAX_POLL_RECORDS_CONFIG is a Java constant in Apache Kafka with the value "max.poll.records"
     that specifies the maximum number of messages (records) returned by a single call to poll().
     */
    properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "200");

    this.kafkaConsumer = new KafkaConsumer<>(properties);
    this.topic = topic;
    this.executorService = Executors.newVirtualThreadPerTaskExecutor();
    this.concurrencyLimiter = new Semaphore(maxConcurrentRecords);
  }


  @Override
  public void close() throws Exception {
    isRunning.set(false);
    /*
    KafkaConsumer.wakeup() is a method in Apache Kafka that allows another thread to safely interrupt a blocking call
    to poll() by throwing a WakeupException.It is the standard way to cleanly terminate a consumer loop during shutdown.
     */
    kafkaConsumer.wakeup();
  }

  @Override
  public void run() {
    kafkaConsumer.subscribe(List.of(topic), new RebalanceHandler());
    try {
      while (isRunning.get()) {
        ConsumerRecords<String, String> records = kafkaConsumer.poll(Duration.ofMillis(100));
        for (ConsumerRecord<String, String> record: records) {
          TopicPartition topicPartition = new TopicPartition(record.topic(), record.partition());
          PartitionOffsetTracker tracker = trackers.computeIfAbsent(topicPartition, tp -> {
            return new PartitionOffsetTracker();
          });
          tracker.markInFlight(record.offset());
          concurrencyLimiter.acquire();
          executorService.submit(() -> {
            try {
              processRecord(record);
              tracker.markCompleted(record.offset());
            } catch (InterruptedException ex) {
              // In Produktion: Retry-Topic / Dead-Letter-Queue (DLQ) anbinden
              System.err.printf("Fehler bei %s-%d offset %d: %s%n",
                    record.topic(), record.partition(), record.offset(), ex.getMessage());
            } finally {
              concurrencyLimiter.release();
            }
          });
        }
      }
    } catch (WakeupException e) {
      if(isRunning.get()) {
        throw e;
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      shutdownConsumerAndWorkers();
    }
  }

  private void processRecord(ConsumerRecord<String, String> record) throws InterruptedException {
    Thread.sleep(1000);
    System.out.println(String.format("Verarbeitet: %s-%d offset %d key %s value %s",
          record.topic(), record.partition(), record.offset(), record.key(), record.value()));
  }

  private void commitCompletedOffsetsAsync() {
    Map<TopicPartition, OffsetAndMetadata> toCommit = collectCommittableOffsets();
    if(!toCommit.isEmpty()) {
      kafkaConsumer.commitAsync(toCommit, (offsets, exception) -> {
        if(exception != null) {
          System.err.println("Fehler beim Commit der Offsets: " + exception.getMessage());
        } else {
          System.out.println("Offsets erfolgreich committet: " + offsets);
        }
      });
    }
  }

  private Map<TopicPartition, OffsetAndMetadata> collectCommittableOffsets() {
    Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
    for(Map.Entry<TopicPartition, PartitionOffsetTracker> entry: trackers.entrySet()) {
      Long nextOffset = entry.getValue().drainCommittableNextOffset();
      if(nextOffset != null) {
        offsets.put(entry.getKey(), new OffsetAndMetadata(nextOffset));
      }
    }
    return offsets;
  }

  private void shutdownConsumerAndWorkers() {
    executorService.shutdown();
    try {
      if(!executorService.awaitTermination(30, TimeUnit.SECONDS)) {
        executorService.shutdown();
      }
    } catch(InterruptedException ex) {
      executorService.shutdownNow();
      Thread.currentThread().interrupt();
    }
    Map<TopicPartition, OffsetAndMetadata> remaining = collectCommittableOffsets();
    if(!remaining.isEmpty()) {
      try {
        kafkaConsumer.commitSync(remaining);
      } finally {
        kafkaConsumer.close(Duration.ofSeconds(20));
      }
    }
  }

  private class RebalanceHandler implements ConsumerRebalanceListener {
    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
      Map<TopicPartition, OffsetAndMetadata> toCommit = new HashMap<>();
      for(TopicPartition partition: partitions) {
        PartitionOffsetTracker tracker = trackers.remove(partition);
        if(tracker != null) {
          Long nextOffset = tracker.drainCommittableNextOffset();
          if(nextOffset != null) {
            toCommit.put(partition, new OffsetAndMetadata(nextOffset));
          }
        }
      }
      if(!toCommit.isEmpty()) {
        kafkaConsumer.commitSync(toCommit);
      }
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
      for(TopicPartition partition: partitions) {
        trackers.putIfAbsent(partition, new PartitionOffsetTracker());
      }
    }
  }

  static final class PartitionOffsetTracker {
    private final NavigableSet<Long> inFlight = new TreeSet<>();
    private final Set<Long> completed = new HashSet<>();
    private long lastCommittedOffset = -1L;
    private long highestContiguousCompleted = -1L;

    synchronized void markInFlight(long offset) {
      inFlight.add(offset);
    }

    synchronized void markCompleted(long offset) {
      inFlight.remove(offset);
      completed.add(offset);
      Long minInFlight = inFlight.first();
      long boundary = (minInFlight != null) ? minInFlight : Long.MAX_VALUE;

      Iterator<Long> iterator = completed.iterator();
      while(iterator.hasNext()) {
        long doneOffset = iterator.next();
        if(doneOffset < boundary && doneOffset > highestContiguousCompleted) {
          highestContiguousCompleted = doneOffset;
          iterator.remove();
        } else if(doneOffset <= highestContiguousCompleted) {
          iterator.remove();
        }
      }
    }

    synchronized Long drainCommittableNextOffset() {
      if(highestContiguousCompleted > lastCommittedOffset) {
        lastCommittedOffset = highestContiguousCompleted;
        return lastCommittedOffset + 1;
      }
      return null;
    }
  }
}
