package com.jusmore.kafka;

public class ConsumerMain {

  static void main() {
    String bootStrapServers = "host.docker.internal:9092";
    String groupId = "orders-prcessor-v1";
    String topic = "advice-topic";

    // Max. 256 gleichzeitige Virtual-Thread-Worker über alle zugewiesenen Partitionen
    VirtualThreadKafkaConsumer vtConsumer = new VirtualThreadKafkaConsumer(
          bootStrapServers, topic, groupId, 256
    );
    // Sauberes Beenden bei SIGTERM / Ctrl+C
    Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().unstarted(() -> {
      System.out.println("Stoppe VirtualThreadKafkaConsumer...");
      try {
        vtConsumer.close();
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }));
    Thread consumerThread = Thread.ofPlatform()
          .name("kafka-consumer-poll")
          .start(vtConsumer);

    try {
      consumerThread.join();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      try {
        vtConsumer.close();
      } catch (Exception ex) {
        throw new RuntimeException(ex);
      }
    }

  }
}
