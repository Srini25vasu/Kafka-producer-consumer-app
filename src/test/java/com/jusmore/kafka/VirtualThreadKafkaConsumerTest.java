package com.jusmore.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers(disabledWithoutDocker = true)
public class VirtualThreadKafkaConsumerTest {

  @Test
  void consumesMessagesAndShutdownCleanly() throws Exception {
    try (KafkaContainer kContainer = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.0"))) {
      kContainer.start();
      assertNotNull(kContainer.getBootstrapServers());
      String bootStrapServers = kContainer.getBootstrapServers();
      String topic = "advice-topic";

      Properties props = new Properties();
      props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootStrapServers);
      props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
      props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

      try(KafkaProducer<String, String> kafkaProducer = new KafkaProducer<>(props)) {
        for(int i=0; i < 10; i++) {
          kafkaProducer.send(new ProducerRecord<>(topic, "key-" + i, "value-" + i)).get(10, TimeUnit.SECONDS);
        }
      }

      var kafkaConsumer = new VirtualThreadKafkaConsumer(bootStrapServers, topic, "test-group", 5);

      Thread consumerThread = Thread.ofPlatform().start(kafkaConsumer);
      // Genug Zeit für poll, Virtual-Thread-Verarbeitung und Async-commit

      Thread.sleep(Duration.ofSeconds(3));
      kafkaConsumer.close();
      consumerThread.join(Duration.ofSeconds(15));
      assertFalse(consumerThread.isAlive(), "Consumer-Thread sollte sauber beenden");
      }
  }


}
