package com.jusmore.kafka;

import org.apache.kafka.clients.producer.RecordMetadata;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.IntStream;

public class ProducerSingle {
  static void main() {
    String bootstrapServers = "host.docker.internal:9092";
    String topic = "advice-topic";

    //Max 500 gleichzeitige In-Flight-Aufgaben über virtual threads
    try (VirtualThreadKafkaProducer producer = new VirtualThreadKafkaProducer(bootstrapServers, 500)) {
      List<CompletableFuture<RecordMetadata>> futures = IntStream.range(0, 20)
            .mapToObj(i -> {
              String key = "order-"+(i % 5);
              String value = "{\"orderId\":" + i + ",\"status\":\"CREATED\"}";
              return producer.sendAsync(topic, key, value)
                    .whenComplete((metadata, ex) -> {
                      if(ex != null) {
                        System.err.println("Error bei der Sendung der Nachricht mit key " + key + ": " + ex.getMessage());
                      } else {
                        System.out.println("Nachricht mit key " + key + " erfolgreich gesendet: " + metadata);
                      }
                    });

            }).toList();
      //Auf Abschluss aller Futures warten, bevor der try-with-resource Block schließt
      CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();

    } catch (Exception e) {
      throw new RuntimeException(e);
    }


  }
}
