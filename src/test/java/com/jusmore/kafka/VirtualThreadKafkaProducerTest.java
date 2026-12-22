package com.jusmore.kafka;

import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.*;

public class VirtualThreadKafkaProducerTest {

  @Test
  void sendBatchAndWaitPublishesAllRecords() {
    var serializer = new StringSerializer();
    //autoComplete = true simuliert sofortige Broker-Acks
    var mockProducer = new MockProducer<>(true, serializer, serializer);

    try(var vtProducer = new VirtualThreadKafkaProducer(mockProducer,1)) {
      var items = List.of(
            new VirtualThreadKafkaProducer.KeyValue("key1", "value1"),
            new VirtualThreadKafkaProducer.KeyValue("key2", "value2"),
            new VirtualThreadKafkaProducer.KeyValue("key3", "value3")
      );

      var results = vtProducer.sendBatchAndWait("advice-topic", items);
      assertEquals(3, results.size());
      assertEquals(3, mockProducer.history().size());
      var publishedItems = mockProducer.history().stream()
            .map(record -> new VirtualThreadKafkaProducer.KeyValue(record.key(), record.value()))
            .sorted(Comparator.comparing(VirtualThreadKafkaProducer.KeyValue::key))
            .toList();
      assertEquals(items.stream()
            .sorted(Comparator.comparing(VirtualThreadKafkaProducer.KeyValue::key))
            .toList(), publishedItems);

    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  void sendAsyncPropagatesBrokerErrorAndRelease() {
    var serializer = new StringSerializer();
    var mockProducer = new MockProducer<>(false, serializer, serializer);

    try(var vtProducer = new VirtualThreadKafkaProducer(mockProducer,1)) {
      var future = vtProducer.sendAsync("advice-topic", "K1", "V1");

      //Kurz warten, bis Virtual thread send() aufgerufen hat
      assertTimeoutPreemptively(Duration.ofSeconds(1), () -> {
        while(mockProducer.history().size() < 1) {
          Thread.sleep(10);
        }
      });

      assertTrue(mockProducer.errorNext(new KafkaException("Simulierter Brokerfehler")));
      assertThrows(CompletionException.class, () -> future.join());

      var secondFuture = vtProducer.sendAsync("advice-topic", "K2", "V2");

      /*
      Wenn der zweite Datensatz nicht innerhalb von 2 Sekunden in mockProducer.history() erscheint, schlägt assertTimeoutPreemptively fehl – typischerweise mit einer JUnit-AssertionFailedError, nicht mit einer TimeoutException. Der Test bricht dann an dieser Stelle ab: completeNext() und secondFuture.join() werden nicht mehr ausgeführt. Der try-Block wird trotzdem verlassen und der close()-Aufruf ausgeführt.
Wichtig: Die 2 Sekunden begrenzen nur das Warten auf den Datensatz in history(). secondFuture selbst hat kein Timeout. Sobald der Datensatz angekommen ist, wird er mit completeNext() bestätigt; danach prüft join(), dass der Sendevorgang erfolgreich war. Falls die Bestätigung ausbleibt, könnte dieses join() unbegrenzt warten.
       */
      assertTimeoutPreemptively(Duration.ofSeconds(2), () -> {
        while(mockProducer.history().size() < 2) {
          Thread.sleep(10);
        }
      });

      assertTrue(mockProducer.completeNext());
      assertDoesNotThrow(() -> secondFuture.join());
    } catch (Exception e) {
      throw new RuntimeException(e);
    }

  }
}
