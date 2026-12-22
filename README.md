# Kafka Producer-Consumer

Dieses Projekt zeigt einfache Kafka-Produzenten und -Konsumenten in Java. Der asynchrone Produzent und der Konsument verwenden virtuelle Threads; der Konsument verarbeitet Nachrichten parallel und enthält einen Tracker für zusammenhängend abgeschlossene Offsets.

## Voraussetzungen

- JDK 25
- Apache Maven
- Ein erreichbarer Kafka-Broker unter `localhost:9092`
- Das Kafka-Topic `advice-topic` (oder aktivierte automatische Topic-Erstellung im Broker)

Broker-Adresse und Topic sind derzeit direkt in den Beispielklassen konfiguriert.

## Beispiele starten

Öffne das Projekt in einer Java-IDE und starte die jeweilige Main-Klasse:

- `com.jusmore.kafka.ProducerSingle` sendet 20 Beispielnachrichten an `advice-topic`. Die Nachrichten enthalten eine Order-ID und den Status `CREATED`.
- `com.jusmore.kafka.ConsumerMain` abonniert `advice-topic` mit der Consumer-Gruppe `orders-prcessor-v1`. Die Verarbeitung jeder Nachricht wird momentan durch eine Pause von einer Sekunde simuliert.

Der Broker muss laufen, bevor du die Beispiele startest. Produzent und Konsument können in getrennten Prozessen ausgeführt werden.

## Bauen und Tests ausführen

Im Projektverzeichnis (dort, wo sich `pom.xml` befindet):

```powershell
mvn clean test
mvn package
```

Die Tests verwenden JUnit Jupiter.

## Projektstruktur

- `VirtualThreadKafkaProducer` – Kafka-Produzent mit asynchronem Senden und virtuellen Threads.
- `ProducerSingle` – Beispiel zum Senden einzelner Nachrichten.
- `VirtualThreadKafkaConsumer` – Kafka-Konsument mit paralleler Verarbeitung und Offset-Tracker.
- `ConsumerMain` – startet das Konsumenten-Beispiel.
- `src/test/java` – Tests, unter anderem für den Offset-Tracker.
