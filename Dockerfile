FROM eclipse-temurin:23-jdk as build

WORKDIR /app
COPY pom.xml .
COPY src src
COPY mvnw .
COPY .mvn -mvn

RUN chmod +x mvnw

RUN ./mvnw clean package -DskipTests

FROM eclipse-termurin:23-jdk-alpine

VOLUME /tmp

COPY --from=build /app/target/*.jar /app.jar
# Mit -cp statt -jar lässt sich die Main-Klasse frei wählen
ENTRYPOINT ["java", "-cp", "app.jar"]
CMD ["com.jusmore.kafka.ProducerSingle"]

