FROM maven:3.9-eclipse-temurin-25 AS build

WORKDIR /app
COPY pom.xml .
COPY src src

RUN mvn clean package dependency:copy-dependencies -DskipTests -DincludeScope=runtime -DoutputDirectory=/app/target/dependency

FROM eclipse-temurin:25-jre-alpine

VOLUME /tmp

COPY --from=build /app/target/*.jar /app.jar
COPY --from=build /app/target/dependency /dependency
# Mit -cp statt -jar lässt sich die Main-Klasse frei wählen
ENTRYPOINT ["java", "-cp", "/app.jar:/dependency/*"]
CMD ["com.jusmore.kafka.ProducerSingle"]
