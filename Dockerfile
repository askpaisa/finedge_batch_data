# syntax=docker/dockerfile:1
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
RUN --mount=type=cache,target=/root/.m2 mvn -B -q dependency:go-offline
COPY src ./src
# Integration tests need PostgreSQL; they run in CI (mvn verify) before the image is built.
RUN --mount=type=cache,target=/root/.m2 mvn -B -q package -DskipTests

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S finedge && adduser -S finedge -G finedge
WORKDIR /app
COPY --from=build /src/target/finedge-ingestion-1.0.0.jar app.jar
USER finedge
EXPOSE 8080
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError"
# exec form so the JVM is PID 1 and receives SIGTERM (graceful shutdown)
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
