# ---- Build stage ----
# Base image tags pin the non-breaking version line (Java 21, Ubuntu 26.04 "resolute") so
# rebuilds pick up Java updates and security fixes without breaking upgrades.
FROM eclipse-temurin:21-jdk-resolute AS build
WORKDIR /home

COPY ./pom.xml      .
COPY ./src          ./src/
COPY ./mvnw         .
COPY ./.mvn         ./.mvn/
RUN chmod +x ./mvnw

# Cache dependencies
RUN ./mvnw dependency:go-offline -B

# Build
RUN ./mvnw package -DskipTests -B

# ---- Runtime stage ----
FROM eclipse-temurin:21-jre-resolute
WORKDIR /home

# Apply OS security updates released since the base image was built.
RUN apt-get update && \
    apt-get upgrade -y && \
    rm -rf /var/lib/apt/lists/*

COPY --from=build /home/target/jpo-conflictmonitor-batch-processing-*.jar jpo-conflictmonitor-batch-processing.jar

ENTRYPOINT ["java", \
    "-jar", \
    "-Dlogback.configurationFile=/home/logback.xml", \
    "-XX:+UseG1GC", \
    "-XX:MaxGCPauseMillis=300", \
    "-XX:InitiatingHeapOccupancyPercent=45", \
    "-XX:MetaspaceSize=96m", \
    "-XX:MinMetaspaceFreeRatio=50", \
    "-XX:MaxMetaspaceFreeRatio=80", \
    "-XX:+ExplicitGCInvokesConcurrent", \
    "-XX:InitialRAMPercentage=5.0", \
    "-XX:MaxRAMPercentage=90.0", \
    "-XX:+ExitOnOutOfMemoryError", \
    "/home/jpo-conflictmonitor-batch-processing.jar"]