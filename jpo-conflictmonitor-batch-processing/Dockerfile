# ---- Build stage ----
# Base images are pinned by digest for reproducible builds; update the digests deliberately
FROM eclipse-temurin:21-jdk@sha256:a23dfdaf46f0fed2a5332565fe504fc02cfe0149ca68f6a58722ab96020cf68d AS build
WORKDIR /home

ARG MAVEN_GITHUB_TOKEN_NAME
ARG MAVEN_GITHUB_TOKEN
ARG MAVEN_GITHUB_ORG

ENV MAVEN_GITHUB_TOKEN_NAME=$MAVEN_GITHUB_TOKEN_NAME
ENV MAVEN_GITHUB_TOKEN=$MAVEN_GITHUB_TOKEN
ENV MAVEN_GITHUB_ORG=$MAVEN_GITHUB_ORG

COPY ./pom.xml      .
COPY ./settings.xml .
COPY ./src          ./src/
COPY ./mvnw         .
COPY ./.mvn         ./.mvn/
RUN chmod +x ./mvnw

# Cache dependencies
RUN ./mvnw -s settings.xml dependency:go-offline -B

# Build
RUN ./mvnw -s settings.xml package -DskipTests -B

# ---- Runtime stage ----
FROM eclipse-temurin:21-jre@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b
WORKDIR /home

# OS security updates come from a pinned Ubuntu archive snapshot, so builds are reproducible.
# Bump UBUNTU_SNAPSHOT deliberately to pick up newer fixes.
ARG UBUNTU_SNAPSHOT=20261214T000000Z
RUN apt-get update --snapshot ${UBUNTU_SNAPSHOT} && \
    apt-get upgrade -y --snapshot ${UBUNTU_SNAPSHOT} && \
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