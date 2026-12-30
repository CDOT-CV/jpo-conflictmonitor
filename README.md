[![GitHub Release](https://img.shields.io/github/v/release/usdot-jpo-ode/jpo-conflictmonitor)](https://github.com/usdot-jpo-ode/jpo-conflictmonitor/releases) [![Docker Hub Build](https://github.com/usdot-jpo-ode/jpo-conflictmonitor/actions/workflows/dockerhub.yml/badge.svg?branch=develop)](https://github.com/usdot-jpo-ode/jpo-conflictmonitor/actions/workflows/dockerhub.yml?query=branch:develop) [![Tests](https://github.com/usdot-jpo-ode/jpo-conflictmonitor/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/usdot-jpo-ode/jpo-conflictmonitor/actions/workflows/ci.yml?query=branch:develop) [![Docker Pulls](https://img.shields.io/docker/pulls/usdotjpoode/jpo-conflictmonitor?label=Docker%20Pulls%20%28jpo-conflictmonitor%20releases%29)](https://hub.docker.com/r/usdotjpoode/jpo-conflictmonitor) [![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=usdot-jpo-ode_jpo-conflictmonitor\&metric=alert_status)](https://sonarcloud.io/project/overview?id=usdot-jpo-ode_jpo-conflictmonitor) [![License](https://img.shields.io/github/license/usdot-jpo-ode/jpo-conflictmonitor)](https://github.com/usdot-jpo-ode/jpo-conflictmonitor/blob/develop/LICENSE)


# jpo-conflictmonitor

The JPO Conflict Monitor is a real time validation system to verify corresponding SPAT, MAP and BSM messages. Validation is done by aggregating input messages, then performing appropriate analysis to establish and detect vehicle events for an intersection. Detected Events are published to Kafka Topics to be stored for further analysis. 

![alt text](docs/ConflictMonitorAnalysisProcess.svg "Conflict Monitor Analysis Process")

The conflict monitor is focused on validating messages (SPaT, MAP and BSM) against one another to develop a picture of what is happening at a given intersection. In particular, the conflict monitor is looking for state information which is not self consistent and is likely the function of incorrect message generation and broadcasting. The conflict monitor is not configurted to validate message structure, as this functionallity is performed by the jpo-geojsonconverter.

This repository also contains the [`jpo-conflictmonitor-batch-processing`](jpo-conflictmonitor-batch-processing/README.md) subproject; see [Usage Example](#usage-example) below for an introduction.

All stakeholders are invited to provide input to these documents. To provide feedback, we recommend that you create an "issue" in this repository (<https://github.com/usdot-jpo-ode/jpo-conflictmonitor/issues>). You will need a GitHub account to create an issue. If you don’t have an account, a dialog will be presented to you to create one at no cost.

---

<a name="toc"/>

## Table of Contents

1.  [Usage Example](#usage-example)
2.  [Configuration](#configuration)
3.  [Installation](#installation)
4.  [File Manifest](#file-manifest)
5.  [Development Setup](#development-setup)
6.  [Deployment](#deployment)
7.  [Contact Information](#contact-information)
8.  [Contributing](#contributing)
9.  [Maven Central](#maven-central)
<!--
#########################################
############# Usage Example #############
#########################################
 -->

<a name="usage-example"/>

## 1. Usage Example

The jpo-conflict monitor uses JSON encoded ODE BSM data, along with the processed SPaT and MAP messages from the geojsonconverter to validate intersection performance. Data is partitioned based upon the receiving device (generally the RSU at an intersection) to ensure scalable performance. In order to verify your jpo-conflictmonitor is functioning, you must run the jpo-ode, the jpo-geojsonconverter and the jpo-conflictmonitor and then send the jpo-ode raw ASN1 encoded MAP, SPaT and BSM data through the ODE to validate performance.

Follow the configuration section to properly configure and launch your jpo-ode, jpo-geojsonconverter, and jpo-conflictmonitor.

This repository also contains the [`jpo-conflictmonitor-batch-processing`](jpo-conflictmonitor-batch-processing/README.md) subproject, a separate, independently deployed Spring Boot application for scheduled/batch analyses that don't fit this real-time model — notably comparing processed SPaT data against controller event logs pulled from an [ATSPM](https://github.com/udotdevelopment/ATSPM) server. See its README for background, configuration, and deployment details; it is also referenced from the Configuration and Deployment sections below.

[Back to top](#toc)

<!--
#########################################
############# Configuration #############
#########################################
 -->

<a name="configuration"/>

## 2. Configuration

### System Requirements

Recommended machine specs running Docker to run the GeoJsonConverter:
-  Minimum RAM: 16 GB
-  Minimum storage space: 100 GB
-  Supported operating systems:
   -  Ubuntu 18.04 Linux (Recommended)
   -  Windows 10 Professional (Professional version required for Docker virtualization)
   -  OSX 10 Mojave

The ConflictMonitor software can run on most standard Window, Mac, or Linux based computers with
Pentium core processors. Performance of the software will be based on the computing power and available RAM in
the system.  Larger data flows can require much larger space requirements depending on the
amount of data being processed by the software. The JPO-ConflictMonitor software application was developed using the open source programming language Java. If running the JPO-ConflictMonitor outside of Docker, the application requires the Java 11 runtime environment.

### Software Prerequisites

The JPO-ConflictMonitor is a micro service that runs as an independent application within an existing Apache Kafka System. The JPO-conflictmonitor takes advantages of multiple data models defined in the jpo-geojsonconverter and jpoode. These are included into the Conflict Monitor as library references in maven, and images of these applications are spun up in the provided `docker-compose.yml`.

- Docker: <https://docs.docker.com/engine/installation/>
- Docker-Compose: <https://docs.docker.com/compose/install/>

### Tips and Advice

#### Configuration

Set deployment values such as the Kafka broker address through environment variables. Configure individual
processing modules in the application's resource configuration. For Docker Compose, rename `sample.env` to
`.env` and configure the [jpo-utils environment file](jpo-utils/sample.env) as well. Keep both `.env` files out
of source control.

#### Kafka Streams

| Setting | Default | Purpose |
| --- | --- | --- |
| `CM_STREAMS_CONFIG_NUM_STREAM_THREADS` | `4` | Default number of stream workers per standalone topology per instance. |
| `CM_INTERSECTION_EVENT_NUM_STREAM_THREADS` | `10` | Worker count per instance for `intersectionEvent` in the bundled override. |
| `streams.config.topologies` | `intersectionEvent` override | Overrides worker counts for named Conflict Monitor topologies. |
| `CM_STREAMS_CONFIG_STATE_DIR` | `/var/lib/ode/kafka-streams` on Linux, `C:/temp/ode` on Windows, Kafka Streams default elsewhere | Local state directory. Give each application instance its own writable directory. |
| `CM_STREAMS_CONFIG_CLEANUP_ON_STOP` | `false` | Set to `true` to delete local state on graceful shutdown. The next start may need to restore the state from Kafka. |

Reusing local state after container replacement requires persistent storage. Docker Compose mounts a separate
named volume for each Conflict Monitor service at `CM_STREAMS_CONFIG_STATE_DIR`. Keep cleanup disabled to
reuse the state. `docker compose down` keeps the volumes, and `docker compose down --volumes` removes them.

These settings configure Kafka Streams' `num.stream.threads`. **A positive count for a listed topology takes precedence over the shared default.**
To use four workers for `intersectionEvent`, set `CM_INTERSECTION_EVENT_NUM_STREAM_THREADS=4`.
To customize other topologies, edit the list in [application.yaml](jpo-conflictmonitor/src/main/resources/application.yaml)
or supply a complete override list in external configuration.

```yaml
streams:
  config:
    topologies:
      - topology: intersectionEvent
        threads: 4
```

For containers, mount the YAML at `/etc/conflictmonitor/streams-overrides.yaml` and set
`SPRING_CONFIG_ADDITIONAL_LOCATION=file:/etc/conflictmonitor/streams-overrides.yaml`.
[Spring Boot external configuration](https://docs.spring.io/spring-boot/reference/features/external-config.html)

#### RocksDB

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `ROCKSDB_TOTAL_OFF_HEAP_MEMORY` | 128 MiB | Shared block cache capacity in bytes. |
| `ROCKSDB_INDEX_FILTER_BLOCK_RATIO` | `0.1` | Fraction of the block cache reserved for high-priority index and filter blocks. |
| `ROCKSDB_TOTAL_MEMTABLE_MEMORY` | 64 MiB | Shared write-buffer budget in bytes, accounted for within the block cache. |
| `ROCKSDB_BLOCK_SIZE` | 4 KiB | Data block size in bytes. |
| `ROCKSDB_N_MEMTABLES` | `2` | Maximum number of write buffers per column family. |
| `ROCKSDB_MEMTABLE_SIZE` | 16 MiB | Size of an individual write buffer in bytes. |
| `ROCKSDB_MAX_MANIFEST_FILE_SIZE` | 16 MiB | Metadata rotation threshold in bytes. Set to `0` to use the RocksDB default. Rotation preserves Kafka Streams state retention. |

RocksDB preallocates 64 KiB per manifest to reduce disk usage across local stores.

#### Deployment guides

Docker builds on corporate networks may encounter DNS resolution failures. The `jpo-utils` submodule provides
shared services including Kafka, Kafka Connect, and MongoDB.

| Topic | Guide |
| --- | --- |
| Docker | [Docker setup](docker.md), [Docker on Windows](https://github.com/usdot-jpo-ode/jpo-ode/wiki/Docker-management) |
| Kafka | [Local Kafka configuration](docker/kafka/README.md), [ODE Kafka guide](https://github.com/usdot-jpo-ode/jpo-ode/blob/dev/kafka.md) |
| Companion projects | [GeoJSON Converter](https://raw.githubusercontent.com/usdot-jpo-ode/jpo-geojsonconverter/develop/README.md), [JPO Utils](https://github.com/usdot-jpo-ode/jpo-utils) |
| Batch processing | [Batch processing configuration](jpo-conflictmonitor-batch-processing/README.md#configuration) and [usage example](#usage-example). This subproject uses its own `application.yaml` and environment variables, including the `CM_ATSPM_CLIENT_*` and `CM_DATABASE_NAME` settings in the root `sample.env`. |

[Back to top](#toc)

<!--
########################################
############# Installation #############
########################################
 -->

<a name="installation"/>

## 3. Installation

The following instructions describe the minimal procedure to fetch, build, and run the main ConflictMonitor application.

#### Step 0

If running on Windows, please make sure that your global git config is set up to not convert end-of-line characters during checkout.

Disable `git core.autocrlf` (One Time Only)

```bash
git config --global core.autocrlf false
```

Enable Long Filepaths for Git
```bash
git config core.longpaths true
```

#### Step 1 - Download the Source Code

Note: if you intend to run the entire ConflictVisualizer system, you should instead start with [step 1 of the ConflictVisualizer Installation Guide](https://github.com/usdot-jpo-ode/jpo-conflictvisualizer?tab=readme-ov-file#1-initialize-and-update-submodules) before returning to step 2 below.

The jpo-conflictmonitor software system consists of the following modules hosted in separate Github repositories:

|Name|Visibility|Description|
|----|----------|-----------|
|[jpo-conflictmonitor](https://github.com/usdot-jpo-ode/jpo-conflictmonitor)|public|Contains the public components of the application code.|
|[jpo-geojsonconverter](https://github.com/usdot-jpo-ode/jpo-geojsonconverter)|public|Contains the public classes and libraries of the jpo-geojsonconverter used in the Conflict Monitor.|
|[jpo-ode](https://github.com/usdot-jpo-ode/jpo-ode)|public|Contains the public classes and libraries of the jpo-ode used in the Conflict Monitor.|
|[jpo-utils](https://github.com/usdot-jpo-ode/jpo-utils)|public|Contains the shared dependencies for jpo repositories|

You may download the stable, default of the Conflict Monitor and jpo-utils repositories run the following command:

```bash
git clone --recurse-submodules https://github.com/usdot-jpo-ode/jpo-conflictmonitor.git
```

Once you have these repositories obtained, you are ready to build and deploy the application.

#### Step 2 - Build and run jpo-conflictmonitor application

**Notes:**
- Docker builds may fail if you are on a corporate network due to DNS resolution errors.
- In order for Docker to automatically read the environment variable file, you must rename it from `sample.env` to `.env`. **This file will contain private keys, do not put add it to version control.**. A copy of the `sample.env` file must be created in [jpo-utils](jpo-utils/sample.env) in order for the base applications (kafka, mongo, etc.) to start up correctly
- The MongoDB keyfile should be randomized for each deployment. To Create a new keyfile run the following: `openssl rand -base64 32` and then set the `MONGO_DB_KEYFILE_STRING` environmental variable to its value.
**

Navigate to the root directory of the jpo-conflictmonitor project and run the following command:

```bash
docker-compose up --build -d
docker-compose ps
```

To bring down the services and remove the running containers run the following command:

```bash
docker-compose down
```
For a fresh restart, run:

```bash
docker-compose down
docker-compose up --build -d
docker-compose ps
```

To completely rebuild from scratch, run:

```bash
docker-compose down
docker-compose rm -fvs
docker-compose up --build -d
docker-compose ps
```

## Environment variables

### Purpose & Usage

- The DOCKER_HOST_IP environment variable is used to communicate with the bootstrap server that the instance of Kafka is running on.

### Values
In order to utilize Confluent Cloud:

- DOCKER_HOST_IP must be set to the bootstrap server address (excluding the port)

[Back to top](#toc)
	
<!--
#########################################
############# File Manifest #############
#########################################
 -->

<a name="file-manifest"/>

## 4. File Manifest

This section outlines the software technology stacks of the GeoJsonConverter.

### Containerization and Management

- [Docker](https://www.docker.com/)
- [Docker-Compose](https://docs.docker.com/compose/)

### Messaging

- [Kafka](https://kafka.apache.org/)

### ODE Code

- [Java](https://openjdk.java.net/)
- [Maven](https://maven.apache.org/)
- [Spring Boot](http://spring.io/projects/spring-boot)
- [Logback](https://logback.qos.ch/)
- [SNMP4J](https://www.snmp4j.org/)
- [JUnit](https://junit.org)
- [JMockit](http://jmockit.github.io/)

### Batch Processing Code

The `jpo-conflictmonitor-batch-processing` subproject (see [Usage Example](#usage-example)) is also a Java/Maven/Spring Boot application, but queries MongoDB and an [ATSPM](https://github.com/udotdevelopment/ATSPM) server directly over HTTP rather than participating in the Kafka topology. See its [README](jpo-conflictmonitor-batch-processing/README.md) for details.

[Back to top](#toc)

<!--
#############################################
############# Development Setup #############
#############################################
 -->

<a name="development-setup"/>

## 5. Development Setup

### Integrated Development Environment (IDE)

Install the IDE of your choice:

* Eclipse: [https://eclipse.org/](https://eclipse.org/)
* STS: [https://spring.io/tools/sts/all](https://spring.io/tools/sts/all)
* IntelliJ: [https://www.jetbrains.com/idea/](https://www.jetbrains.com/idea/)

### Continuous Integration

GitHub Actions workflows in [.github/workflows](.github/workflows):

- `ci.yml`: runs the Sonar analysis with unit tests for both projects, and the `maven-verify` job, which runs the Maven Central release build of `jpo-conflictmonitor` without signing or uploading.
- `docker.yml`: builds the Docker images on pull requests.
- `dockerhub.yml`: builds and pushes the `usdotjpoode/jpo-conflictmonitor` and `usdotjpoode/jpo-conflictmonitor-batch-processing` images, only in the usdot-jpo-ode repository.
- `maven-publish-release.yml` and `maven-publish-snapshot.yml`: publish the `jpo-conflictmonitor` jar to Maven Central.  See [Maven Central](#maven-central).

[Back to top](#toc)

<a name="deployment"/>

## 6. Deployment

Deployment of resources is largely managed through [docker compose profiles](https://docs.docker.com/reference/compose-file/profiles/). The available profiles are described in the Conflict Monitor [sample.env](sample.env) as well as in the JPO Utils [sample.env](jpo-utils/sample.env)

The `jpo-conflictmonitor-batch-processing` subproject is deployed as its own container, via `docker-compose-batch.yml` or the root `docker-compose.yml`'s `cm_batch` profile (also included in `all`/`cm_full`/`cm_release`). See its [README](jpo-conflictmonitor-batch-processing/README.md#running) for details.

[Back to top](#toc)

<!--
###############################################
############# Contact Information #############
###############################################
 -->

<a name="contact-information"/>
## 7. Contact Information

Contact the developers of the GeoJsonConverter application by submitting a [Github issue](https://github.com/usdot-jpo-ode/jpo-geojsonconverter/issues).

### License information

Licensed under the Apache License, Version 2.0 (the "License"); you may not use this
file except in compliance with the License.
You may obtain a copy of the License at <http://www.apache.org/licenses/LICENSE-2.0>
Unless required by applicable law or agreed to in writing, software distributed under
the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either expressed or implied. See the License for the specific language governing
permissions and limitations under the [License](http://www.apache.org/licenses/LICENSE-2.0).

[Back to top](#toc)

<!--
########################################
############# Contributing #############
########################################
 -->

<a name="contributing"/>

## 8. Contributing

Please read our [contributing guide](docs/contributing_guide.md) to learn about our development process, how to propose pull requests and improvements, and how to build and test your changes to this project.

### Source Repositories - GitHub

- Main repository on GitHub (public)
	- <https://github.com/usdot-jpo-ode/jpo-conflictmonitor>
- USDOT GeoJsonConverter on Github (public)
	- <https://github.com/usdot-jpo-ode/jpo-geojsonconverter>
- USDOT ITS JPO ODE on Github (public)
	- <https://github.com/usdot-jpo-ode/jpo-ode>


[Back to top](#toc)

<!--
#########################################
############# Maven Central #############
#########################################
 -->

<a name="maven-central"></a>

## 9. Maven Central

The `jpo-conflictmonitor` library is published to Maven Central the same way as the jpo-ode
libraries, with the same workflows, version scheme and GitHub settings.  The jpo-ode README's
[Maven Central](https://github.com/CDOT-CV/jpo-ode/blob/develop/README.md#maven-central) section describes them; this section covers what is specific
to jpo-conflictmonitor.  Only the `jpo-conflictmonitor` module is published; the
`jpo-conflictmonitor-batch-processing` and `test-message-sender` projects are not.

### Use as a Maven Dependency

The `jpo-conflictmonitor` library is deployed to Maven Central.  Each organization that maintains
this repository publishes under its own groupId.  The badges show the latest version each publisher
has released and the latest snapshot; a badge shows "not found" until that publisher has published
one.

| Publisher | groupId | Release | Snapshot |
|-----------|---------|---------|----------|
| [USDOT JPO ODE](https://github.com/usdot-jpo-ode/jpo-conflictmonitor) | `io.github.usdot-jpo-ode` | [![Maven Central](https://img.shields.io/maven-central/v/io.github.usdot-jpo-ode/jpo-conflictmonitor?label=release)](https://central.sonatype.com/artifact/io.github.usdot-jpo-ode/jpo-conflictmonitor) | ![Snapshot](https://img.shields.io/maven-metadata/v?metadataUrl=https%3A%2F%2Fcentral.sonatype.com%2Frepository%2Fmaven-snapshots%2Fio%2Fgithub%2Fusdot-jpo-ode%2Fjpo-conflictmonitor%2Fmaven-metadata.xml&label=snapshot) |
| [CDOT](https://github.com/CDOT-CV/jpo-conflictmonitor) | `io.github.cdot-cv` | [![Maven Central](https://img.shields.io/maven-central/v/io.github.cdot-cv/jpo-conflictmonitor?label=release)](https://central.sonatype.com/artifact/io.github.cdot-cv/jpo-conflictmonitor) | ![Snapshot](https://img.shields.io/maven-metadata/v?metadataUrl=https%3A%2F%2Fcentral.sonatype.com%2Frepository%2Fmaven-snapshots%2Fio%2Fgithub%2Fcdot-cv%2Fjpo-conflictmonitor%2Fmaven-metadata.xml&label=snapshot) |
| [Neaera Consulting](https://github.com/neaeraconsulting/jpo-conflictmonitor) | `com.neaeraconsulting` | [![Maven Central](https://img.shields.io/maven-central/v/com.neaeraconsulting/jpo-conflictmonitor?label=release)](https://central.sonatype.com/artifact/com.neaeraconsulting/jpo-conflictmonitor) | ![Snapshot](https://img.shields.io/maven-metadata/v?metadataUrl=https%3A%2F%2Fcentral.sonatype.com%2Frepository%2Fmaven-snapshots%2Fcom%2Fneaeraconsulting%2Fjpo-conflictmonitor%2Fmaven-metadata.xml&label=snapshot) |

The example below uses `io.github.usdot-jpo-ode`; substitute the groupId of the publisher you want,
and replace `VERSION` with a version from its badge.  Add the library to the `dependencies` element
in the consumer's `pom.xml`:

```xml
<dependencies>
  <dependency>
    <groupId>io.github.usdot-jpo-ode</groupId>
    <artifactId>jpo-conflictmonitor</artifactId>
    <version>VERSION</version>
  </dependency>
</dependencies>
```

The published jar is a plain library jar with the Conflict Monitor's classes, not the Spring Boot
executable jar that the Docker image runs.

Versions published before the move to Maven Central used the groupId `usdot.jpo.ode` and were
published to GitHub Packages.  Projects that used them need to update the groupId, and they no
longer need GitHub Packages credentials.

The library depends on GeoTools (`org.geotools:gt-main`), which is published to the OSGeo
repository rather than Maven Central.  The published pom declares the OSGeo repository, but builds
that ignore repositories from dependency poms, such as those behind a mirror, need it in the
consumer's `pom.xml` or the mirror:

```xml
<repositories>
  <repository>
    <id>osgeo</id>
    <name>OSGeo Release Repository</name>
    <url>https://repo.osgeo.org/repository/release/</url>
    <snapshots>
      <enabled>false</enabled>
    </snapshots>
  </repository>
</repositories>
```

To consume snapshots, also add the Central Portal snapshot repository, as shown in the jpo-ode
README's [Use as a Maven Dependency](https://github.com/CDOT-CV/jpo-ode/blob/develop/README.md#use-as-a-maven-dependency), and use the `-SNAPSHOT`
version shown in the Snapshot badge.

When built from source, the library uses the groupId `io.github.usdot-jpo-ode` regardless of which
fork the source comes from.  The published pom is flattened: it lists its dependencies with
resolved versions and doesn't refer to the Spring Boot parent pom.

#### Dependency versions in Spring Boot applications

The library is built with Kafka 3.9, but Spring Boot 4.1 manages Kafka 4.2.  A Spring Boot
application's dependency management takes precedence over the versions in the published pom, so
the application has to set its Kafka version to match.  Use the `kafka.streams.version` value from
[jpo-conflictmonitor/pom.xml](jpo-conflictmonitor/pom.xml) for the release you consume.

If the application's parent is `spring-boot-starter-parent`, override the property:

```xml
<properties>
  <kafka.version>3.9.2</kafka.version>
</properties>
```

If the application imports `spring-boot-dependencies` instead, declare the Kafka versions in its
own `dependencyManagement`, which takes precedence over imported BOMs:

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>org.apache.kafka</groupId>
      <artifactId>kafka-clients</artifactId>
      <version>3.9.2</version>
    </dependency>
    <dependency>
      <groupId>org.apache.kafka</groupId>
      <artifactId>kafka-streams</artifactId>
      <version>3.9.2</version>
    </dependency>
    <!-- spring-boot-dependencies import follows -->
  </dependencies>
</dependencyManagement>
```

Spring Boot 4.1 already manages the Jackson versions that the library, jpo-geojsonconverter and the
jpo-ode libraries need.  An application on Spring Boot 4.0 has to raise its Jackson versions, as
described in the jpo-ode README's
[Jackson versions in Spring Boot applications](https://github.com/CDOT-CV/jpo-ode/blob/develop/README.md#jackson-versions-in-spring-boot-applications).

### Publishing to Maven Central

The `Publish JAR to the Maven Central Repository` workflows work the same way as the jpo-ode's.
The jpo-ode README's [Publishing to Maven Central](https://github.com/CDOT-CV/jpo-ode/blob/develop/README.md#publishing-to-maven-central) describes the
workflows and tags, and its subsections cover [version numbers](https://github.com/CDOT-CV/jpo-ode/blob/develop/README.md#version-numbers),
[variables and secrets](https://github.com/CDOT-CV/jpo-ode/blob/develop/README.md#variables-and-secrets) and
[release approvals](https://github.com/CDOT-CV/jpo-ode/blob/develop/README.md#release-approvals).  The differences in this repository are:

* The version is set in one place, [jpo-conflictmonitor/pom.xml](jpo-conflictmonitor/pom.xml).
  For a release, `jpogeojsonconverter.version` must also be a released version of the
  jpo-geojsonconverter; the release workflow fails otherwise.  `jpogeojsonconverter.group.id`
  selects whose jpo-geojsonconverter the build uses.
* Tags use the `jpo-conflictmonitor-` prefix, such as `jpo-conflictmonitor-4.1.0` for a release
  and `jpo-conflictmonitor-4.1.0-SNAPSHOT1` for a snapshot.  A fork uses a name for the fork as the
  prefix instead, such as `cdot-4.1.0`.
* The `maven-central-release` and `maven-central-snapshot` environments and their secrets belong to
  each repository, so they have to be set up in this repository as well as in the jpo-ode and
  jpo-geojsonconverter, along with the `MAVEN_CENTRAL_PUBLISH` variable.  An organization that
  already publishes the jpo-ode can reuse its namespace, Central Portal token and signing key.
* Store the four publishing secrets only in the environments, not as repository or organization
  secrets.  The callers pass all secrets to the publish job with `secrets: inherit`, which is how
  the job receives the environment's secrets, but it also means a repository or organization secret
  is used when the environment doesn't define one.  Repository and organization secrets can also be
  read by other workflows without approval.

[Back to top](#toc)
