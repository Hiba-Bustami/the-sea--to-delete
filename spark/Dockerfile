# Part 1: compile the Scala code, run the tests, pack everything into one file, sea-within.jar.
FROM sbtscala/scala-sbt:eclipse-temurin-17.0.15_6_1.11.3_2.13.16 AS build
WORKDIR /build
COPY project/build.properties project/plugins.sbt project/
COPY build.sbt ./
RUN sbt update
COPY src src
RUN sbt test assembly

# Part 2: the container that really runs. It has Spark and only takes the jar from part 1.
FROM apache/spark:4.0.5-scala2.13-java17-ubuntu
USER root
RUN mkdir -p /checkpoints /results && chown spark:spark /checkpoints /results
USER spark
COPY --from=build /build/target/scala-2.13/sea-within.jar /opt/sea-within.jar
ENV CHECKPOINT_DIR=/checkpoints
# Most tasks wait for Kafka or MongoDB, so there are more task slots than cores.
CMD ["/opt/spark/bin/spark-submit", "--master", "local[12]", "--driver-memory", "2g", \
     "--class", "seawithin.StreamingApp", "/opt/sea-within.jar"]
