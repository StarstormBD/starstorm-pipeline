# One image per pipeline module, chosen with the MODULE build argument (ERD §6.5). Owner: Omar.
#
# Build the jars on the host first:  sbt assembly
# docker-compose.yml sets MODULE for each service and the command that starts it:
#   Spark jobs (streaming, batch):            spark-submit --master local[*] --class <Main> /app/app.jar
#   JVM services (producer, enricher, explainer):  java -cp /app/app.jar <Main>
#
# Keep the Spark version equal to sparkVersion in build.sbt.
FROM apache/spark:3.5.5-scala2.12-java17-ubuntu

ARG MODULE
USER root
RUN if [ -z "$MODULE" ]; then echo "Set the MODULE build argument (producer, streaming, batch, enricher or explainer)" >&2; exit 1; fi \
 && mkdir -p /app/checkpoints /app/data \
 && chown -R spark:spark /app
WORKDIR /app
COPY --chown=spark:spark modules/${MODULE}/target/scala-2.12/${MODULE}.jar /app/app.jar
USER spark

# The command comes from docker-compose.yml, not from the Spark image's Kubernetes entrypoint.
ENTRYPOINT []
