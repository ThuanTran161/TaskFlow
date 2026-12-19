# Build the reactor with mvn clean verify before building any runtime target.
FROM eclipse-temurin:21-jre-alpine@sha256:5d7689f47d670aca766b9503a70bccc2d73b4eb9221ae8f714ae958313c4ce70 AS runtime
WORKDIR /app
USER 10001:10001
ENTRYPOINT ["java","-XX:MaxRAMPercentage=65","-cp","classes:lib/*"]

FROM runtime AS scheduler
COPY taskflow-scheduler/target/classes/ classes/
COPY taskflow-scheduler/target/lib/ lib/
CMD ["io.github.thuantran161.taskflow.scheduler.Scheduler"]

FROM runtime AS report-worker
COPY taskflow-examples/target/classes/ classes/
COPY taskflow-examples/target/lib/ lib/
ENV TASKFLOW_REPORT_DIR=/reports
CMD ["io.github.thuantran161.taskflow.examples.ReportWorker"]

FROM runtime AS api
COPY taskflow-server/target/classes/ classes/
COPY taskflow-server/target/lib/ lib/
ENV SERVER_ADDRESS=0.0.0.0
EXPOSE 8080
CMD ["io.github.thuantran161.taskflow.server.TaskFlowServer"]
