# Build context: extracted datasyncpilot-runtime.zip/datasyncpilot (not repository root).
ARG JAVA_IMAGE=eclipse-temurin:21-jdk-noble
FROM ${JAVA_IMAGE}
ARG DSP_EDITION=full
ENV CDC_IMAGE_EDITION=${DSP_EDITION}
WORKDIR /opt/datasyncpilot
RUN groupadd -g 10001 datasync && useradd -u 10001 -g 10001 -M -s /usr/sbin/nologin datasync \
    && mkdir -p /var/lib/datasyncpilot /opt/datasyncpilot/vendor /opt/datasyncpilot/inbox \
    && touch /var/lib/datasyncpilot/.volume-owner \
    && chown -R 10001:10001 /var/lib/datasyncpilot /opt/datasyncpilot/inbox
COPY target/flink-cdc-pipeline-connector-dameng-3.7.0-SNAPSHOT.jar target/
COPY target/runtime-libs/ target/runtime-libs/
COPY target/capture-worker/ target/capture-worker/
COPY deploy/container-entrypoint.sh deploy/container-entrypoint.sh
COPY deploy/legacy.security deploy/legacy.security
RUN chmod -R a+rX /opt/datasyncpilot/target && chmod 0555 deploy/container-entrypoint.sh && chmod 0444 deploy/legacy.security
ENV CDC_CONNECTOR_DIR=/opt/datasyncpilot/vendor CDC_CAPTURE_WORKER_DIR=/opt/datasyncpilot/target/capture-worker CDC_INBOX_ROOT=/opt/datasyncpilot/inbox
USER 10001:10001
ENTRYPOINT ["/opt/datasyncpilot/deploy/container-entrypoint.sh"]
CMD ["master"]
