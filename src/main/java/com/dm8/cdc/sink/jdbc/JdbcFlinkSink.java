package com.dm8.cdc.sink.jdbc;

import java.io.IOException;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.cdc.common.event.Event;

/**
 * Flink 2.2 {@link Sink} writing Flink CDC 3.7.0 {@link Event}s to RDBMS targets.
 *
 * <p>This writer commits JDBC transactions itself and does not participate in a
 * checkpoint-coordinated two-phase commit. Primary-key UPSERTs are replay-safe for
 * the same event order, but this sink does not provide end-to-end exactly-once
 * delivery; keyless tables may receive duplicate rows after recovery.
 */
public class JdbcFlinkSink implements Sink<Event> {
    private static final long serialVersionUID = 1L;

    private final JdbcSinkConfig config;

    public JdbcFlinkSink(JdbcSinkConfig config) {
        this.config = config;
    }

    @Override
    public SinkWriter<Event> createWriter(WriterInitContext context) throws IOException {
        var writer = new JdbcEventSinkWriter(config, context.getProcessingTimeService());
        String jobId = context.metricGroup().getAllVariables().get("<job_id>");
        writer.bindJob(jobId);
        JdbcSinkObservations.opened(jobId, writer);
        var metrics = context.metricGroup().addGroup("datasyncpilotJdbc");
        metrics.gauge("bufferedBytes", () -> writer.statistics().bufferedBytes());
        metrics.gauge("peakBufferedBytes", () -> writer.statistics().peakBufferedBytes());
        metrics.gauge("bufferedEvents", () -> writer.statistics().bufferedEvents());
        metrics.gauge("committedEvents", () -> writer.statistics().committedEvents());
        metrics.gauge("committedBatches", () -> writer.statistics().committedBatches());
        metrics.gauge("retries", () -> writer.statistics().retries());
        metrics.gauge("flushFailures", () -> writer.statistics().flushFailures());
        metrics.gauge("lastFlushMillis", () -> writer.statistics().lastFlushMillis());
        metrics.gauge("maxFlushMillis", () -> writer.statistics().maxFlushMillis());
        return writer;
    }
}
