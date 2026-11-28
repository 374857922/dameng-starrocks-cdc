package com.dm8.cdc.connector.debezium;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Runs the blocking pipe reader outside the Flink mailbox. */
final class DirectCaptureSession implements AutoCloseable {
    private final Process worker;
    private final DirectCaptureProtocol protocol;
    private final int frameLimit;
    private final int byteLimit;
    private final ArrayDeque<DirectCaptureProtocol.WireFrame> queue = new ArrayDeque<>();
    private final Thread pump;
    private CompletableFuture<Void> availability = new CompletableFuture<>();
    private int queuedBytes;
    private IOException failure;
    private boolean closed;

    DirectCaptureSession(Process worker, int frameLimit, int byteLimit) {
        if (frameLimit <= 0 || byteLimit <= 0) throw new IllegalArgumentException("Capture limits must be positive");
        this.worker = worker;
        this.frameLimit = frameLimit;
        this.byteLimit = byteLimit;
        this.protocol = new DirectCaptureProtocol(
                new BufferedReader(new InputStreamReader(worker.getInputStream(), StandardCharsets.UTF_8)),
                new BufferedWriter(new OutputStreamWriter(worker.getOutputStream(), StandardCharsets.UTF_8)));
        pump = new Thread(this::readLoop, "dm8-debezium-output");
        pump.setDaemon(true);
        pump.start();
    }

    private void readLoop() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                var frame = protocol.read(byteLimit);
                if (frame.bytes() > byteLimit) throw new IOException("DM8 capture frame exceeds queue byte limit");
                synchronized (this) {
                    while (!closed && (queue.size() >= frameLimit || frame.bytes() > byteLimit - queuedBytes)) {
                        wait();
                    }
                    if (closed) return;
                    queue.addLast(frame);
                    queuedBytes += frame.bytes();
                    availability.complete(null);
                }
            }
        } catch (IOException | RuntimeException e) {
            synchronized (this) {
                if (!closed) {
                    failure = new IOException("DM8 capture worker output failed", e);
                    availability.complete(null);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    synchronized DirectCaptureProtocol.Frame poll() throws IOException {
        if (failure != null) throw failure;
        var frame = queue.pollFirst();
        if (frame == null) {
            if (!closed && availability.isDone()) availability = new CompletableFuture<>();
            return null;
        }
        queuedBytes -= frame.bytes();
        notifyAll();
        return frame.frame();
    }

    synchronized CompletableFuture<Void> isAvailable() {
        return availability;
    }

    synchronized int queuedBytes() {
        return queuedBytes;
    }

    // Delivery and checkpoint methods are called only by the Flink mailbox.
    void markDelivered(DirectCaptureProtocol.Frame frame) throws IOException {
        protocol.markDelivered(frame);
    }

    DirectCaptureProtocol.Position snapshot(long checkpointId) {
        return protocol.snapshot(checkpointId);
    }

    boolean notifyCompleted(long checkpointId) throws IOException {
        return protocol.notifyCompleted(checkpointId);
    }

    void notifyAborted(long checkpointId) {
        protocol.notifyAborted(checkpointId);
    }

    @Override
    public void close() throws InterruptedException {
        synchronized (this) {
            if (closed) return;
            closed = true;
            queue.clear();
            queuedBytes = 0;
            notifyAll();
            availability.complete(null);
        }
        pump.interrupt();
        worker.destroy();
        try {
            if (!worker.waitFor(3, TimeUnit.SECONDS)) worker.destroyForcibly();
        } finally {
            if (worker.isAlive()) worker.destroyForcibly();
        }
        pump.join(1000);
    }
}
