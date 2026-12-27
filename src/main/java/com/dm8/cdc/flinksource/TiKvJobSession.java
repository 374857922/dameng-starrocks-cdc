package com.dm8.cdc.flinksource;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.flink.api.common.JobID;
import org.tikv.common.HostMapping;
import org.tikv.common.TiConfiguration;
import org.tikv.common.TiSession;
import org.tikv.common.codec.Codec;
import org.tikv.common.codec.CodecDataOutput;
import org.tikv.common.util.ChannelFactory;
import org.tikv.kvproto.Cdcpb.ChangeDataRequest;
import org.tikv.shade.com.google.protobuf.ByteString;
import org.tikv.shade.io.grpc.CallOptions;
import org.tikv.shade.io.grpc.ClientCall;
import org.tikv.shade.io.grpc.ForwardingClientCall;
import org.tikv.shade.io.grpc.ManagedChannel;
import org.tikv.shade.io.grpc.MethodDescriptor;

/** One PD client and connection pool per Flink job in this TaskManager. Each source owns its CDC stream. */
final class TiKvJobSession extends TiSession {
    private static final Map<JobID, TiKvJobSession> SESSIONS = new HashMap<>();
    private final JobID job;
    private final ChannelFactory channels;
    private int users;

    private TiKvJobSession(JobID job, TiConfiguration config) {
        super(config);
        this.job = job;
        ChannelFactory pool = super.getChannelFactory();
        channels = new ChannelFactory(config.getMaxFrameSize(), config.getKeepaliveTime(),
                config.getKeepaliveTimeout(), config.getIdleTimeout()) {
            @Override
            public ManagedChannel getChannel(String address, HostMapping mapping) {
                return new CdcChannel(pool.getChannel(address, mapping));
            }
        };
    }

    static TiKvJobSession acquire(JobID job, TiConfiguration config) {
        synchronized (SESSIONS) {
            var session = SESSIONS.computeIfAbsent(job, id -> new TiKvJobSession(id, config));
            session.users++;
            return session;
        }
    }

    @Override
    public void close() throws Exception {
        synchronized (SESSIONS) {
            if (--users > 0) return;
            SESSIONS.remove(job);
        }
        super.close();
    }

    @Override
    public ChannelFactory getChannelFactory() {
        return channels;
    }

    // RegionCDCClient 3.7 uses raw keys for both local region filtering and the wire request. TiKV
    // expects memcomparable keys on the wire. Raw table IDs can parse as valid but unrelated ranges.
    static ByteString encodeBound(ByteString raw) {
        if (raw.isEmpty()) return raw;
        var out = new CodecDataOutput();
        Codec.BytesCodec.writeBytes(out, raw.toByteArray());
        return out.toByteString();
    }

    private static final class CdcChannel extends ManagedChannel {
        private final ManagedChannel channel;

        CdcChannel(ManagedChannel channel) {
            this.channel = channel;
        }

        @Override
        public <Req, Resp> ClientCall<Req, Resp> newCall(MethodDescriptor<Req, Resp> method, CallOptions options) {
            return new ForwardingClientCall.SimpleForwardingClientCall<>(channel.newCall(method, options)) {
                @Override
                @SuppressWarnings("unchecked")
                public void sendMessage(Req message) {
                    if (message instanceof ChangeDataRequest request) {
                        message = (Req) request.toBuilder()
                                .setStartKey(encodeBound(request.getStartKey()))
                                .setEndKey(encodeBound(request.getEndKey()))
                                .build();
                    }
                    super.sendMessage(message);
                }
            };
        }

        @Override
        public String authority() {
            return channel.authority();
        }

        @Override
        public ManagedChannel shutdown() {
            return channel.shutdown();
        }

        @Override
        public ManagedChannel shutdownNow() {
            return channel.shutdownNow();
        }

        @Override
        public boolean isShutdown() {
            return channel.isShutdown();
        }

        @Override
        public boolean isTerminated() {
            return channel.isTerminated();
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            return channel.awaitTermination(timeout, unit);
        }
    }
}
