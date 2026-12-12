package com.dm8.cdc.platform.service;

import java.net.InetAddress;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Bounded DNS lookups used when two configured names may refer to the same database endpoint. */
final class EndpointAddresses {
    private static final int MAX_ENTRIES = 256;
    private static final long TTL_MS = 60_000;
    private static final long NEGATIVE_TTL_MS = 5_000;
    private static final ThreadPoolExecutor DNS =
            new ThreadPoolExecutor(2, 2, 30, TimeUnit.SECONDS, new ArrayBlockingQueue<>(32), runnable -> {
                var thread = new Thread(runnable, "cdc-endpoint-dns");
                thread.setDaemon(true);
                return thread;
            });

    private record Entry(long expiresAt, CompletableFuture<Set<InetAddress>> result) {}

    private static final LinkedHashMap<String, Entry> CACHE = new LinkedHashMap<>(32, 0.75f, true);

    static {
        DNS.allowCoreThreadTimeOut(true);
    }

    private EndpointAddresses() {}

    static boolean overlap(String left, String right) {
        var a = resolve(left);
        var b = resolve(right);
        try {
            var addresses = a.thenCombine(b, (first, second) -> first.stream().anyMatch(second::contains));
            return addresses.get(1000, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
            return false;
        }
    }

    private static synchronized CompletableFuture<Set<InetAddress>> resolve(String host) {
        String name = host.strip().toLowerCase(Locale.ROOT);
        long now = System.currentTimeMillis();
        var cached = CACHE.get(name);
        if (cached != null && cached.expiresAt() > now) return cached.result();
        var result = new CompletableFuture<Set<InetAddress>>();
        CACHE.put(name, new Entry(now + TTL_MS, result));
        if (CACHE.size() > MAX_ENTRIES) CACHE.remove(CACHE.keySet().iterator().next());
        try {
            DNS.execute(() -> {
                Set<InetAddress> addresses;
                try {
                    addresses = Set.copyOf(java.util.Arrays.asList(InetAddress.getAllByName(name)));
                } catch (java.net.UnknownHostException | SecurityException e) {
                    addresses = Set.of();
                }
                result.complete(addresses);
                if (addresses.isEmpty()) shortenNegativeEntry(name, result);
            });
        } catch (java.util.concurrent.RejectedExecutionException e) {
            result.complete(Set.of());
            shortenNegativeEntry(name, result);
        }
        return result;
    }

    private static synchronized void shortenNegativeEntry(String name, CompletableFuture<Set<InetAddress>> result) {
        var current = CACHE.get(name);
        if (current != null && current.result() == result)
            CACHE.put(name, new Entry(System.currentTimeMillis() + NEGATIVE_TTL_MS, result));
    }
}
