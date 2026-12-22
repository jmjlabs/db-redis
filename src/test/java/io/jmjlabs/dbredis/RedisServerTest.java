package io.jmjlabs.dbredis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.jmjlabs.dbredis.demo.DemoEngine;
import io.jmjlabs.dbredis.net.RedisTcpServer;
import java.io.BufferedInputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RedisServerTest {

    @Test
    void supportsDataStructuresTtlExpiryMultiExecAndAofReplay() {
        AtomicLong clock = new AtomicLong(1_000_000L);
        RedisStore store = new RedisStore(clock::get);
        RedisStore.ClientContext ctx = new RedisStore.ClientContext();

        // SET with PX + NX
        assertEquals(RespValue.ok(), store.execute(ctx, List.of("SET", "ephemeral", "v1", "PX", "500", "NX")));
        assertEquals(RespValue.NullReply.INSTANCE, store.execute(ctx, List.of("SET", "ephemeral", "v2", "NX")));
        assertEquals(RespValue.bulk("v1"), store.execute(ctx, List.of("GET", "ephemeral")));

        // Sorted Set ordering by score then lexicographical tie-break
        store.execute(ctx, List.of("ZADD", "scores", "50", "bob", "90", "alice", "50", "adam"));
        RespValue zrange = store.execute(ctx, List.of("ZRANGE", "scores", "0", "1"));
        assertEquals("1) \"adam\"\n2) \"bob\"", RespCodec.formatPretty(zrange));

        // MULTI / EXEC atomic queue
        assertEquals(RespValue.ok(), store.execute(ctx, List.of("MULTI")));
        assertEquals(new RespValue.SimpleString("QUEUED"), store.execute(ctx, List.of("LPUSH", "jobs", "a", "b")));
        assertEquals(new RespValue.SimpleString("QUEUED"), store.execute(ctx, List.of("HSET", "cfg", "env", "prod")));
        RespValue execRes = store.execute(ctx, List.of("EXEC"));
        assertTrue(execRes instanceof RespValue.ArrayReply ar && ar.elements().size() == 2);

        // Advance clock past 500ms -> ephemeral key expires lazily on GET!
        clock.addAndGet(600L);
        assertEquals(RespValue.NullReply.INSTANCE, store.execute(ctx, List.of("GET", "ephemeral")));

        // Replay AOF at t=1_000_600 -> persistent keys survive, expired key expires cleanly!
        RedisStore recovered = new RedisStore(clock::get);
        recovered.replayAof(store.aofBytes());
        RedisStore.ClientContext ctx2 = new RedisStore.ClientContext();
        assertEquals(RespValue.bulk("prod"), recovered.execute(ctx2, List.of("HGET", "cfg", "env")));
        assertEquals(RespValue.num(3L), recovered.execute(ctx2, List.of("ZCARD", "scores")));
        assertEquals(RespValue.NullReply.INSTANCE, recovered.execute(ctx2, List.of("GET", "ephemeral")));
    }

    @Test
    void servesConcurrentClientsOverLiveTcpWithDiskAofPersistence(@TempDir Path tmp) throws Exception {
        Path aofFile = tmp.resolve("appendonly.aof");

        int boundPort;
        try (RedisTcpServer srv = new RedisTcpServer(0, aofFile, new RedisStore())) {
            srv.start();
            boundPort = srv.port();

            try (Socket sock = new Socket("127.0.0.1", boundPort);
                    OutputStream out = sock.getOutputStream();
                    BufferedInputStream in = new BufferedInputStream(sock.getInputStream())) {
                // Pipeline 3 commands in one TCP write
                out.write(RespCodec.encodeCommand(List.of("HELLO", "3")));
                out.write(RespCodec.encodeCommand(List.of("SET", "persist:key", "durable-2026")));
                out.write(RespCodec.encodeCommand(List.of("INCRBY", "persist:cnt", "42")));
                out.flush();

                assertTrue(RespCodec.decode(in) instanceof RespValue.MapReply);
                assertEquals(RespValue.ok(), RespCodec.decode(in));
                assertEquals(RespValue.num(42L), RespCodec.decode(in));
            }
        }

        // Restart server pointing at the same AOF file and confirm state recovered!
        try (RedisTcpServer srv2 = new RedisTcpServer(0, aofFile, new RedisStore())) {
            srv2.start();
            try (Socket sock = new Socket("127.0.0.1", srv2.port());
                    OutputStream out = sock.getOutputStream();
                    BufferedInputStream in = new BufferedInputStream(sock.getInputStream())) {
                out.write(RespCodec.encodeCommand(List.of("GET", "persist:key")));
                out.write(RespCodec.encodeCommand(List.of("GET", "persist:cnt")));
                out.flush();

                assertEquals(RespValue.bulk("durable-2026"), RespCodec.decode(in));
                assertEquals(RespValue.bulk("42"), RespCodec.decode(in));
            }
        }
    }

    @Test
    void demoEngineDispatchesAndFormatsKeyspace() {
        DemoEngine eng = new DemoEngine();
        String json = eng.dispatchJson("{\"script\":\"SET k v PX 1000\",\"proto\":\"3\"}");
        assertTrue(json.contains("\"ok\":true"));
        assertTrue(DemoEngine.runCliDemo().contains("Recovered Keys:"));
    }
}
