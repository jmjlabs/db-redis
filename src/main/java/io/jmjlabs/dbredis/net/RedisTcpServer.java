package io.jmjlabs.dbredis.net;

import io.jmjlabs.dbredis.RedisException;
import io.jmjlabs.dbredis.RedisStore;
import io.jmjlabs.dbredis.RespCodec;
import io.jmjlabs.dbredis.RespValue;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public final class RedisTcpServer implements AutoCloseable {
    private final RedisStore store;
    private final ServerSocket serverSocket;
    private final ExecutorService clientPool;
    private final ScheduledExecutorService janitor;
    private final OutputStream aofStream;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public RedisTcpServer(int port, Path aofPath, RedisStore store) throws IOException {
        this.store = store;
        if (aofPath != null) {
            if (Files.exists(aofPath)) {
                store.replayAof(Files.readAllBytes(aofPath));
            }
            if (aofPath.getParent() != null) {
                Files.createDirectories(aofPath.getParent());
            }
            this.aofStream = Files.newOutputStream(aofPath, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            store.setAofSink(bytes -> {
                try {
                    synchronized (aofStream) {
                        aofStream.write(bytes);
                        aofStream.flush();
                    }
                } catch (IOException ignored) {
                    // logged at server boundary
                }
            });
        } else {
            this.aofStream = null;
        }

        this.serverSocket = new ServerSocket();
        this.serverSocket.setReuseAddress(true);
        this.serverSocket.bind(new InetSocketAddress("127.0.0.1", port));
        this.clientPool = Executors.newVirtualThreadPerTaskExecutor();
        this.janitor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "db-redis-ttl-janitor");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        janitor.scheduleAtFixedRate(store::purgeExpiredSweep, 250, 250, TimeUnit.MILLISECONDS);
        clientPool.submit(this::acceptLoop);
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    private void acceptLoop() {
        while (!closed.get()) {
            try {
                Socket sock = serverSocket.accept();
                sock.setTcpNoDelay(true);
                clientPool.submit(() -> handleClient(sock));
            } catch (IOException ex) {
                if (closed.get()) {
                    return;
                }
            }
        }
    }

    private void handleClient(Socket sock) {
        RedisStore.ClientContext ctx = new RedisStore.ClientContext();
        try (Socket s = sock;
                BufferedInputStream in = new BufferedInputStream(s.getInputStream(), 16384);
                BufferedOutputStream out = new BufferedOutputStream(s.getOutputStream(), 16384)) {
            while (!closed.get()) {
                RespValue req = RespCodec.decode(in);
                if (req == null) {
                    return;
                }
                List<String> args = extractArgs(req);
                if (args.isEmpty()) {
                    continue;
                }
                RespValue reply = store.execute(ctx, args);
                out.write(RespCodec.encode(reply, ctx.protoVersion()));
                if (in.available() == 0) {
                    out.flush();
                }
                if ("QUIT".equalsIgnoreCase(args.get(0))) {
                    out.flush();
                    return;
                }
            }
        } catch (IOException | RedisException ignored) {
            // client disconnected or sent malformed frame
        }
    }

    private static List<String> extractArgs(RespValue v) {
        if (!(v instanceof RespValue.ArrayReply arr)) {
            return List.of();
        }
        List<String> args = new ArrayList<>(arr.elements().size());
        for (RespValue el : arr.elements()) {
            if (el instanceof RespValue.BulkString bs) {
                args.add(bs.value());
            } else if (el instanceof RespValue.SimpleString ss) {
                args.add(ss.value());
            }
        }
        return args;
    }

    @Override
    public void close() throws IOException {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        janitor.shutdownNow();
        serverSocket.close();
        clientPool.shutdownNow();
        if (aofStream != null) {
            synchronized (aofStream) {
                aofStream.close();
            }
        }
    }
}
