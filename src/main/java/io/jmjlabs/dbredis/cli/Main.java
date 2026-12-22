package io.jmjlabs.dbredis.cli;

import io.jmjlabs.dbredis.RedisStore;
import io.jmjlabs.dbredis.demo.DemoEngine;
import io.jmjlabs.dbredis.net.RedisTcpServer;
import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

public final class Main {
    private Main() {}

    public static void main(String[] args) {
        int port = 6379;
        Path aofPath = null;

        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            switch (a) {
                case "--demo", "-demo" -> {
                    System.out.print(DemoEngine.runCliDemo());
                    return;
                }
                case "--port", "-p" -> port = Integer.parseInt(args[++i]);
                case "--aof" -> aofPath = Path.of(args[++i]);
                default -> {
                    System.err.println("db-redis: unknown option " + a);
                    System.exit(2);
                }
            }
        }

        CountDownLatch stopLatch = new CountDownLatch(1);
        try (RedisTcpServer srv = new RedisTcpServer(port, aofPath, new RedisStore())) {
            srv.start();
            System.out.println("db-redis listening on 127.0.0.1:" + srv.port()
                    + (aofPath != null ? " (AOF: " + aofPath + ")" : ""));
            Runtime.getRuntime().addShutdownHook(new Thread(stopLatch::countDown));
            stopLatch.await();
        } catch (IOException | InterruptedException ex) {
            System.err.println("db-redis terminated: " + ex.getMessage());
            System.exit(1);
        }
    }
}
