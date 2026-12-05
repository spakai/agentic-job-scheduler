package com.example.agenticjobscheduler.demo;

import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

public final class InteractiveDemoMain {
    private InteractiveDemoMain() { }

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault(
                "INTERACTIVE_DEMO_PORT", "8081"));
        if (port < 1 || port > 65_535) {
            throw new IllegalArgumentException("INTERACTIVE_DEMO_PORT must be a valid port");
        }
        Path projectRoot = Path.of(args.length == 0 ? "." : args[0])
                .toAbsolutePath().normalize();
        try (InteractiveDemoServer server = new InteractiveDemoServer(projectRoot, port)) {
            server.start();
            System.out.println("Interactive adaptive limiter demo: http://127.0.0.1:"
                    + server.address().getPort());
            CountDownLatch stopped = new CountDownLatch(1);
            Runtime.getRuntime().addShutdownHook(new Thread(stopped::countDown));
            stopped.await();
        }
    }
}
