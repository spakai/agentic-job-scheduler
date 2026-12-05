package com.example.agenticjobscheduler.demo;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public final class InteractiveDemoServer implements AutoCloseable {
    private static final int MAX_REQUEST_BYTES = 65_536;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Map<String, Resource> RESOURCES = Map.of(
            "/", new Resource("/interactive-demo/index.html", "text/html; charset=utf-8"),
            "/app.js", new Resource("/interactive-demo/app.js",
                    "application/javascript; charset=utf-8"),
            "/styles.css", new Resource("/interactive-demo/styles.css",
                    "text/css; charset=utf-8"));

    private final InteractiveDemoService service;
    private final HttpServer server;
    private final ExecutorService executor = Executors.newFixedThreadPool(
            4, runnable -> new Thread(runnable, "interactive-demo-http"));

    public InteractiveDemoServer(Path projectRoot, int port) throws IOException {
        service = new InteractiveDemoService(projectRoot);
        server = HttpServer.create(
                new InetSocketAddress(InetAddress.getByName("127.0.0.1"), port), 0);
        server.createContext("/", this::handle);
        server.setExecutor(executor);
    }

    public void start() {
        server.start();
    }

    public InetSocketAddress address() {
        return server.getAddress();
    }

    private void handle(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        String method = exchange.getRequestMethod();
        if ("GET".equals(method) && "/api/demo/state".equals(path)) {
            json(exchange, 200, service.snapshot());
            return;
        }
        if ("POST".equals(method) && "/api/demo/runs".equals(path)) {
            startRun(exchange);
            return;
        }
        if ("POST".equals(method) && "/api/demo/stop".equals(path)) {
            service.stop();
            json(exchange, 202, JSON.createObjectNode().put("status", "stopping"));
            return;
        }
        Resource resource = RESOURCES.get(path);
        if ("GET".equals(method) && resource != null) {
            serveResource(exchange, resource);
            return;
        }
        if (path.startsWith("/api/demo/")) {
            error(exchange, 405, "METHOD_NOT_ALLOWED", "Unsupported method");
            return;
        }
        error(exchange, 404, "NOT_FOUND", "Endpoint not found");
    }

    private void startRun(HttpExchange exchange) throws IOException {
        byte[] body;
        try (InputStream input = exchange.getRequestBody()) {
            body = input.readNBytes(MAX_REQUEST_BYTES + 1);
        }
        if (body.length > MAX_REQUEST_BYTES) {
            error(exchange, 413, "REQUEST_TOO_LARGE", "Request exceeds 64 KiB");
            return;
        }
        try {
            InteractiveDemoRequest request = InteractiveDemoRequest.decode(body);
            String runId = service.start(request);
            json(exchange, 202, JSON.createObjectNode()
                    .put("status", "starting")
                    .put("runId", runId));
        } catch (IllegalStateException failure) {
            error(exchange, 409, "RUN_ACTIVE", failure.getMessage());
        } catch (IllegalArgumentException failure) {
            error(exchange, 400, "INVALID_REQUEST", failure.getMessage());
        } catch (IOException failure) {
            error(exchange, 400, "MALFORMED_JSON", "Request body is not valid JSON");
        }
    }

    private static void serveResource(HttpExchange exchange, Resource resource)
            throws IOException {
        try (InputStream input = InteractiveDemoServer.class.getResourceAsStream(resource.path())) {
            if (input == null) {
                error(exchange, 500, "RESOURCE_MISSING", "Demo asset is unavailable");
                return;
            }
            byte[] content = input.readAllBytes();
            exchange.getResponseHeaders().set("Content-Type", resource.contentType());
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            exchange.sendResponseHeaders(200, content.length);
            try (var responseBody = exchange.getResponseBody()) {
                responseBody.write(content);
            }
        }
    }

    private static void error(HttpExchange exchange, int status, String code, String message)
            throws IOException {
        ObjectNode root = JSON.createObjectNode();
        root.putObject("error").put("code", code).put("message", message);
        json(exchange, status, root);
    }

    private static void json(HttpExchange exchange, int status, ObjectNode body)
            throws IOException {
        byte[] content;
        try {
            content = JSON.writeValueAsBytes(body);
        } catch (JsonProcessingException failure) {
            throw new IOException("Could not encode JSON response", failure);
        }
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, content.length);
        try (var responseBody = exchange.getResponseBody()) {
            responseBody.write(content);
        }
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
        service.close();
    }

    private record Resource(String path, String contentType) { }
}
