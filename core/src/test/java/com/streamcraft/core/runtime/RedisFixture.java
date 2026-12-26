package com.streamcraft.core.runtime;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/** Minimal RESP2 endpoint for exercising real Jedis requests over loopback. */
public final class RedisFixture implements AutoCloseable {
    private final ServerSocket server;
    private final FutureTask<Void> worker;
    private final List<List<String>> commands = new CopyOnWriteArrayList<>();

    public RedisFixture(Function<List<String>, String> respond) throws IOException {
        server = new ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"));
        worker = new FutureTask<>(() -> {
            while (!server.isClosed()) {
                try (Socket socket = server.accept()) {
                    socket.setSoTimeout(5000);
                    InputStream input = new BufferedInputStream(socket.getInputStream());
                    while (hasCommand(input)) {
                        int count = Integer.parseInt(line(input));
                        List<String> request = new ArrayList<>();
                        for (int i = 0; i < count; i++) {
                            int size = Integer.parseInt(line(input).substring(1));
                            request.add(new String(input.readNBytes(size), UTF_8));
                            line(input);
                        }
                        String reply = "+OK\r\n";
                        if (!request.get(0).equalsIgnoreCase("CLIENT")) {
                            commands.add(List.copyOf(request));
                            reply = respond.apply(request);
                        }
                        socket.getOutputStream().write(reply.getBytes(UTF_8));
                    }
                } catch (IOException error) {
                    if (!server.isClosed()) {
                        throw error;
                    }
                }
            }
            return null;
        });
        Thread thread = new Thread(worker, "redis-fixture");
        thread.setDaemon(true);
        thread.start();
    }

    public ObjectNode config() {
        return new ObjectMapper().createObjectNode().put("host", "127.0.0.1").put("port", server.getLocalPort());
    }

    public List<List<String>> commands() {
        return List.copyOf(commands);
    }

    public static String bulk(String value) {
        return value == null ? "$-1\r\n" : "$" + value.getBytes(UTF_8).length + "\r\n" + value + "\r\n";
    }

    public static String array(String... values) {
        StringBuilder reply = new StringBuilder("*" + values.length + "\r\n");
        for (String value : values) {
            reply.append(bulk(value));
        }
        return reply.toString();
    }

    private static boolean hasCommand(InputStream input) throws IOException {
        // A client closing between complete commands can send an RST instead of EOF on Windows.
        try {
            return input.read() == '*';
        } catch (java.net.SocketException disconnected) {
            return false;
        }
    }

    private static String line(InputStream input) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        for (int b = input.read(); b != '\r'; b = input.read()) {
            if (b == -1) {
                throw new EOFException();
            }
            bytes.write(b);
        }
        if (input.read() != '\n') {
            throw new IOException("Invalid Redis command line.");
        }
        return bytes.toString(UTF_8);
    }

    @Override
    public void close() throws Exception {
        server.close();
        worker.get(6, TimeUnit.SECONDS);
    }
}
