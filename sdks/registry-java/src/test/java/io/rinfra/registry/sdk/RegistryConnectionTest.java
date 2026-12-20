package io.rinfra.registry.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RegistryConnectionTest {
    private final ObjectMapper mapper = new ObjectMapper();

    private void send(Socket peer, Object message) throws IOException {
        byte[] bytes = mapper.writeValueAsBytes(message);
        DataOutputStream out = new DataOutputStream(peer.getOutputStream());
        out.writeInt(bytes.length);
        out.write(bytes);
        out.flush();
    }

    private JsonNode receive(Socket peer) throws IOException {
        DataInputStream in = new DataInputStream(peer.getInputStream());
        return mapper.readTree(in.readNBytes(in.readInt()));
    }

    @Test
    void silentGatewayDoesNotKeepClientConnected() throws Exception {
        try (ServerSocket gateway = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            gateway.setSoTimeout(5000);
            Registration reg = new Registration("one", List.of(new Endpoint("http", "localhost:8080")), Map.of());
            RegistryClient client = new RegistryClient(new RegistryClientConfig(
                    "127.0.0.1:" + gateway.getLocalPort(), "test", Duration.ofMillis(500), Duration.ofSeconds(2)), reg);
            client.start();
            try (Socket peer = gateway.accept()) {
                peer.setSoTimeout(3000);
                assertTrue(receive(peer).has("Register"));
                send(peer, Map.of("RegisterAck", Map.of("success", true)));
                for (int i = 0; i < 3; i++) {
                    assertEquals("Ping", receive(peer).asText());
                }
                org.junit.jupiter.api.Assertions.assertThrows(EOFException.class, () -> receive(peer));
            } finally {
                client.stop();
            }
            assertEquals(ConnectionState.DISCONNECTED, client.state());
        }
    }

    @Test
    void registrationAndLargeDiscoveryResponseShareTheNettyConnection() throws Exception {
        try (ServerSocket gateway = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            gateway.setSoTimeout(5000);
            Registration reg = new Registration("one", List.of(new Endpoint("http", "localhost:8080")), Map.of());
            RegistryClient client = new RegistryClient(new RegistryClientConfig(
                    "127.0.0.1:" + gateway.getLocalPort(), "test", Duration.ofSeconds(30), Duration.ofSeconds(2)), reg);
            client.start();
            try (Socket peer = gateway.accept()) {
                peer.setSoTimeout(4000);
                assertTrue(receive(peer).has("Register"));
                send(peer, Map.of("RegisterAck", Map.of("success", true)));
                send(peer, "Ping");
                assertEquals("Pong", receive(peer).asText());
                assertEquals(ConnectionState.CONNECTED, client.state());

                var response = CompletableFuture.supplyAsync(client::listNodes);
                assertEquals("ListNodes", receive(peer).asText());
                String info = "x".repeat(72 * 1024);
                var node = Map.of("id", "two", "metadata", Map.of("info", info));
                send(peer, Map.of("NodeList", Map.of("nodes", List.of(node))));
                assertEquals(info, response.get(4, TimeUnit.SECONDS).get(0).at("/metadata/info").asText());
            } finally {
                client.stop();
            }
        }
    }
}
