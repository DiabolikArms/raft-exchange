package io.github.diabolikarms.raftexchange;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.diabolikarms.raftexchange.api.ApiServer;
import io.github.diabolikarms.raftexchange.cluster.Cluster;
import io.github.diabolikarms.raftexchange.cluster.ClusterDriver;
import io.javalin.Javalin;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** End to end over real HTTP against a cluster running in real time, including a leader kill. */
class ApiTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static ClusterDriver driver;
    private static Javalin app;
    private static String base;

    @BeforeAll
    static void start() throws Exception {
        driver = new ClusterDriver(Cluster.forDemo(11)).start();
        app = ApiServer.create(driver).start(0);
        base = "http://localhost:" + app.port();
        waitForLeader();
    }

    @AfterAll
    static void stop() {
        app.stop();
        driver.close();
    }

    @Test
    void ordersSurviveALeaderKill() throws Exception {
        HttpResponse<String> placed = post("/api/orders", order("BUY", 6_400_000, 3));
        assertEquals(201, placed.statusCode(), placed.body());
        long firstIndex = json(placed).get("committedAtLogIndex").asLong();
        String orderId = json(placed).get("result").get("order").get("id").asText();

        int oldLeader = json(get("/api/cluster")).get("leaderId").asInt();
        assertEquals(200, post("/api/cluster/crash-leader", "").statusCode());

        HttpResponse<String> afterFailover = post("/api/orders", order("SELL", 6_600_000, 2));
        assertEquals(201, afterFailover.statusCode(), afterFailover.body());
        assertTrue(json(afterFailover).get("committedAtLogIndex").asLong() > firstIndex);

        JsonNode cluster = json(get("/api/cluster"));
        assertTrue(cluster.get("leaderId").asInt() != oldLeader, "a new leader took over");

        HttpResponse<String> found = get("/api/orders/" + orderId);
        assertEquals(200, found.statusCode(), "the order placed before the crash is still there");

        assertEquals(200, post("/api/cluster/heal", "").statusCode());
    }

    @Test
    void rejectsBadInput() throws Exception {
        assertEquals(400, post("/api/orders", "not json").statusCode());
        assertEquals(400, post("/api/orders", order("BUY", 0, 1)).statusCode());
        assertEquals(400, post("/api/nodes/9/crash", "").statusCode());
        assertEquals(404, get("/api/book/DOGE-EUR").statusCode());
        assertEquals(404, get("/api/orders/BTC-EUR-999999").statusCode());
    }

    @Test
    void servesBookAndDemoPage() throws Exception {
        HttpResponse<String> book = get("/api/book/BTC-EUR");
        assertEquals(200, book.statusCode());
        assertTrue(json(book).has("book"));
        HttpResponse<String> page = get("/");
        assertEquals(200, page.statusCode());
        assertTrue(page.body().contains("raft-exchange"));
    }

    private static void waitForLeader() throws Exception {
        for (int i = 0; i < 100; i++) {
            if (json(get("/api/cluster")).get("leaderId").asInt() >= 0) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("no leader elected within 10 seconds");
    }

    private static String order(String side, long price, long qty) {
        return "{\"symbol\":\"BTC-EUR\",\"trader\":\"test\",\"side\":\"" + side + "\",\"type\":\"LIMIT\",\"price\":"
                + price + ",\"quantity\":" + qty + "}";
    }

    private static HttpResponse<String> post(String path, String body) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create(base + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> get(String path) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create(base + path)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static JsonNode json(HttpResponse<String> response) throws Exception {
        return JSON.readTree(response.body());
    }
}
