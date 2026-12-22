package io.github.diabolikarms.raftexchange.api;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import io.github.diabolikarms.raftexchange.cluster.Cluster;
import io.github.diabolikarms.raftexchange.cluster.ClusterDriver;
import io.github.diabolikarms.raftexchange.exchange.Command;
import io.github.diabolikarms.raftexchange.exchange.ExchangeStateMachine;
import io.github.diabolikarms.raftexchange.exchange.Model;
import io.github.diabolikarms.raftexchange.raft.RaftNode;
import io.javalin.Javalin;
import io.javalin.http.Context;
import io.javalin.http.staticfiles.Location;
import io.javalin.json.JavalinJackson;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** HTTP front door. Every call is handed to the cluster thread; nothing here touches Raft state directly. */
public final class ApiServer {

    public record OrderRequest(String requestId, String symbol, String trader, Model.Side side, Model.OrderType type,
                               Long price, Long quantity) {
    }

    public record ErrorResponse(String error, String message) {
    }

    private static final long SUBMIT_TIMEOUT_MS = 8_000;

    private ApiServer() {
    }

    public static Javalin create(ClusterDriver driver) {
        ObjectMapper mapper = JsonMapper.builder()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .build();
        Javalin app = Javalin.create(config -> {
            config.jsonMapper(new JavalinJackson(mapper, false));
            config.showJavalinBanner = false;
            config.staticFiles.add("/public", Location.CLASSPATH);
        });

        app.get("/health", ctx -> ctx.json(Map.of("status", "UP")));

        app.get("/api/instruments", ctx -> ctx.json(Model.INSTRUMENTS));

        app.get("/api/cluster", ctx -> ctx.json(await(driver.call(Cluster::view))));

        app.get("/api/book/{symbol}", ctx -> {
            String symbol = ctx.pathParam("symbol");
            if (Model.instrument(symbol) == null) {
                throw new ApiError(404, "UNKNOWN_SYMBOL", "No such instrument: " + symbol);
            }
            ctx.json(await(driver.call(c -> {
                RaftNode node = c.mostCaughtUp();
                ExchangeStateMachine sm = (ExchangeStateMachine) node.stateMachine();
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("servedByNode", node.id());
                body.put("book", sm.snapshot(symbol, 12, node.lastApplied()));
                body.put("trades", sm.recentTrades(symbol));
                return body;
            })));
        });

        app.get("/api/orders/{orderId}", ctx -> {
            String orderId = ctx.pathParam("orderId");
            Model.OrderView order = await(driver.call(c ->
                    ((ExchangeStateMachine) c.mostCaughtUp().stateMachine()).order(orderId)));
            if (order == null) {
                throw new ApiError(404, "NOT_FOUND", "Order " + orderId + " not found");
            }
            ctx.json(order);
        });

        app.post("/api/orders", ctx -> {
            OrderRequest body = body(ctx);
            Command.PlaceOrder command = new Command.PlaceOrder(
                    body.requestId() == null || body.requestId().isBlank() ? UUID.randomUUID().toString() : body.requestId(),
                    body.symbol(), body.trader(), body.side(), body.type(),
                    body.price() == null ? 0 : body.price(), body.quantity() == null ? 0 : body.quantity(),
                    System.currentTimeMillis());
            String error = ExchangeStateMachine.validate(command);
            if (error != null) {
                throw new ApiError(400, error, "Order rejected: " + error);
            }
            respond(ctx, await(driver.submit(command, SUBMIT_TIMEOUT_MS)), 201);
        });

        app.delete("/api/orders/{orderId}", ctx -> {
            String orderId = ctx.pathParam("orderId");
            int cut = orderId.lastIndexOf('-');
            String symbol = cut > 0 ? orderId.substring(0, cut) : "";
            if (Model.instrument(symbol) == null) {
                throw new ApiError(400, "INVALID_ORDER_ID", "Order ids look like BTC-EUR-42");
            }
            Command.CancelOrder command = new Command.CancelOrder(UUID.randomUUID().toString(), symbol, orderId,
                    System.currentTimeMillis());
            respond(ctx, await(driver.submit(command, SUBMIT_TIMEOUT_MS)), 200);
        });

        app.post("/api/nodes/{id}/crash", ctx -> fault(ctx, driver, c -> c.crash(nodeId(ctx))));
        app.post("/api/nodes/{id}/restart", ctx -> fault(ctx, driver, c -> c.restart(nodeId(ctx))));
        app.post("/api/nodes/{id}/isolate", ctx -> fault(ctx, driver, c -> c.isolate(nodeId(ctx))));
        app.post("/api/cluster/crash-leader", ctx -> fault(ctx, driver, Cluster::crashLeader));
        app.post("/api/cluster/heal", ctx -> {
            await(driver.call(c -> {
                c.healAll();
                return null;
            }));
            ctx.json(await(driver.call(Cluster::view)));
        });

        app.exception(ApiError.class, (e, ctx) -> ctx.status(e.status).json(new ErrorResponse(e.code, e.getMessage())));
        app.exception(Exception.class, (e, ctx) -> {
            e.printStackTrace();
            ctx.status(500).json(new ErrorResponse("INTERNAL_ERROR", "Something went wrong"));
        });
        return app;
    }

    private static void respond(Context ctx, RaftNode.SubmitResult outcome, int successStatus) {
        if (!(outcome instanceof RaftNode.SubmitResult.Applied applied)) {
            throw new ApiError(503, "NO_QUORUM", "No leader could commit the command in time. "
                    + "With 3 or more nodes down there is no majority: restart a node or press Heal.");
        }
        ExchangeStateMachine.Result result = (ExchangeStateMachine.Result) applied.result();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("committedAtLogIndex", applied.index());
        body.put("result", result);
        ctx.status(result.ok() ? successStatus : 409).json(body);
    }

    private static void fault(Context ctx, ClusterDriver driver, Consumer<Cluster> action) {
        await(driver.fault(action));
        ctx.json(await(driver.call(Cluster::view)));
    }

    private static int nodeId(Context ctx) {
        try {
            int id = Integer.parseInt(ctx.pathParam("id"));
            if (id >= 0 && id < Cluster.SIZE) {
                return id;
            }
        } catch (NumberFormatException ignored) {
            // fall through
        }
        throw new ApiError(400, "INVALID_NODE", "Node id must be 0 to " + (Cluster.SIZE - 1));
    }

    private static OrderRequest body(Context ctx) {
        try {
            OrderRequest body = ctx.bodyAsClass(OrderRequest.class);
            if (body == null) {
                throw new IllegalArgumentException("empty");
            }
            return body;
        } catch (Exception e) {
            throw new ApiError(400, "INVALID_BODY", "Request body is missing or is not valid JSON");
        }
    }

    private static <T> T await(CompletableFuture<T> future) {
        try {
            return future.get(SUBMIT_TIMEOUT_MS + 2_000, TimeUnit.MILLISECONDS);
        } catch (ApiError e) {
            throw e;
        } catch (Exception e) {
            if (e.getCause() instanceof ApiError apiError) {
                throw apiError;
            }
            throw new ApiError(503, "CLUSTER_TIMEOUT", "The cluster did not answer in time");
        }
    }

    static final class ApiError extends RuntimeException {
        final int status;
        final String code;

        ApiError(int status, String code, String message) {
            super(message);
            this.status = status;
            this.code = code;
        }
    }
}
