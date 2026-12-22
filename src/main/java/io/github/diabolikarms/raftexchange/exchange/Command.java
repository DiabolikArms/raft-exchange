package io.github.diabolikarms.raftexchange.exchange;

import io.github.diabolikarms.raftexchange.exchange.Model.OrderType;
import io.github.diabolikarms.raftexchange.exchange.Model.Side;

/**
 * Commands written to the replicated log. Each carries a client-chosen {@code requestId}: if a client
 * retries after a leader change, the state machine sees the same id twice and applies it only once.
 * The timestamp is fixed by the client, so every node computes identical trades.
 */
public sealed interface Command {

    String requestId();

    record PlaceOrder(String requestId, String symbol, String trader, Side side, OrderType type,
                      long price, long quantity, long timestamp) implements Command {
    }

    record CancelOrder(String requestId, String symbol, String orderId, long timestamp) implements Command {
    }
}
