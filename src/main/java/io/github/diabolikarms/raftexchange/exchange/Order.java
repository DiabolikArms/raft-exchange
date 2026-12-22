package io.github.diabolikarms.raftexchange.exchange;

import io.github.diabolikarms.raftexchange.exchange.Model.OrderStatus;
import io.github.diabolikarms.raftexchange.exchange.Model.OrderType;
import io.github.diabolikarms.raftexchange.exchange.Model.OrderView;
import io.github.diabolikarms.raftexchange.exchange.Model.Side;

/** A live order inside one node's state machine. Mutable, but only ever touched by that node's apply loop. */
final class Order {

    private final String id;
    private final String symbol;
    private final String trader;
    private final Side side;
    private final OrderType type;
    private final long price;
    private final long quantity;
    private final long logIndex;
    private long filled;
    private boolean cancelled;

    Order(String id, String symbol, String trader, Side side, OrderType type, long price, long quantity, long logIndex) {
        this.id = id;
        this.symbol = symbol;
        this.trader = trader;
        this.side = side;
        this.type = type;
        this.price = price;
        this.quantity = quantity;
        this.logIndex = logIndex;
    }

    void fill(long qty) {
        if (qty <= 0 || qty > remaining()) {
            throw new IllegalStateException("Invalid fill " + qty + " for " + id);
        }
        filled += qty;
    }

    void cancel() {
        cancelled = true;
    }

    long remaining() {
        return cancelled ? 0 : quantity - filled;
    }

    OrderStatus status() {
        if (cancelled) {
            return OrderStatus.CANCELLED;
        }
        if (filled == quantity) {
            return OrderStatus.FILLED;
        }
        return filled > 0 ? OrderStatus.PARTIALLY_FILLED : OrderStatus.OPEN;
    }

    OrderView view() {
        return new OrderView(id, symbol, trader, side, type, price, quantity, filled, remaining(), status(), logIndex);
    }

    String id() {
        return id;
    }

    Side side() {
        return side;
    }

    OrderType type() {
        return type;
    }

    long price() {
        return price;
    }

    long logIndex() {
        return logIndex;
    }
}
