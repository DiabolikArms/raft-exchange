package io.github.diabolikarms.raftexchange.exchange;

import io.github.diabolikarms.raftexchange.exchange.Model.BookSnapshot;
import io.github.diabolikarms.raftexchange.exchange.Model.Instrument;
import io.github.diabolikarms.raftexchange.exchange.Model.OrderType;
import io.github.diabolikarms.raftexchange.exchange.Model.OrderView;
import io.github.diabolikarms.raftexchange.exchange.Model.Trade;
import io.github.diabolikarms.raftexchange.raft.LogEntry;
import io.github.diabolikarms.raftexchange.raft.StateMachine;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The exchange as a deterministic state machine. Raft feeds every node the same commands in the same
 * order; this class turns them into the same books and the same trades on every node.
 */
public final class ExchangeStateMachine implements StateMachine {

    /** Result of one command, returned to the client that submitted it. */
    public record Result(String requestId, boolean ok, String error, OrderView order, List<Trade> trades,
                         boolean duplicate) {
        Result asDuplicate() {
            return new Result(requestId, ok, error, order, trades, true);
        }
    }

    private static final int DEDUP_CAPACITY = 50_000;
    private static final int RECENT_TRADES = 50;

    private final Map<String, OrderBook> books = new LinkedHashMap<>();
    private final Map<String, Deque<Trade>> recentTrades = new LinkedHashMap<>();
    private final Map<String, Order> ordersById = new LinkedHashMap<>(16, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Order> eldest) {
            return size() > DEDUP_CAPACITY;
        }
    };
    /** requestId to result. Evicts oldest first, identically on every node, so it stays deterministic. */
    private final Map<String, Result> processed = new LinkedHashMap<>(16, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Result> eldest) {
            return size() > DEDUP_CAPACITY;
        }
    };
    private long fingerprint = 0xcbf29ce484222325L;
    private long tradeCount;

    public ExchangeStateMachine() {
        for (Instrument instrument : Model.INSTRUMENTS) {
            books.put(instrument.symbol(), new OrderBook(instrument.symbol()));
            recentTrades.put(instrument.symbol(), new ArrayDeque<>());
        }
    }

    @Override
    public Object apply(long index, Object command) {
        mix(index);
        if (command instanceof LogEntry.Noop) {
            return null;
        }
        Command cmd = (Command) command;
        Result previous = processed.get(cmd.requestId());
        if (previous != null) {
            mix(1);
            return previous.asDuplicate();
        }
        Result result = switch (cmd) {
            case Command.PlaceOrder p -> place(index, p);
            case Command.CancelOrder c -> cancel(c);
        };
        processed.put(cmd.requestId(), result);
        return result;
    }

    private Result place(long index, Command.PlaceOrder p) {
        String error = validate(p);
        if (error != null) {
            mix(error.hashCode());
            return new Result(p.requestId(), false, error, null, List.of(), false);
        }
        String trader = p.trader() == null || p.trader().isBlank() ? "anonymous" : p.trader().strip();
        long price = p.type() == OrderType.MARKET ? 0 : p.price();
        Order order = new Order(p.symbol() + "-" + index, p.symbol(), trader, p.side(), p.type(), price,
                p.quantity(), index);
        List<Trade> trades = books.get(p.symbol()).submit(order, p.timestamp());
        ordersById.put(order.id(), order);
        Deque<Trade> recent = recentTrades.get(p.symbol());
        for (Trade trade : trades) {
            recent.addFirst(trade);
            if (recent.size() > RECENT_TRADES) {
                recent.removeLast();
            }
            tradeCount++;
            mix(trade.price());
            mix(trade.quantity());
            mix(trade.buyOrderId().hashCode());
            mix(trade.sellOrderId().hashCode());
        }
        mix(order.id().hashCode());
        mix(order.remaining());
        return new Result(p.requestId(), true, null, order.view(), List.copyOf(trades), false);
    }

    private Result cancel(Command.CancelOrder c) {
        OrderBook book = books.get(c.symbol());
        if (book == null) {
            return new Result(c.requestId(), false, "UNKNOWN_SYMBOL", null, List.of(), false);
        }
        return book.cancel(c.orderId())
                .map(order -> {
                    mix(order.id().hashCode());
                    return new Result(c.requestId(), true, null, order.view(), List.of(), false);
                })
                .orElseGet(() -> {
                    mix(7);
                    return new Result(c.requestId(), false, "ORDER_NOT_OPEN", null, List.of(), false);
                });
    }

    /** Validation lives inside the state machine too: every node must reject exactly the same commands. */
    public static String validate(Command.PlaceOrder p) {
        Instrument instrument = Model.instrument(p.symbol());
        if (instrument == null) {
            return "UNKNOWN_SYMBOL";
        }
        if (p.side() == null || p.type() == null) {
            return "SIDE_AND_TYPE_REQUIRED";
        }
        if (p.quantity() <= 0 || p.quantity() > instrument.maxQuantity()) {
            return "INVALID_QUANTITY";
        }
        if (p.type() == OrderType.LIMIT && (p.price() <= 0 || p.price() > 1_000_000_000L)) {
            return "INVALID_PRICE";
        }
        if (p.trader() != null && p.trader().length() > 32) {
            return "TRADER_NAME_TOO_LONG";
        }
        return null;
    }

    private void mix(long value) {
        fingerprint ^= value;
        fingerprint *= 0x100000001b3L;
    }

    @Override
    public long fingerprint() {
        return fingerprint;
    }

    public BookSnapshot snapshot(String symbol, int depth, long appliedIndex) {
        OrderBook book = books.get(symbol);
        return book == null ? null : book.snapshot(depth, appliedIndex);
    }

    public List<Trade> recentTrades(String symbol) {
        Deque<Trade> recent = recentTrades.get(symbol);
        return recent == null ? List.of() : new ArrayList<>(recent);
    }

    public OrderView order(String orderId) {
        Order order = ordersById.get(orderId);
        return order == null ? null : order.view();
    }

    public Result resultFor(String requestId) {
        return processed.get(requestId);
    }

    public boolean booksConsistent() {
        return books.values().stream().allMatch(OrderBook::isConsistent);
    }

    public long tradeCount() {
        return tradeCount;
    }

    public int restingOrders() {
        return books.values().stream().mapToInt(OrderBook::restingOrders).sum();
    }
}
