package io.github.diabolikarms.raftexchange.exchange;

import io.github.diabolikarms.raftexchange.exchange.Model.BookSnapshot;
import io.github.diabolikarms.raftexchange.exchange.Model.Level;
import io.github.diabolikarms.raftexchange.exchange.Model.OrderType;
import io.github.diabolikarms.raftexchange.exchange.Model.Side;
import io.github.diabolikarms.raftexchange.exchange.Model.Trade;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * A limit order book with price-time priority.
 *
 * <p>Each side is a sorted map from price to a FIFO queue of orders at that price. Bids are sorted
 * highest first and asks lowest first, so the best price on either side is always {@code firstEntry()}.
 * Matching is O(log P) to find a level plus O(1) per fill; cancelling is O(log P) via an id index.
 */
public final class OrderBook {

    /** All resting orders at one price, oldest first. LinkedHashMap gives FIFO iteration plus O(1) removal by id. */
    private static final class PriceLevel {
        final LinkedHashMap<String, Order> orders = new LinkedHashMap<>();
        long quantity;
    }

    private final String symbol;
    private final TreeMap<Long, PriceLevel> bids = new TreeMap<>(Collections.reverseOrder());
    private final TreeMap<Long, PriceLevel> asks = new TreeMap<>();
    private final Map<String, Order> resting = new HashMap<>();

    public OrderBook(String symbol) {
        this.symbol = symbol;
    }

    /** Matches an incoming order against the opposite side, then rests any limit remainder. Market remainders are cancelled. */
    List<Trade> submit(Order taker, long timestamp) {
        List<Trade> trades = new ArrayList<>();
        TreeMap<Long, PriceLevel> opposite = taker.side() == Side.BUY ? asks : bids;
        int fillNumber = 0;

        while (taker.remaining() > 0 && !opposite.isEmpty()) {
            Map.Entry<Long, PriceLevel> best = opposite.firstEntry();
            long levelPrice = best.getKey();
            if (taker.type() == OrderType.LIMIT && !crosses(taker, levelPrice)) {
                break;
            }
            PriceLevel level = best.getValue();
            Iterator<Order> makers = level.orders.values().iterator();
            while (taker.remaining() > 0 && makers.hasNext()) {
                Order maker = makers.next();
                long qty = Math.min(taker.remaining(), maker.remaining());
                maker.fill(qty);
                taker.fill(qty);
                level.quantity -= qty;
                boolean takerBuys = taker.side() == Side.BUY;
                trades.add(new Trade(taker.id() + "-" + (++fillNumber), symbol, levelPrice, qty,
                        takerBuys ? taker.id() : maker.id(), takerBuys ? maker.id() : taker.id(),
                        taker.side(), taker.logIndex(), timestamp));
                if (maker.remaining() == 0) {
                    makers.remove();
                    resting.remove(maker.id());
                }
            }
            if (level.orders.isEmpty()) {
                opposite.remove(levelPrice);
            }
        }

        if (taker.remaining() > 0) {
            if (taker.type() == OrderType.LIMIT) {
                TreeMap<Long, PriceLevel> own = taker.side() == Side.BUY ? bids : asks;
                PriceLevel level = own.computeIfAbsent(taker.price(), p -> new PriceLevel());
                level.orders.put(taker.id(), taker);
                level.quantity += taker.remaining();
                resting.put(taker.id(), taker);
            } else {
                taker.cancel(); // market orders never rest
            }
        }
        return trades;
    }

    Optional<Order> cancel(String orderId) {
        Order order = resting.remove(orderId);
        if (order == null) {
            return Optional.empty();
        }
        TreeMap<Long, PriceLevel> side = order.side() == Side.BUY ? bids : asks;
        PriceLevel level = side.get(order.price());
        level.orders.remove(orderId);
        level.quantity -= order.remaining();
        if (level.orders.isEmpty()) {
            side.remove(order.price());
        }
        order.cancel();
        return Optional.of(order);
    }

    private static boolean crosses(Order taker, long levelPrice) {
        return taker.side() == Side.BUY ? taker.price() >= levelPrice : taker.price() <= levelPrice;
    }

    public BookSnapshot snapshot(int depth, long appliedIndex) {
        return new BookSnapshot(symbol, appliedIndex, levels(bids, depth), levels(asks, depth));
    }

    private static List<Level> levels(TreeMap<Long, PriceLevel> side, int depth) {
        List<Level> levels = new ArrayList<>();
        for (Map.Entry<Long, PriceLevel> e : side.entrySet()) {
            if (levels.size() == depth) {
                break;
            }
            levels.add(new Level(e.getKey(), e.getValue().quantity, e.getValue().orders.size()));
        }
        return levels;
    }

    public Optional<Long> bestBid() {
        return bids.isEmpty() ? Optional.empty() : Optional.of(bids.firstKey());
    }

    public Optional<Long> bestAsk() {
        return asks.isEmpty() ? Optional.empty() : Optional.of(asks.firstKey());
    }

    public int restingOrders() {
        return resting.size();
    }

    /** Checks internal consistency: never crossed, no empty levels, level totals match their orders. */
    public boolean isConsistent() {
        if (bestBid().isPresent() && bestAsk().isPresent() && bestBid().get() >= bestAsk().get()) {
            return false;
        }
        for (TreeMap<Long, PriceLevel> side : List.of(bids, asks)) {
            for (PriceLevel level : side.values()) {
                long sum = level.orders.values().stream().mapToLong(Order::remaining).sum();
                if (level.orders.isEmpty() || sum != level.quantity || sum <= 0) {
                    return false;
                }
            }
        }
        return true;
    }
}
