package io.github.diabolikarms.raftexchange.exchange;

import java.util.List;

/** Value types shared by the order book, the state machine and the API. Prices are in cents, quantities in whole units. */
public final class Model {

    private Model() {
    }

    public enum Side { BUY, SELL }

    public enum OrderType { LIMIT, MARKET }

    public enum OrderStatus { OPEN, PARTIALLY_FILLED, FILLED, CANCELLED }

    public record OrderView(String id, String symbol, String trader, Side side, OrderType type, long price,
                            long quantity, long filled, long remaining, OrderStatus status, long logIndex) {
    }

    public record Trade(String id, String symbol, long price, long quantity, String buyOrderId, String sellOrderId,
                        Side takerSide, long logIndex, long timestamp) {
    }

    public record Level(long price, long quantity, int orders) {
    }

    public record BookSnapshot(String symbol, long appliedIndex, List<Level> bids, List<Level> asks) {
    }

    public record Instrument(String symbol, long referencePrice, long maxQuantity) {
    }

    public static final List<Instrument> INSTRUMENTS = List.of(
            new Instrument("BTC-EUR", 6_500_000, 1_000),
            new Instrument("ETH-EUR", 350_000, 10_000));

    public static Instrument instrument(String symbol) {
        return INSTRUMENTS.stream().filter(i -> i.symbol().equals(symbol)).findFirst().orElse(null);
    }
}
