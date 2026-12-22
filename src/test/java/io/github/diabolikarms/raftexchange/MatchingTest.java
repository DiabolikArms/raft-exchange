package io.github.diabolikarms.raftexchange;

import io.github.diabolikarms.raftexchange.exchange.Command;
import io.github.diabolikarms.raftexchange.exchange.ExchangeStateMachine;
import io.github.diabolikarms.raftexchange.exchange.ExchangeStateMachine.Result;
import io.github.diabolikarms.raftexchange.exchange.Model.BookSnapshot;
import io.github.diabolikarms.raftexchange.exchange.Model.OrderStatus;
import io.github.diabolikarms.raftexchange.exchange.Model.OrderType;
import io.github.diabolikarms.raftexchange.exchange.Model.Side;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Matching rules, tested directly on the state machine. */
class MatchingTest {

    private ExchangeStateMachine sm;
    private long index;

    @BeforeEach
    void setUp() {
        sm = new ExchangeStateMachine();
        index = 0;
    }

    @Test
    void nonCrossingOrdersRest() {
        place(Side.BUY, 100, 5);
        place(Side.SELL, 101, 5);
        BookSnapshot book = sm.snapshot("BTC-EUR", 10, index);
        assertEquals(100, book.bids().get(0).price());
        assertEquals(101, book.asks().get(0).price());
    }

    @Test
    void crossingOrderTradesAtTheRestingPrice() {
        place(Side.SELL, 100, 5);
        Result buy = place(Side.BUY, 105, 5);
        assertEquals(1, buy.trades().size());
        assertEquals(100, buy.trades().get(0).price(), "the maker's price wins");
        assertEquals(OrderStatus.FILLED, buy.order().status());
    }

    @Test
    void priceTimePriority() {
        Result first = place(Side.SELL, 100, 5);
        Result second = place(Side.SELL, 100, 5);
        place(Side.SELL, 99, 5);
        Result buy = place(Side.BUY, 100, 8);
        assertEquals(99, buy.trades().get(0).price(), "better price first");
        assertEquals(first.order().id(), buy.trades().get(1).sellOrderId(), "then the earlier order at the same price");
        assertEquals(3, buy.trades().get(1).quantity());
        assertEquals(5, sm.order(second.order().id()).remaining(), "the later order was not touched");
    }

    @Test
    void partialFillRestsTheRemainder() {
        place(Side.SELL, 100, 3);
        Result buy = place(Side.BUY, 100, 10);
        assertEquals(OrderStatus.PARTIALLY_FILLED, buy.order().status());
        assertEquals(7, sm.snapshot("BTC-EUR", 10, index).bids().get(0).quantity());
    }

    @Test
    void marketOrderSweepsLevelsAndNeverRests() {
        place(Side.SELL, 100, 2);
        place(Side.SELL, 101, 2);
        Result market = apply(new Command.PlaceOrder("m", "BTC-EUR", "t", Side.BUY, OrderType.MARKET, 0, 10, 0));
        assertEquals(2, market.trades().size());
        assertEquals(OrderStatus.CANCELLED, market.order().status(), "unfilled remainder is cancelled");
        assertTrue(sm.snapshot("BTC-EUR", 10, index).asks().isEmpty());
        assertTrue(sm.snapshot("BTC-EUR", 10, index).bids().isEmpty());
    }

    @Test
    void cancelRemovesOnlyOpenOrders() {
        Result resting = place(Side.BUY, 100, 5);
        Result cancelled = apply(new Command.CancelOrder("c1", "BTC-EUR", resting.order().id(), 0));
        assertTrue(cancelled.ok());
        Result again = apply(new Command.CancelOrder("c2", "BTC-EUR", resting.order().id(), 0));
        assertFalse(again.ok());
        assertEquals("ORDER_NOT_OPEN", again.error());
    }

    @Test
    void duplicateRequestIdIsAppliedOnce() {
        place(Side.SELL, 100, 5);
        Command.PlaceOrder buy = new Command.PlaceOrder("same-id", "BTC-EUR", "t", Side.BUY, OrderType.LIMIT, 100, 5, 0);
        Result first = apply(buy);
        Result retry = apply(buy);
        assertFalse(first.duplicate());
        assertTrue(retry.duplicate());
        assertEquals(first.order().id(), retry.order().id());
        assertEquals(1, sm.tradeCount());
    }

    @Test
    void invalidOrdersAreRejectedIdenticallyEverywhere() {
        assertEquals("INVALID_QUANTITY", apply(new Command.PlaceOrder("a", "BTC-EUR", "t", Side.BUY, OrderType.LIMIT, 100, 0, 0)).error());
        assertEquals("INVALID_PRICE", apply(new Command.PlaceOrder("b", "BTC-EUR", "t", Side.BUY, OrderType.LIMIT, 0, 1, 0)).error());
        assertEquals("UNKNOWN_SYMBOL", apply(new Command.PlaceOrder("c", "DOGE-EUR", "t", Side.BUY, OrderType.LIMIT, 1, 1, 0)).error());
    }

    @Test
    void randomWorkloadKeepsTheBookConsistent() {
        Random rnd = new Random(2026);
        for (int i = 0; i < 20_000; i++) {
            apply(ChaosHarness.randomOrder(rnd, "r" + i, i));
            if (i % 7 == 0) {
                apply(new Command.CancelOrder("x" + i, "BTC-EUR", "BTC-EUR-" + (1 + rnd.nextInt(i + 1)), i));
            }
            if (i % 1_000 == 0) {
                assertTrue(sm.booksConsistent(), "book consistent after " + i + " orders");
            }
        }
        assertTrue(sm.booksConsistent());
        assertTrue(sm.tradeCount() > 1_000);
    }

    private Result place(Side side, long price, long qty) {
        return apply(new Command.PlaceOrder("p" + (index + 1), "BTC-EUR", "t", side, OrderType.LIMIT, price, qty, 0));
    }

    private Result apply(Command command) {
        return (Result) sm.apply(++index, command);
    }
}
