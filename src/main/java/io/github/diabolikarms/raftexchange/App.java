package io.github.diabolikarms.raftexchange;

import io.github.diabolikarms.raftexchange.api.ApiServer;
import io.github.diabolikarms.raftexchange.cluster.Cluster;
import io.github.diabolikarms.raftexchange.cluster.ClusterDriver;
import io.github.diabolikarms.raftexchange.exchange.Command;
import io.github.diabolikarms.raftexchange.exchange.Model;

/** Starts a five-node cluster running in real time, seeds the order books, and serves the API and demo page. */
public final class App {

    private App() {
    }

    public static void main(String[] args) {
        ClusterDriver driver = new ClusterDriver(Cluster.forDemo(System.nanoTime())).start();
        seedBooks(driver);
        int port = Integer.parseInt(System.getenv().getOrDefault("PORT", "8080"));
        ApiServer.create(driver).start(port);
    }

    /** Puts a few resting orders on each side so the book is not empty when someone opens the demo. */
    static void seedBooks(ClusterDriver driver) {
        long now = System.currentTimeMillis();
        for (Model.Instrument instrument : Model.INSTRUMENTS) {
            long ref = instrument.referencePrice();
            long step = Math.max(1, ref / 1_000);
            for (int i = 1; i <= 8; i++) {
                driver.submit(new Command.PlaceOrder("seed-bid-" + instrument.symbol() + "-" + i, instrument.symbol(),
                        "market-maker", Model.Side.BUY, Model.OrderType.LIMIT, ref - i * step, 2L * i, now), 30_000);
                driver.submit(new Command.PlaceOrder("seed-ask-" + instrument.symbol() + "-" + i, instrument.symbol(),
                        "market-maker", Model.Side.SELL, Model.OrderType.LIMIT, ref + i * step, 2L * i, now), 30_000);
            }
        }
    }
}
