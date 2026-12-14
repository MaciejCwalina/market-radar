using MarketRadar.Collector.Binance;
using MarketRadar.Contracts;
using MarketRadar.Contracts.Producer;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;

namespace MarketRadar.Collector.Tests.Binance;

public class BinanceDataSourceProducerTests
{
    private const String WebSocketUrl = "wss://stream.binance.com:9443/ws/btcusdt@trade";

    private readonly IKafkaProducer<String, Trade> _kafkaProducer = Substitute.For<IKafkaProducer<String, Trade>>();

    [Fact]
    public void Produce_SendsTradeKeyedBySymbol()
    {
        Trade trade = new Trade(1797130480522, "ETHUSDT", 42, 2_500.25m, 1.5m, 1797130480522, true);
        BinanceDataSourceProducer producer = this.CreateProducer();

        producer.Produce(trade);

        this._kafkaProducer.Received(1).Produce("ETHUSDT", trade);
    }

    [Fact]
    public void Produce_EachTradeIsSentOnce()
    {
        Trade first = new Trade(1, "BTCUSDT", 1, 48_000m, 0.1m, 1, false);
        Trade second = new Trade(2, "BTCUSDT", 2, 48_001m, 0.2m, 2, true);
        BinanceDataSourceProducer producer = this.CreateProducer();

        producer.Produce(first);
        producer.Produce(second);

        this._kafkaProducer.Received(1).Produce("BTCUSDT", first);
        this._kafkaProducer.Received(1).Produce("BTCUSDT", second);
    }

    [Fact]
    public void Dispose_DisposesKafkaProducer()
    {
        BinanceDataSourceProducer producer = this.CreateProducer();

        producer.Dispose();

        this._kafkaProducer.Received(1).Dispose();
    }

    private BinanceDataSourceProducer CreateProducer()
    {
        return new BinanceDataSourceProducer(NullLogger<BinanceDataSourceProducer>.Instance, WebSocketUrl, this._kafkaProducer);
    }
}
