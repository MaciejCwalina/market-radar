using MarketRadar.Candles.Binance;
using MarketRadar.Contracts;
using MarketRadar.Contracts.Consumer;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;

namespace MarketRadar.Candles.Tests.Binance;

public class BinanceDataSourceConsumerTests
{
    // 2026-12-13 03:34:00.000 UTC, the start of a minute.
    private const Int64 MinuteStart = 1797130440000;
    private const Int64 OneMinute = 60_000;

    private readonly IKafkaConsumer<String, Trade> _kafkaConsumer = Substitute.For<IKafkaConsumer<String, Trade>>();

    [Fact]
    public void Constructor_SubscribesToTradesTopic()
    {
        this.CreateConsumer();

        this._kafkaConsumer.Received(1).Subscribe("trades");
    }

    [Fact]
    public void Consume_ReturnsTradeFromKafka()
    {
        Trade trade = CreateTrade(1, MinuteStart);
        this._kafkaConsumer.Consume().Returns(trade);
        BinanceDataSourceConsumer consumer = this.CreateConsumer();

        Trade? consumed = consumer.Consume();

        Assert.Same(trade, consumed);
    }

    [Fact]
    public void AggregateTradesFor_FirstTradeIsNull_Throws()
    {
        this._kafkaConsumer.Consume().Returns((Trade?)null);
        BinanceDataSourceConsumer consumer = this.CreateConsumer();

        Assert.Throws<NullReferenceException>(() => consumer.AggregateTradesFor(TimeSpan.FromMinutes(1)));
    }

    [Fact]
    public void AggregateTradesFor_OneMinute_IncludesFirstTrade()
    {
        Trade first = CreateTrade(1, MinuteStart + 100);
        Trade second = CreateTrade(2, MinuteStart + 20_000);
        Trade nextMinute = CreateTrade(3, MinuteStart + OneMinute + 5);
        this._kafkaConsumer.Consume().Returns(first, second, nextMinute);
        BinanceDataSourceConsumer consumer = this.CreateConsumer();

        Queue<Trade?> trades = consumer.AggregateTradesFor(TimeSpan.FromMinutes(1));

        Assert.Contains(first, trades);
    }

    [Fact]
    public void AggregateTradesFor_OneMinute_ExcludesTradeFromNextMinute()
    {
        Trade first = CreateTrade(1, MinuteStart + 100);
        Trade second = CreateTrade(2, MinuteStart + 20_000);
        Trade nextMinute = CreateTrade(3, MinuteStart + OneMinute + 5);
        this._kafkaConsumer.Consume().Returns(first, second, nextMinute);
        BinanceDataSourceConsumer consumer = this.CreateConsumer();

        Queue<Trade?> trades = consumer.AggregateTradesFor(TimeSpan.FromMinutes(1));

        Assert.DoesNotContain(nextMinute, trades);
    }

    [Fact]
    public void AggregateTradesFor_OneMinute_ReturnsExactlyThatMinuteInOrder()
    {
        Trade first = CreateTrade(1, MinuteStart);
        Trade second = CreateTrade(2, MinuteStart + 15_000);
        Trade third = CreateTrade(3, MinuteStart + 59_999);
        Trade nextMinute = CreateTrade(4, MinuteStart + OneMinute);
        this._kafkaConsumer.Consume().Returns(first, second, third, nextMinute);
        BinanceDataSourceConsumer consumer = this.CreateConsumer();

        Queue<Trade?> trades = consumer.AggregateTradesFor(TimeSpan.FromMinutes(1));

        Assert.Equal(new Trade?[] { first, second, third }, trades.ToArray());
    }

    [Fact]
    public void AggregateTradesFor_OneMinute_KeepsArrivalOrder()
    {
        Trade first = CreateTrade(1, MinuteStart + 100);
        Trade second = CreateTrade(2, MinuteStart + 200);
        Trade third = CreateTrade(3, MinuteStart + 300);
        Trade nextMinute = CreateTrade(4, MinuteStart + OneMinute);
        this._kafkaConsumer.Consume().Returns(first, second, third, nextMinute);
        BinanceDataSourceConsumer consumer = this.CreateConsumer();

        Queue<Trade?> trades = consumer.AggregateTradesFor(TimeSpan.FromMinutes(1));

        Int64[] tradeIds = trades.Select(trade => trade!.TradeId).ToArray();
        Assert.Equal(tradeIds.Order().ToArray(), tradeIds);
    }

    [Fact]
    public void AggregateTradesFor_NullMessagesInBetween_AreSkipped()
    {
        Trade first = CreateTrade(1, MinuteStart + 100);
        Trade second = CreateTrade(2, MinuteStart + 30_000);
        Trade nextMinute = CreateTrade(3, MinuteStart + OneMinute);
        this._kafkaConsumer.Consume().Returns(first, null, second, null, nextMinute);
        BinanceDataSourceConsumer consumer = this.CreateConsumer();

        Queue<Trade?> trades = consumer.AggregateTradesFor(TimeSpan.FromMinutes(1));

        Assert.DoesNotContain(null, trades);
        Assert.Contains(second, trades);
    }

    [Fact]
    public void AggregateTradesFor_TwoMinutes_ReturnsBothMinutesAndStopsAtTheThird()
    {
        Trade first = CreateTrade(1, MinuteStart + 100);
        Trade secondMinute = CreateTrade(2, MinuteStart + OneMinute + 100);
        Trade thirdMinute = CreateTrade(3, MinuteStart + (2 * OneMinute) + 100);
        this._kafkaConsumer.Consume().Returns(first, secondMinute, thirdMinute);
        BinanceDataSourceConsumer consumer = this.CreateConsumer();

        Queue<Trade?> trades = consumer.AggregateTradesFor(TimeSpan.FromMinutes(2));

        Assert.Equal(new Trade?[] { first, secondMinute }, trades.ToArray());
    }

    [Fact]
    public void Dispose_DisposesKafkaConsumer()
    {
        BinanceDataSourceConsumer consumer = this.CreateConsumer();

        consumer.Dispose();

        this._kafkaConsumer.Received(1).Dispose();
    }

    private BinanceDataSourceConsumer CreateConsumer()
    {
        return new BinanceDataSourceConsumer(NullLogger<BinanceDataSourceConsumer>.Instance, this._kafkaConsumer);
    }

    private static Trade CreateTrade(Int64 tradeId, Int64 tradeTime)
    {
        return new Trade(tradeTime, "BTCUSDT", tradeId, 48_000.5m, 0.01m, tradeTime, false);
    }
}
