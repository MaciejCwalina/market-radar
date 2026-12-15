using MarketRadar.Contracts;

namespace MarketRadar.Candles.Tests;

public class CandleTests
{
    [Fact]
    public void Enqueue_IncreasesCount()
    {
        Candle candle = new Candle();

        candle.Enqueue(CreateTrade(1, 100m));
        candle.Enqueue(CreateTrade(2, 101m));

        Assert.Equal(2, candle.Count);
    }

    [Fact]
    public void Indexer_ReturnsTradesInEnqueueOrder()
    {
        Trade first = CreateTrade(1, 100m);
        Trade second = CreateTrade(2, 101m);
        Candle candle = new Candle();

        candle.Enqueue(first);
        candle.Enqueue(second);

        Assert.Same(first, candle[0]);
        Assert.Same(second, candle[1]);
    }

    [Fact]
    public void HighPrice_IsTheHighestTradePrice()
    {
        Candle candle = CreateCandle(100m, 105.5m, 99m, 102m);

        Assert.Equal(105.5m, candle.HighPrice);
    }

    [Fact]
    public void LowPrice_IsTheLowestTradePrice()
    {
        Candle candle = CreateCandle(100m, 105.5m, 99m, 102m);

        Assert.Equal(99m, candle.LowPrice);
    }

    [Fact]
    public void AveragePrice_IsTheMeanOfTradePrices()
    {
        Candle candle = CreateCandle(100m, 105.5m, 99m, 102m);

        Assert.Equal(101.625m, candle.AveragePrice);
    }

    [Fact]
    public void Prices_SingleTrade_AreAllThatPrice()
    {
        Candle candle = CreateCandle(47931.94m);

        Assert.Equal(47931.94m, candle.HighPrice);
        Assert.Equal(47931.94m, candle.LowPrice);
        Assert.Equal(47931.94m, candle.AveragePrice);
    }

    [Fact]
    public void Prices_KeepFullDecimalPrecision()
    {
        Candle candle = CreateCandle(47931.94000001m, 47931.94000003m);

        Assert.Equal(47931.94000003m, candle.HighPrice);
        Assert.Equal(47931.94000002m, candle.AveragePrice);
    }

    private static Candle CreateCandle(params Decimal[] prices)
    {
        Candle candle = new Candle();
        for(Int32 i = 0; i < prices.Length; i++)
        {
            candle.Enqueue(CreateTrade(i + 1, prices[i]));
        }

        return candle;
    }

    private static Trade CreateTrade(Int64 tradeId, Decimal price)
    {
        return new Trade(1797130440000 + tradeId, "BTCUSDT", tradeId, price, 0.01m, 1797130440000 + tradeId, false);
    }
}
