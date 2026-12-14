using System.Text.Json;
using MarketRadar.Contracts;

namespace MarketRadar.Collector.Tests.Binance;

/// <summary>
/// Real messages from the Binance trade stream (captured 2026-12-13) parsed into <see cref="Trade"/>.
/// </summary>
public class BinanceTradeJsonTests
{
    private const String BuyerIsMakerMessage =
        """{"e":"trade","E":1797130480522,"s":"BTCUSDT","t":7021566740,"p":"47931.94000000","q":"0.00191000","T":1797130480522,"m":true,"M":true}""";

    private const String BuyerIsTakerMessage =
        """{"e":"trade","E":1797175888457,"s":"BTCUSDT","t":7023215478,"p":"47945.68000000","q":"0.01042000","T":1797175888457,"m":false,"M":true}""";

    [Fact]
    public void Deserialize_MapsEveryField()
    {
        Trade? trade = JsonSerializer.Deserialize<Trade>(BuyerIsMakerMessage);

        Assert.NotNull(trade);
        Assert.Equal(1797130480522, trade.EventTime);
        Assert.Equal("BTCUSDT", trade.Symbol);
        Assert.Equal(7021566740, trade.TradeId);
        Assert.Equal(47931.94m, trade.Price);
        Assert.Equal(0.00191m, trade.Quantity);
        Assert.Equal(1797130480522, trade.TradeTime);
        Assert.True(trade.BuyerIsMaker);
    }

    [Fact]
    public void Deserialize_PriceAndQuantityKeepAllDecimals()
    {
        Trade? trade = JsonSerializer.Deserialize<Trade>(BuyerIsMakerMessage);

        Assert.NotNull(trade);
        Assert.Equal("47931.94000000", trade.Price.ToString(System.Globalization.CultureInfo.InvariantCulture));
        Assert.Equal("0.00191000", trade.Quantity.ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    [Fact]
    public void Deserialize_BuyerIsMakerFalse_IsMappedToFalse()
    {
        Trade? trade = JsonSerializer.Deserialize<Trade>(BuyerIsTakerMessage);

        Assert.NotNull(trade);
        Assert.False(trade.BuyerIsMaker);
    }

    [Fact]
    public void Deserialize_LowercaseEAndUppercaseEAreNotMixedUp()
    {
        // "e" is the event type ("trade"), "E" the event time; only "E" maps to EventTime.
        Trade? trade = JsonSerializer.Deserialize<Trade>(BuyerIsMakerMessage);

        Assert.NotNull(trade);
        Assert.Equal(1797130480522, trade.EventTime);
    }

    [Fact]
    public void Deserialize_CombinedStreamEnvelope_IsNotATrade()
    {
        // Combined streams wrap the trade in {"stream":..., "data":{...}}; parsing that directly yields an empty trade.
        String envelope = "{\"stream\":\"btcusdt@trade\",\"data\":" + BuyerIsMakerMessage + "}";

        Trade? trade = JsonSerializer.Deserialize<Trade>(envelope);

        Assert.NotNull(trade);
        Assert.Null(trade.Symbol);
        Assert.Equal(0, trade.TradeId);
    }
}
