using System.Text.Json.Serialization;

namespace MarketRadar.Contracts;

/// <summary>
/// One trade from the Binance trade stream (&lt;symbol&gt;@trade).
/// Event type "e" and the undocumented "M" flag are ignored
/// (System.Text.Json skips unknown properties by default).
/// </summary>
public record Trade(
    // When Binance sent the message, in ms since 1970.
    [property: JsonPropertyName("E")] long EventTime,

    // Pair, e.g. "BTCUSDT".
    [property: JsonPropertyName("s")] string Symbol,

    // Increases per symbol.
    [property: JsonPropertyName("t")] long TradeId,

    // Sent as a string so no precision is lost.
    [property: JsonPropertyName("p"), JsonNumberHandling(JsonNumberHandling.AllowReadingFromString)] decimal Price,

    // In the base asset (BTC for BTCUSDT).
    [property: JsonPropertyName("q"), JsonNumberHandling(JsonNumberHandling.AllowReadingFromString)] decimal Quantity,

    // When the trade happened, in ms since 1970. Use this one for candles.
    [property: JsonPropertyName("T")] long TradeTime,

    // true = the seller placed the order that caused the trade (market sell).
    [property: JsonPropertyName("m")] bool BuyerIsMaker);
