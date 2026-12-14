using System.Net.WebSockets;
using System.Text.Json;
using System.Text.Json.Serialization;
using MarketRadar.Contracts;
using MarketRadar.Contracts.Producer;
using Websocket.Client;

namespace MarketRadar.Collector.Binance;

public class BinanceDataSourceProducer : IDataSourceProducer<Trade>, IDisposable
{
    private readonly WebsocketClient _webSocketClient; //IDisposable.
    private readonly ILogger<BinanceDataSourceProducer> _logger;
    private readonly IKafkaProducer<String, Trade> _producer;
    public BinanceDataSourceProducer(
        ILogger<BinanceDataSourceProducer> logger,
        String binanceWebSocketUrl,
        IKafkaProducer<String, Trade> producer)
    {
        this._logger = logger;
        this._producer = producer;
        this._webSocketClient = new WebsocketClient(new Uri(binanceWebSocketUrl));
    }

    public void Dispose()
    {
        this._webSocketClient.Dispose();
        this._producer?.Dispose();
    }

    public async Task Connect()
    {
        this._webSocketClient.MessageReceived.Subscribe(msg =>
        {
            this._logger.LogInformation("Event Type is {eventType}", msg.MessageType);
            if (string.IsNullOrWhiteSpace(msg.Text))
            {
                this._logger.LogWarning("msg.text is null");
                return;
            }

            this.Produce(JsonSerializer.Deserialize<Trade>(msg.Text)!);
        });

        await this._webSocketClient.Start();
    }

    public void Produce(Trade trade)
    {
        this._producer.Produce(trade.Symbol, trade);
    }
}
