using MarketRadar.Contracts;
using MarketRadar.Contracts.Consumer;

namespace MarketRadar.Candles.Binance;

class BinanceDataSourceConsumer : IDataSourceConsumer<Trade>, IDisposable
{
    private ILogger<BinanceDataSourceConsumer> _logger;
    private readonly IKafkaConsumer<String, Trade> _consumer;
    private Trade? _nextTrade = null;
    public BinanceDataSourceConsumer(ILogger<BinanceDataSourceConsumer> logger, IKafkaConsumer<String, Trade> consumer)
    {
        this._consumer = consumer;
        this._logger = logger;
        this._consumer.Subscribe("trades");
    }

    public Trade? Consume()
    {
        return this._consumer.Consume();
    }

    public Candle AggregateTradesFor(TimeSpan time)
    {
        Candle candles = new Candle();
        Trade? trade = this._nextTrade is null ? this.Consume() : this._nextTrade;
        if (trade is null)
        {
            throw new NullReferenceException();
        }

        candles.Enqueue(trade);
        Int64 currentTimeMin = trade!.TradeTime / 60_000;
        Int64 nextTimeMin = currentTimeMin + time.Minutes;

        while (currentTimeMin < nextTimeMin)
        {
            Trade? currentTrade = this._consumer.Consume();
            if (currentTrade is null)
            {
                this._logger.LogError($"{nameof(currentTrade)} is null");
                continue;
            }

            currentTimeMin = currentTrade!.TradeTime / 60_000;
            //Because the time can change as we get the trade in the while loop so
            //in fact we check whether trade-1 is less than nextTimeMin
            if(currentTimeMin < nextTimeMin)
            {
                candles.Enqueue(currentTrade);
                continue;
            }

            this._nextTrade = currentTrade;
        }

        return candles;
    }

    public void Dispose()
    {
        this._consumer.Dispose();
    }
}
