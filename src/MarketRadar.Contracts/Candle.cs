using System.Collections;
using System.Net.Http.Headers;

namespace MarketRadar.Contracts;



public class Candle
{
    private readonly Queue<Trade> _trades;

    public Decimal AveragePrice
    {
        get
        {
            return this._trades.Average(trade => trade.Price);
        }

        private set;
    }

    public Decimal HighPrice
    {
        get
        {
            return this._trades.Max(trade => trade.Price);
        }

        private set;
    }

    public Decimal LowPrice
    {
        get
        {
            return this._trades.Min(trade => trade.Price);
        }

        private set;
    }

    public Int32 Count { get { return this._trades.Count; } }

    public Candle()
    {
        this._trades = new Queue<Trade>();
    }

    public Candle(Int32 size)
    {
        this._trades = new Queue<Trade>(size);
    }

    public void Enqueue(Trade trade)
    {
        this._trades.Enqueue(trade);
    }

    public Trade this[Int32 i]
    {
        get => this._trades.ElementAt(i);
    }
}
