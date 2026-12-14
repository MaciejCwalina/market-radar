namespace MarketRadar.Contracts.Consumer;

public interface IDataSourceConsumer<T>
{
    T? Consume();
}
