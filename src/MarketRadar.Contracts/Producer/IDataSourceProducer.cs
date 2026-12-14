namespace MarketRadar.Contracts.Producer;

public interface IDataSourceProducer<T>
{
    void Produce(T t);
}
