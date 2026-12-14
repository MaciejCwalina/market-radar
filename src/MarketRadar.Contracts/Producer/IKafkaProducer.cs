namespace MarketRadar.Contracts.Producer;

public interface IKafkaProducer<K,T> : IDisposable
{
    public new void Dispose();
    public void Produce(K key, T message);
}
