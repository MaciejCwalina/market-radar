namespace MarketRadar.Contracts.Consumer;

public interface IKafkaConsumer<K,T> : IDisposable
where T : class
{
    public void Subscribe(String topic);
    public T? Consume();
    public new void Dispose();
}
