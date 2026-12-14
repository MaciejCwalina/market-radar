using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;

namespace MarketRadar.Contracts.Producer;

public class Producer<K, T> : IKafkaProducer<K,T>
    where T : class
{
    private readonly IProducer<K, T> _producer;
    private readonly String _topic;
    private readonly CachedSchemaRegistryClient _cachedRegistryClient;
    public Producer(CachedSchemaRegistryClient cachedRegistryClient, ProducerConfig conf, String topic)
    {
        this._topic = topic;
        this._cachedRegistryClient = cachedRegistryClient;
        this._producer = new ProducerBuilder<K, T>(conf).SetValueSerializer(new JsonSerializer<T>(this._cachedRegistryClient).AsSyncOverAsync()).Build();
    }

    public void Dispose()
    {
        this._cachedRegistryClient.Dispose();
        this._producer.Dispose();
    }

    public void Produce(K key, T message)
    {
        this._producer.Produce(this._topic, new Message<K, T> { Value = message, Key = key });
    }
}
