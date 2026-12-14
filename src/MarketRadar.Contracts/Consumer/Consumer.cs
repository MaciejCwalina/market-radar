using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;

namespace MarketRadar.Contracts.Consumer;

public class Consumer<K, T> : IKafkaConsumer<K,T>
    where T : class
    where K : class
{

    private readonly IConsumer<K, T> _consumer;
    private readonly CachedSchemaRegistryClient _cachedRegistryClient;

    public Consumer(CachedSchemaRegistryClient cachedRegistryClient, ConsumerConfig conf)
    {
        this._cachedRegistryClient = cachedRegistryClient;
        this._consumer = new ConsumerBuilder<K, T>(conf).SetValueDeserializer(new JsonDeserializer<T>(cachedRegistryClient).AsSyncOverAsync()).Build();
    }

    public void Subscribe(String topic)
    {
        this._consumer.Subscribe(topic);
    }

    public T? Consume()
    {
        return this._consumer.Consume().Message.Value;
    }

    public void Dispose()
    {
        this._consumer.Close();
        this._consumer.Dispose();
        this._cachedRegistryClient.Dispose();
    }
}

