using Confluent.Kafka;
using MarketRadar.Collector.Binance;
using Confluent.SchemaRegistry;
using MarketRadar.Contracts;
using MarketRadar.Contracts.Producer;

namespace MarketRadar.Collector;



public class Worker(ILogger<Worker> logger, ILoggerFactory loggerFactory) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("binance stream starting at {datetime}", DateTime.Now.ToString());
        ProducerConfig conf = new ProducerConfig { BootstrapServers = "localhost:19092", EnableIdempotence = true };
        SchemaRegistryConfig schemaRegistryConfig = new SchemaRegistryConfig { Url = "http://localhost:18081" };
        CachedSchemaRegistryClient schemaRegistry = new CachedSchemaRegistryClient(schemaRegistryConfig);

        ILogger<BinanceDataSourceProducer> binanceLogger = loggerFactory.CreateLogger<BinanceDataSourceProducer>();
        BinanceDataSourceProducer binanceCollector = new BinanceDataSourceProducer(
            binanceLogger,
            "wss://stream.binance.com:9443/ws/btcusdt@trade",
            producer: new Producer<String, Trade>(schemaRegistry, conf, "trades")
        );

        await binanceCollector.Connect();
        while (!stoppingToken.IsCancellationRequested)
        {
            await Task.Delay(100, stoppingToken);
        }
    }
}
