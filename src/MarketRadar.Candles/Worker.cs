using System.Threading.Channels;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using MarketRadar.Candles.Binance;
using MarketRadar.Contracts;
using MarketRadar.Contracts.Consumer;
using System.Reflection;
namespace MarketRadar.Candles;

public class Worker(ILogger<Worker> logger, ILoggerFactory loggerFactory) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("binance stream starting at {datetime}", DateTime.Now.ToString());
        PeriodicTimer timer = new PeriodicTimer(new TimeSpan(0,0,0,0,100));

        ConsumerConfig conf = new ConsumerConfig
        {
            BootstrapServers = "localhost:19092",
            GroupId = "test-consumer-group",
            GroupInstanceId = "candles-1",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        SchemaRegistryConfig schemaRegistryConfig = new SchemaRegistryConfig { Url = "http://localhost:18081" };
        CachedSchemaRegistryClient schemaRegistry = new CachedSchemaRegistryClient(schemaRegistryConfig);

        ILogger<BinanceDataSourceConsumer> binanceLogger = loggerFactory.CreateLogger<BinanceDataSourceConsumer>();
        Consumer<String, Trade> consumer = new Consumer<String, Trade>(schemaRegistry, conf);
        BinanceDataSourceConsumer binanceDataSource = new BinanceDataSourceConsumer(binanceLogger, consumer);

        while(await timer.WaitForNextTickAsync(stoppingToken))
        {
            Candle trades = binanceDataSource.AggregateTradesFor(new TimeSpan(0, 1, 0));
            //await Task.Delay(100, stoppingToken);
        }
    }
}
