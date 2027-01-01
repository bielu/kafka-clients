# Typed consumer configuration: proof of concept

For [discussion #433](https://github.com/confluentinc/kafka-clients/discussions/433). `ConsumerSettings` has typed
properties for 11 consumer keys and builds the dictionary `KafkaConsumer.Create` already takes. It is hand-written and
runs on the published `Confluent.Kafka` 4.4.0-beta.1 package: the client is unchanged.

```csharp
ConsumerSettings settings = new()
{
    BootstrapServers = ["localhost:9092"],
    GroupId = "my-group",
    GroupProtocol = GroupProtocol.CONSUMER,
    AutoOffsetReset = AutoOffsetReset.ByDuration(TimeSpan.FromHours(1)),
    MaxPollRecords = 10,
};
settings.Set("fetch.max.wait.ms", 250); // any other key

var consumer = KafkaConsumer<string, string>.Create(
    settings.ToDictionary(), new StringDeserializer(), new StringDeserializer());
```

| Mistake | Dictionary | `ConsumerSettings` |
|---|---|---|
| `max.poll.records` = `"many"` | compiles, `ConfigException` from `Create` | CS0029 |
| `max.pol.records` = `10` | compiles, accepted by `Create`; nothing shown by default, one INFO line with `RUST_LOG=info` | CS0117 |
| `auto.offset.reset` = `"earlyest"` | compiles, `ConfigException` from `Create` | CS0117 |

An unset property adds no key, so the defaults stay the client's. A key given both by its property and by `Set` throws.
Ranges (`max.poll.records` at least 1) are still checked by the client, in `Create`.

```bash
dotnet run -f net10.0                      # the checks that need no broker
dotnet run -f net10.0 -- localhost:9092    # also reads from a broker, in a topic it creates and leaves there
dotnet build -f net10.0 -p:Mistakes=true   # expected to fail: the three compiler errors
```
