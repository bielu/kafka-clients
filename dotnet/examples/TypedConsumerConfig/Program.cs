// Copyright 2026 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// A proof of concept: typed consumer settings over the dictionary KafkaConsumer.Create takes.
// Without an argument it runs the checks that need no broker; with a broker address, also a round trip.

using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using Confluent.Kafka.Admin;
using Confluent.Kafka.Common;
using Confluent.Kafka.Common.Serialization;
using Confluent.Kafka.Consumer;
using Confluent.Kafka.Producer;
using TypedConsumerConfig;

string broker = args.Length > 0 ? args[0] : "localhost:9092";
int failures = 0;

Console.WriteLine("== Dictionary: what happens to a mistake");
Report("wrong type      max.poll.records = \"many\"", "max.poll.records", "many");
Report("mistyped key    max.pol.records = 10", "max.pol.records", 10);
Report("mistyped value  auto.offset.reset = \"earlyest\"", "auto.offset.reset", "earlyest");

Console.WriteLine("== Typed: the same dictionary");
ConsumerSettings all = new()
{
    BootstrapServers = [broker],
    GroupId = "g",
    GroupProtocol = GroupProtocol.CONSUMER,
    ClientId = "c",
    AutoOffsetReset = AutoOffsetReset.ByDuration(TimeSpan.FromSeconds(5)),
    IsolationLevel = IsolationLevel.READ_COMMITTED,
    EnableAutoCommit = false,
    AutoCommitIntervalMs = 1000,
    MaxPollRecords = 10,
    FetchMinBytes = 1,
    RetryBackoffMs = 200,
};
all.Set("fetch.max.wait.ms", 250);
Dictionary<string, object?> byHand = new()
{
    ["bootstrap.servers"] = new[] { broker },
    ["group.id"] = "g",
    ["group.protocol"] = "consumer",
    ["client.id"] = "c",
    ["auto.offset.reset"] = "by_duration:PT5S",
    ["isolation.level"] = "read_committed",
    ["enable.auto.commit"] = false,
    ["auto.commit.interval.ms"] = 1000,
    ["max.poll.records"] = 10,
    ["fetch.min.bytes"] = 1,
    ["retry.backoff.ms"] = 200L,
    ["fetch.max.wait.ms"] = 250,
};
Check("every property and Set(): same keys, values and value types as by hand", Same(all.ToDictionary(), byHand));
Check("Create accepts it", CreateError(all.ToDictionary()) is null);
Check("nothing set: an empty dictionary", new ConsumerSettings().ToDictionary().Count == 0);
Check("set back to null: no key", new ConsumerSettings { GroupId = "g", MaxPollRecords = null }.ToDictionary().Count == 1);
Check("a key given both ways is refused, in either order",
    Throws<InvalidOperationException>(() => new ConsumerSettings { MaxPollRecords = 1 }.Set("max.poll.records", 2).ToDictionary())
    && Throws<InvalidOperationException>(() =>
    {
        ConsumerSettings settings = new ConsumerSettings().Set("max.poll.records", 2);
        settings.MaxPollRecords = 1;
        settings.ToDictionary();
    }));
Check("a negative duration is refused", Throws<ArgumentOutOfRangeException>(() => AutoOffsetReset.ByDuration(TimeSpan.FromTicks(-1))));
TimeSpan[] durations = [TimeSpan.Zero, TimeSpan.FromMilliseconds(1.5), new TimeSpan(400, 3, 2, 1, 5)];
foreach (TimeSpan duration in durations)
{
    AutoOffsetReset reset = AutoOffsetReset.ByDuration(duration);
    Check($"Create accepts {reset}", CreateError(Minimal(reset).ToDictionary()) is null);
}

if (args.Length > 0)
{
    Console.WriteLine("== Typed: against a broker");
    string topic = "typed-config-" + Guid.NewGuid().ToString("N");
    Produce(topic);
    string[] earliest = Read(topic, AutoOffsetReset.Earliest, 4);
    Check($"Earliest reads all four: {string.Join(", ", earliest)}", earliest.SequenceEqual(["old-1", "old-2", "new-1", "new-2"]));
    string[] lastHour = Read(topic, AutoOffsetReset.ByDuration(TimeSpan.FromHours(1)), 2);
    Check($"ByDuration(1 h) skips the two-hour-old ones: {string.Join(", ", lastHour)}", lastHour.SequenceEqual(["new-1", "new-2"]));
}

Console.WriteLine(failures == 0 ? "All checks passed." : $"{failures} check(s) failed.");
return failures == 0 ? 0 : 1;

void Check(string what, bool ok)
{
    failures += ok ? 0 : 1;
    Console.WriteLine($"  {(ok ? "ok  " : "FAIL")} {what}");
}

ConsumerSettings Minimal(AutoOffsetReset reset) => new()
{
    BootstrapServers = [broker],
    GroupId = "typed-config-" + Guid.NewGuid().ToString("N"),
    GroupProtocol = GroupProtocol.CONSUMER,
    AutoOffsetReset = reset,
};

void Report(string what, string key, object value)
{
    Dictionary<string, object?> configs = new()
    {
        ["bootstrap.servers"] = broker,
        ["group.protocol"] = "consumer",
        [key] = value,
    };
    Exception? error = CreateError(configs);
    string outcome = error is null ? "accepted" : $"{error.GetType().Name}: {error.Message}";
    Console.WriteLine($"  {what}{Environment.NewLine}    compiles; Create: {outcome}");
}

static Exception? CreateError(Dictionary<string, object?> configs)
{
    try
    {
        KafkaConsumer<string, string>.Create(configs, new StringDeserializer(), new StringDeserializer()).Close();
        return null;
    }
    catch (Exception e)
    {
        return e;
    }
}

static bool Throws<T>(Action action)
    where T : Exception
{
    try
    {
        action();
        return false;
    }
    catch (T)
    {
        return true;
    }
}

static bool Same(Dictionary<string, object?> left, Dictionary<string, object?> right) =>
    left.Count == right.Count
    && left.All(entry => right.TryGetValue(entry.Key, out object? other)
        && entry.Value?.GetType() == other?.GetType()
        && StructuralComparisons.StructuralEqualityComparer.Equals(entry.Value, other));

// Two records stamped two hours ago and two stamped now, in one partition.
void Produce(string topic)
{
    Dictionary<string, object?> conf = new() { ["bootstrap.servers"] = broker };
    using (IAdmin admin = Admin.Create(conf))
    {
        admin.CreateTopics([new NewTopic(topic, 1, (short)1)]).All().Get();
    }

    long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
    long old = now - (long)TimeSpan.FromHours(2).TotalMilliseconds;
    using KafkaProducer<string, string> producer =
        KafkaProducer<string, string>.Create(conf, new StringSerializer(), new StringSerializer());
    (long Timestamp, string Value)[] records = [(old, "old-1"), (old, "old-2"), (now, "new-1"), (now, "new-2")];
    foreach ((long timestamp, string value) in records)
    {
        producer.Send(new ProducerRecord<string, string>(topic, 0, timestamp, null, value)).Get();
    }
}

// Reads with a new group until the expected count, then polls once more so that an extra record shows.
string[] Read(string topic, AutoOffsetReset reset, int expected)
{
    List<string> values = [];
    KafkaConsumer<string, string> consumer = KafkaConsumer<string, string>.Create(
        Minimal(reset).ToDictionary(), new StringDeserializer(), new StringDeserializer());
    try
    {
        consumer.Subscribe([topic]);
        DateTime deadline = DateTime.UtcNow.AddSeconds(30);
        while (values.Count < expected && DateTime.UtcNow < deadline)
        {
            values.AddRange(consumer.Poll(TimeSpan.FromSeconds(1)).Select(record => record.Value()!));
        }

        values.AddRange(consumer.Poll(TimeSpan.FromSeconds(2)).Select(record => record.Value()!));
    }
    finally
    {
        consumer.Close();
    }

    return [.. values];
}
