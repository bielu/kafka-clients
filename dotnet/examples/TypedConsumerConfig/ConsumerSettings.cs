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

using System;
using System.Collections.Generic;
using System.Linq;
using Confluent.Kafka.Common;
using Confluent.Kafka.Consumer;

namespace TypedConsumerConfig;

/// <summary>
/// Typed properties for some of the consumer's keys. It only builds the dictionary
/// <c>KafkaConsumer.Create</c> already takes: a property left unset adds no key, so every default stays the client's.
/// </summary>
/// <remarks>
/// Each property is its key in PascalCase (<c>max.poll.records</c>: <c>MaxPollRecords</c>), with the key's
/// <c>ConfigDef</c> type and Java's unit.
/// </remarks>
public sealed class ConsumerSettings
{
    private readonly Dictionary<string, object> _typed = new(StringComparer.Ordinal);
    private readonly Dictionary<string, object?> _custom = new(StringComparer.Ordinal);

    public IReadOnlyList<string>? BootstrapServers
    {
        get => (IReadOnlyList<string>?)Get(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG);
        set => Put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, value?.ToArray());
    }

    public string? GroupId
    {
        get => (string?)Get(ConsumerConfig.GROUP_ID_CONFIG);
        set => Put(ConsumerConfig.GROUP_ID_CONFIG, value);
    }

    public GroupProtocol? GroupProtocol
    {
        get => (GroupProtocol?)Get(ConsumerConfig.GROUP_PROTOCOL_CONFIG);
        set => Put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, value);
    }

    public string? ClientId
    {
        get => (string?)Get(ConsumerConfig.CLIENT_ID_CONFIG);
        set => Put(ConsumerConfig.CLIENT_ID_CONFIG, value);
    }

    public AutoOffsetReset? AutoOffsetReset
    {
        get => (AutoOffsetReset?)Get(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG);
        set => Put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, value);
    }

    public IsolationLevel? IsolationLevel
    {
        get => (IsolationLevel?)Get(ConsumerConfig.ISOLATION_LEVEL_CONFIG);
        set => Put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, value);
    }

    public bool? EnableAutoCommit
    {
        get => (bool?)Get(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG);
        set => Put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, value);
    }

    public int? AutoCommitIntervalMs
    {
        get => (int?)Get(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG);
        set => Put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, value);
    }

    public int? MaxPollRecords
    {
        get => (int?)Get(ConsumerConfig.MAX_POLL_RECORDS_CONFIG);
        set => Put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, value);
    }

    public int? FetchMinBytes
    {
        get => (int?)Get(ConsumerConfig.FETCH_MIN_BYTES_CONFIG);
        set => Put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, value);
    }

    public long? RetryBackoffMs
    {
        get => (long?)Get(ConsumerConfig.RETRY_BACKOFF_MS_CONFIG);
        set => Put(ConsumerConfig.RETRY_BACKOFF_MS_CONFIG, value);
    }

    /// <summary>Sets any key, as in the dictionary: one with no property here, or a value its property cannot hold.</summary>
    public ConsumerSettings Set(string key, object? value)
    {
        _custom[key] = value;
        return this;
    }

    /// <summary>The dictionary to pass to <c>Create</c>, a new one on each call.</summary>
    /// <exception cref="InvalidOperationException">A key was given both by its property and by <see cref="Set"/>.</exception>
    public Dictionary<string, object?> ToDictionary()
    {
        Dictionary<string, object?> configs = new(_custom, StringComparer.Ordinal);
        foreach (KeyValuePair<string, object> entry in _typed)
        {
            if (configs.ContainsKey(entry.Key))
            {
                throw new InvalidOperationException($"'{entry.Key}' is set both by its property and by Set().");
            }

            configs.Add(entry.Key, entry.Value switch
            {
                AutoOffsetReset reset => reset.ToString(),
                IsolationLevel level => IsolationLevelMethods.ToString(level),
                GroupProtocol protocol => protocol.ToString().ToLowerInvariant(),
                string[] list => list.ToArray(),
                _ => entry.Value,
            });
        }

        return configs;
    }

    private object? Get(string key) => _typed.TryGetValue(key, out object? value) ? value : null;

    private void Put(string key, object? value)
    {
        if (value is null)
        {
            _typed.Remove(key);
        }
        else
        {
            _typed[key] = value;
        }
    }
}
