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
using System.Xml;

namespace TypedConsumerConfig;

/// <summary>
/// A value of <c>auto.offset.reset</c>. Not an enum: besides its three fixed values the key takes
/// <c>by_duration:&lt;ISO 8601 duration&gt;</c>.
/// </summary>
public sealed class AutoOffsetReset
{
    private readonly string _text;

    private AutoOffsetReset(string text) => _text = text;

    /// <summary>Reset to the earliest offset.</summary>
    public static AutoOffsetReset Earliest { get; } = new("earliest");

    /// <summary>Reset to the latest offset.</summary>
    public static AutoOffsetReset Latest { get; } = new("latest");

    /// <summary>Do not reset: fail when the group has no committed offset.</summary>
    public static AutoOffsetReset None { get; } = new("none");

    /// <summary>Reset to the first record not older than <paramref name="duration"/>.</summary>
    public static AutoOffsetReset ByDuration(TimeSpan duration) =>
        duration < TimeSpan.Zero
            ? throw new ArgumentOutOfRangeException(nameof(duration), duration, "The duration must not be negative.")
            : new AutoOffsetReset("by_duration:" + XmlConvert.ToString(duration));

    /// <summary>The text the client parses.</summary>
    public override string ToString() => _text;
}
