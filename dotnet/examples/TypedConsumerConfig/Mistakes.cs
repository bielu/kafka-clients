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

// Not part of the normal build: `dotnet build -p:Mistakes=true` shows the compiler refusing the three mistakes
// Program.cs makes with the dictionary.

using TypedConsumerConfig;

internal static class Mistakes
{
    internal static readonly ConsumerSettings WrongType = new() { MaxPollRecords = "many" };

    internal static readonly ConsumerSettings MistypedKey = new() { MaxPolRecords = 10 };

    internal static readonly ConsumerSettings MistypedValue = new() { AutoOffsetReset = AutoOffsetReset.Earlyest };
}
