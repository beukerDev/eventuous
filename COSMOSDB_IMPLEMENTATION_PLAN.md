# CosmosDB Implementation Plan for Eventuous

## Executive Summary

This document outlines the complete implementation plan for adding Azure CosmosDB support to Eventuous, covering both event store and projection capabilities. The implementation follows Test-Driven Development (TDD) using existing Eventuous test infrastructure, ensuring full compatibility with the framework's patterns and conventions.

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Code Style Guidelines](#code-style-guidelines)
3. [Project Structure](#project-structure)
4. [Implementation Phases](#implementation-phases)
5. [Technical Specifications](#technical-specifications)
6. [Testing Strategy](#testing-strategy)
7. [Success Criteria](#success-criteria)

## Architecture Overview

### Core Design Principles

- **Test-Driven Development**: Reuse existing Eventuous test base classes
- **Pattern Consistency**: Follow PostgreSQL and SQL Server implementation patterns
- **Direct Change Feed API**: Use CosmosDB Change Feed API directly (no Change Feed Processor)
- **Partition Strategy**: Use stream name as partition key for optimal performance
- **Optimistic Concurrency**: Leverage ETags for version control

### Key Components

```
CosmosDB Event Store
├── IEventStore Implementation
├── Direct Change Feed API Integration
├── Subscription Management
└── Checkpoint Store

CosmosDB Projections
├── Projector Base Class
├── Operation Builders (Insert/Update/Delete/Bulk)
├── Document State Management
└── Checkpoint Batching
```

## Code Style Guidelines

Based on `.editorconfig` requirements:

### Formatting Rules

```csharp
// Braces on same line (K&R style)
public class CosmosDbEventStore : IEventStore {
    private readonly Container _container;
    
    // Expression-bodied members where appropriate
    public Task<bool> StreamExists(StreamName stream, CancellationToken ct) 
        => CheckStreamExistsAsync(stream, ct);
    
    // File-scoped namespaces
    namespace Eventuous.CosmosDb;
    
    // var usage for type-apparent cases
    var client = new CosmosClient(connectionString);
    var response = await container.ReadItemAsync<EventDocument>(id);
    
    // Target-typed new
    List<StreamEvent> events = new();
    
    // Pattern matching with not null
    if (document is not null) {
        // Process document
    }
}
```

### Naming Conventions

- **Types/Namespaces**: PascalCase (`CosmosDbEventStore`, `EventDocument`)
- **Parameters**: camelCase (`streamName`, `expectedVersion`)
- **Private fields**: camelCase with underscore (`_container`, `_serializer`)
- **Private static readonly**: PascalCase (`DefaultOptions`, `MaxRetries`)

### Line Length & Spacing

- Maximum line length: 200 characters
- Indent size: 4 spaces
- Single blank line around types
- No blank lines around auto-properties
- Blank line before control transfer statements

## Project Structure

```
src/
└── CosmosDb/
    ├── src/
    │   ├── Eventuous.CosmosDb/
    │   │   ├── Eventuous.CosmosDb.csproj
    │   │   ├── CosmosDbEventStore.cs
    │   │   ├── CosmosDbConnection.cs
    │   │   ├── CosmosDbSerializer.cs
    │   │   ├── CosmosDbCheckpointStore.cs
    │   │   ├── Subscriptions/
    │   │   │   ├── CosmosDbSubscription.cs
    │   │   │   ├── CosmosDbChangeFeedReader.cs
    │   │   │   └── ChangeFeedPosition.cs
    │   │   ├── Documents/
    │   │   │   ├── EventDocument.cs
    │   │   │   └── CheckpointDocument.cs
    │   │   └── Extensions/
    │   │       └── ServiceCollectionExtensions.cs
    │   │
    │   └── Eventuous.Projections.CosmosDb/
    │       ├── Eventuous.Projections.CosmosDb.csproj
    │       ├── CosmosDbProjector.cs
    │       ├── CosmosDbProjectorBuilder.cs
    │       ├── CosmosProjectedDocument.cs
    │       ├── Operations/
    │       │   ├── CosmosDbOperation.cs
    │       │   ├── InsertOperation.cs
    │       │   ├── UpdateOperation.cs
    │       │   ├── DeleteOperation.cs
    │       │   └── BulkOperation.cs
    │       └── Extensions/
    │           └── ServiceCollectionExtensions.cs
    │
    └── test/
        ├── Eventuous.Tests.CosmosDb/
        │   ├── Eventuous.Tests.CosmosDb.csproj
        │   ├── Store/
        │   │   ├── StoreFixture.cs
        │   │   └── StoreTests.cs
        │   ├── Subscriptions/
        │   │   ├── SubscriptionFixture.cs
        │   │   └── SubscriptionTests.cs
        │   └── Fixtures/
        │       └── CosmosDbContainer.cs
        │
        └── Eventuous.Tests.Projections.CosmosDb/
            ├── Eventuous.Tests.Projections.CosmosDb.csproj
            ├── Projections/
            │   ├── ProjectionFixture.cs
            │   └── ProjectionTests.cs
            └── Domain/
                └── TestProjections.cs
```

## Implementation Phases

### Phase 1: Foundation (Week 1)

#### 1.1 Project Setup
```bash
# Create project structure
dotnet new classlib -n Eventuous.CosmosDb -o src/CosmosDb/src/Eventuous.CosmosDb
dotnet new classlib -n Eventuous.Tests.CosmosDb -o src/CosmosDb/test/Eventuous.Tests.CosmosDb

# Add to solution
dotnet sln add src/CosmosDb/src/Eventuous.CosmosDb/Eventuous.CosmosDb.csproj
dotnet sln add src/CosmosDb/test/Eventuous.Tests.CosmosDb/Eventuous.Tests.CosmosDb.csproj

# Add references
dotnet add src/CosmosDb/src/Eventuous.CosmosDb reference src/Core/src/Eventuous
dotnet add src/CosmosDb/test/Eventuous.Tests.CosmosDb reference src/Core/test/Eventuous.Tests.Persistence.Base
```

#### 1.2 Container Setup
```csharp
// Fixtures/CosmosDbContainer.cs
namespace Eventuous.Tests.CosmosDb.Fixtures;

public static class CosmosDbContainer {
    public static CosmosDbContainer Create() 
        => new CosmosDbBuilder()
            .WithImage("mcr.microsoft.com/cosmosdb/linux/azure-cosmos-emulator:latest")
            .WithPortBinding(8081, 8081)
            .WithPortBinding(10251, 10251)
            .WithPortBinding(10252, 10252)
            .WithPortBinding(10253, 10253)
            .WithPortBinding(10254, 10254)
            .WithEnvironment("AZURE_COSMOS_EMULATOR_PARTITION_COUNT", "10")
            .WithEnvironment("AZURE_COSMOS_EMULATOR_ENABLE_DATA_PERSISTENCE", "false")
            .WithEnvironment("AZURE_COSMOS_EMULATOR_IP_ADDRESS_OVERRIDE", "127.0.0.1")
            .WithWaitStrategy(Wait.ForUnixContainer()
                .UntilHttpRequestIsSucceeded(r => r
                    .ForPort(8081)
                    .ForPath("/_explorer/index.html")
                    .WithMethod(HttpMethod.Get)))
            .Build();
}
```

#### 1.3 Test Fixture
```csharp
// Store/StoreFixture.cs
namespace Eventuous.Tests.CosmosDb.Store;

public class StoreFixture() : StoreFixtureBase<CosmosDbContainer>(LogLevel.Information) {
    protected CosmosClient CosmosClient { get; private set; } = null!;
    protected Database Database { get; private set; } = null!;
    readonly string _databaseName = $"eventuous_{Guid.NewGuid():N}";

    protected override void SetupServices(IServiceCollection services) {
        var connectionString = Container.GetConnectionString();
        services.AddEventuousCosmosDb(connectionString, _databaseName, true);
        services.AddEventStore<CosmosDbEventStore>();
    }

    protected override void GetDependencies(IServiceProvider provider) {
        CosmosClient = provider.GetRequiredService<CosmosClient>();
        Database = provider.GetRequiredService<Database>();
    }

    protected override CosmosDbContainer CreateContainer() => CosmosDbContainer.Create();
}
```

#### 1.4 Test Classes (Inheriting Base Tests)
```csharp
// Store/StoreTests.cs
namespace Eventuous.Tests.CosmosDb.Store;

[InheritsTests]
[ClassDataSource<StoreFixture>]
public class Append(StoreFixture fixture) : StoreAppendTests<StoreFixture>(fixture);

[InheritsTests]
[ClassDataSource<StoreFixture>]
public class Read(StoreFixture fixture) : StoreReadTests<StoreFixture>(fixture);

[InheritsTests]
[ClassDataSource<StoreFixture>]
public class OtherMethods(StoreFixture fixture) : StoreOtherOpsTests<StoreFixture>(fixture);
```

### Phase 2: Event Store Core (Week 2-3)

#### 2.1 Document Models
```csharp
// Documents/EventDocument.cs
namespace Eventuous.CosmosDb.Documents;

public record EventDocument {
    [JsonPropertyName("id")]
    public string Id { get; init; } = null!; // Format: {streamName}#{eventNumber:D10}
    
    [JsonPropertyName("partitionKey")]
    public string PartitionKey { get; init; } = null!; // Stream name
    
    public string StreamName { get; init; } = null!;
    public long EventNumber { get; init; }
    public long GlobalPosition { get; init; }
    public string EventType { get; init; } = null!;
    public JsonDocument Data { get; init; } = null!;
    public JsonDocument? Metadata { get; init; }
    public DateTime Created { get; init; }
    
    [JsonPropertyName("_etag")]
    public string? ETag { get; init; }
    
    [JsonPropertyName("_ts")]
    public long Timestamp { get; init; }
}
```

#### 2.2 Event Store Implementation
```csharp
// CosmosDbEventStore.cs
namespace Eventuous.CosmosDb;

public class CosmosDbEventStore : IEventStore {
    readonly Container _container;
    readonly IEventSerializer _serializer;
    readonly IMetadataSerializer _metadataSerializer;
    readonly CosmosDbEventStoreOptions _options;
    
    public CosmosDbEventStore(
        CosmosClient client,
        IEventSerializer serializer,
        IMetadataSerializer metadataSerializer,
        CosmosDbEventStoreOptions options) {
        _container = client.GetContainer(options.DatabaseName, options.ContainerName);
        _serializer = serializer;
        _metadataSerializer = metadataSerializer;
        _options = options;
    }
    
    public async Task<AppendEventsResult> AppendEvents(
        StreamName stream,
        ExpectedStreamVersion expectedVersion,
        IReadOnlyCollection<NewStreamEvent> events,
        CancellationToken cancellationToken) {
        
        // Implementation with optimistic concurrency using ETags
        var currentVersion = await GetStreamVersion(stream, cancellationToken);
        ValidateExpectedVersion(stream, currentVersion, expectedVersion);
        
        var batch = _container.CreateTransactionalBatch(new PartitionKey(stream.ToString()));
        var eventNumber = currentVersion + 1;
        var globalPosition = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        
        foreach (var evt in events) {
            var document = CreateEventDocument(stream, eventNumber++, evt, globalPosition++);
            batch.CreateItem(document);
        }
        
        var response = await batch.ExecuteAsync(cancellationToken);
        
        if (!response.IsSuccessStatusCode) {
            throw new CosmosDbException($"Failed to append events: {response.StatusCode}");
        }
        
        return new AppendEventsResult(globalPosition, eventNumber - 1);
    }
    
    public async IAsyncEnumerable<StreamEvent> ReadEvents(
        StreamName stream,
        StreamReadPosition start,
        int count,
        bool failIfNotFound,
        [EnumeratorCancellation] CancellationToken cancellationToken) {
        
        var query = new QueryDefinition(
            "SELECT * FROM c WHERE c.partitionKey = @stream AND c.eventNumber >= @start ORDER BY c.eventNumber")
            .WithParameter("@stream", stream.ToString())
            .WithParameter("@start", start.Value);
        
        var iterator = _container.GetItemQueryIterator<EventDocument>(
            query,
            requestOptions: new QueryRequestOptions {
                PartitionKey = new PartitionKey(stream.ToString()),
                MaxItemCount = count
            });
        
        var found = false;
        
        while (iterator.HasMoreResults) {
            var response = await iterator.ReadNextAsync(cancellationToken);
            
            foreach (var doc in response) {
                found = true;
                yield return ConvertToStreamEvent(doc);
            }
            
            if (response.Count >= count) break;
        }
        
        if (!found && failIfNotFound) {
            throw StreamNotFound.For(stream);
        }
    }
    
    public async Task<bool> StreamExists(StreamName stream, CancellationToken cancellationToken) {
        var query = new QueryDefinition(
            "SELECT VALUE COUNT(1) FROM c WHERE c.partitionKey = @stream")
            .WithParameter("@stream", stream.ToString());
        
        var iterator = _container.GetItemQueryIterator<int>(
            query,
            requestOptions: new QueryRequestOptions {
                PartitionKey = new PartitionKey(stream.ToString()),
                MaxItemCount = 1
            });
        
        if (iterator.HasMoreResults) {
            var response = await iterator.ReadNextAsync(cancellationToken);
            return response.FirstOrDefault() > 0;
        }
        
        return false;
    }
}
```

### Phase 3: Change Feed Integration (Week 3-4)

#### 3.1 Change Feed Reader
```csharp
// Subscriptions/CosmosDbChangeFeedReader.cs
namespace Eventuous.CosmosDb.Subscriptions;

public class CosmosDbChangeFeedReader {
    readonly Container _container;
    readonly string _processorName;
    readonly ILogger<CosmosDbChangeFeedReader> _logger;
    
    public async IAsyncEnumerable<EventDocument> ReadChangeFeed(
        string? continuationToken,
        [EnumeratorCancellation] CancellationToken cancellationToken) {
        
        var changeFeedStartFrom = continuationToken != null
            ? ChangeFeedStartFrom.ContinuationToken(continuationToken)
            : ChangeFeedStartFrom.Beginning();
        
        var changeFeedIterator = _container.GetChangeFeedIterator<EventDocument>(
            changeFeedStartFrom,
            ChangeFeedMode.Incremental,
            new ChangeFeedRequestOptions {
                PageSizeHint = 100
            });
        
        while (changeFeedIterator.HasMoreResults) {
            try {
                var response = await changeFeedIterator.ReadNextAsync(cancellationToken);
                
                foreach (var item in response) {
                    yield return item;
                }
                
                // Store continuation token for resumption
                if (!string.IsNullOrEmpty(response.ContinuationToken)) {
                    await StoreContinuationToken(response.ContinuationToken, cancellationToken);
                }
            }
            catch (CosmosException ex) when (ex.StatusCode == HttpStatusCode.NotModified) {
                // No new changes, wait before retry
                await Task.Delay(TimeSpan.FromSeconds(1), cancellationToken);
            }
        }
    }
}
```

#### 3.2 Subscription Implementation
```csharp
// Subscriptions/CosmosDbSubscription.cs
namespace Eventuous.CosmosDb.Subscriptions;

public class CosmosDbSubscription : EventSubscription<CosmosDbSubscriptionOptions> {
    readonly CosmosDbChangeFeedReader _changeFeedReader;
    readonly ICheckpointStore _checkpointStore;
    
    protected override async ValueTask Subscribe(CancellationToken cancellationToken) {
        var checkpoint = await _checkpointStore.GetLastCheckpoint(
            Options.SubscriptionId, 
            cancellationToken);
        
        await foreach (var document in _changeFeedReader.ReadChangeFeed(
            checkpoint?.Position?.ToString(), 
            cancellationToken)) {
            
            var evt = ConvertToConsumeContext(document);
            await Handler.HandleEvent(evt, cancellationToken);
            
            if (Options.CommitPosition) {
                await _checkpointStore.StoreCheckpoint(
                    new Checkpoint(Options.SubscriptionId, document.GlobalPosition),
                    false,
                    cancellationToken);
            }
        }
    }
}
```

### Phase 4: Projections (Week 4-5)

#### 4.1 Projector Base Class
```csharp
// CosmosDbProjector.cs
namespace Eventuous.Projections.CosmosDb;

public abstract class CosmosDbProjector<T> : EventHandler 
    where T : CosmosProjectedDocument {
    
    readonly Container _container;
    readonly CosmosDbProjectorOptions _options;
    
    protected void On<TEvent>(
        Func<TEvent, string> getId,
        Func<MessageConsumeContext<TEvent>, CosmosDbOperation> operation) 
        where TEvent : class {
        
        base.On<TEvent>(async ctx => {
            var op = operation(ctx);
            var result = await op.ExecuteAsync(_container, ctx.CancellationToken);
            
            return result.IsSuccess 
                ? EventHandlingStatus.Success 
                : EventHandlingStatus.Failed;
        });
    }
    
    protected CosmosDbOperationBuilder<TEvent> OnEvent<TEvent>() 
        where TEvent : class 
        => new(_container);
}
```

#### 4.2 Operation Builders
```csharp
// Operations/CosmosDbOperationBuilder.cs
namespace Eventuous.Projections.CosmosDb.Operations;

public class CosmosDbOperationBuilder<TEvent> where TEvent : class {
    readonly Container _container;
    
    public UpdateOperationBuilder<TEvent, T> UpdateOne<T>(Func<TEvent, string> getId) 
        where T : CosmosProjectedDocument 
        => new(_container, getId);
    
    public InsertOperationBuilder<TEvent, T> InsertOne<T>() 
        where T : CosmosProjectedDocument 
        => new(_container);
    
    public DeleteOperationBuilder<TEvent> DeleteOne(Func<TEvent, string> getId) 
        => new(_container, getId);
    
    public BulkOperationBuilder<TEvent> Bulk() 
        => new(_container);
}

public class UpdateOperationBuilder<TEvent, T> 
    where TEvent : class 
    where T : CosmosProjectedDocument {
    
    readonly List<Action<T, TEvent>> _updates = new();
    
    public UpdateOperationBuilder<TEvent, T> Set<TValue>(
        Expression<Func<T, TValue>> field, 
        Func<TEvent, TValue> getValue) {
        
        _updates.Add((doc, evt) => {
            var property = GetPropertyInfo(field);
            property.SetValue(doc, getValue(evt));
        });
        
        return this;
    }
    
    public CosmosDbOperation Build() => new UpdateOperation<T>(_id, _updates);
}
```

#### 4.3 Sample Projection
```csharp
// Example projection implementation
public class BookingProjection : CosmosDbProjector<BookingDocument> {
    public BookingProjection(Container container) : base(container) {
        On<BookingCreated>(
            evt => evt.BookingId,
            b => b.InsertOne<BookingDocument>()
                .Document(ctx => new BookingDocument {
                    Id = ctx.Message.BookingId,
                    PartitionKey = ctx.Message.BookingId,
                    CustomerName = ctx.Message.CustomerName,
                    RoomId = ctx.Message.RoomId,
                    CheckIn = ctx.Message.CheckIn,
                    CheckOut = ctx.Message.CheckOut,
                    StreamPosition = ctx.StreamPosition,
                    GlobalPosition = ctx.GlobalPosition
                }));
        
        On<PaymentReceived>(
            evt => evt.BookingId,
            b => b.UpdateOne<BookingDocument>(evt => evt.BookingId)
                .Set(x => x.PaymentStatus, _ => "Paid")
                .Set(x => x.PaymentAmount, evt => evt.Amount)
                .Set(x => x.PaymentDate, evt => evt.PaymentDate));
        
        On<BookingCancelled>(
            evt => evt.BookingId,
            b => b.DeleteOne(evt => evt.BookingId));
    }
}
```

### Phase 5: Integration Testing (Week 5-6)

#### 5.1 Subscription Tests
```csharp
// Subscriptions/SubscriptionTests.cs
namespace Eventuous.Tests.CosmosDb.Subscriptions;

[InheritsTests]
[ClassDataSource<SubscriptionFixture>]
public class CatchUp(SubscriptionFixture fixture) 
    : SubscriptionTestsBase<SubscriptionFixture>(fixture);

[InheritsTests]
[ClassDataSource<SubscriptionFixture>]
public class Live(SubscriptionFixture fixture) 
    : LiveSubscriptionTestsBase<SubscriptionFixture>(fixture);
```

#### 5.2 Projection Tests
```csharp
// Projections/ProjectionTests.cs
namespace Eventuous.Tests.Projections.CosmosDb;

public class ProjectionTests(ProjectionFixture fixture) : ProjectionTestsBase<ProjectionFixture>(fixture) {
    [Test]
    public async Task Should_Project_Event_To_Document() {
        // Arrange
        var bookingId = Guid.NewGuid().ToString();
        var events = new[] {
            new BookingCreated(bookingId, "John Doe", "101", DateTime.Today, DateTime.Today.AddDays(3))
        };
        
        // Act
        await EventStore.AppendEvents(
            StreamName.For<Booking>(bookingId),
            ExpectedStreamVersion.NoStream,
            events.Select(ToStreamEvent),
            CancellationToken.None);
        
        await Task.Delay(TimeSpan.FromSeconds(2)); // Allow projection to process
        
        // Assert
        var document = await Container.ReadItemAsync<BookingDocument>(
            bookingId,
            new PartitionKey(bookingId));
        
        document.Resource.ShouldNotBeNull();
        document.Resource.CustomerName.ShouldBe("John Doe");
        document.Resource.RoomId.ShouldBe("101");
    }
}
```

## Technical Specifications

### CosmosDB Configuration

#### Container Settings
```json
{
  "id": "events",
  "partitionKey": {
    "paths": ["/partitionKey"],
    "kind": "Hash"
  },
  "indexingPolicy": {
    "indexingMode": "consistent",
    "includedPaths": [
      {
        "path": "/streamName/*"
      },
      {
        "path": "/eventNumber/*"
      },
      {
        "path": "/globalPosition/*"
      },
      {
        "path": "/eventType/*"
      }
    ],
    "excludedPaths": [
      {
        "path": "/data/*"
      },
      {
        "path": "/metadata/*"
      }
    ],
    "compositeIndexes": [
      [
        {"path": "/streamName", "order": "ascending"},
        {"path": "/eventNumber", "order": "ascending"}
      ]
    ]
  },
  "defaultTtl": -1,
  "throughputProperties": {
    "throughput": 400,
    "autoscaleSettings": {
      "maxThroughput": 4000
    }
  }
}
```

### Optimistic Concurrency Mapping

| ExpectedStreamVersion | CosmosDB Implementation |
|-----------------------|-------------------------|
| NoStream (-1) | Check stream doesn't exist, use conditional create |
| Any (-2) | No concurrency check |
| Specific Version (n) | Use ETag from event n |

### Change Feed Processing

```csharp
// Direct API usage pattern
public class ChangeFeedConfiguration {
    public TimeSpan PollInterval { get; init; } = TimeSpan.FromSeconds(1);
    public int MaxItemsPerPage { get; init; } = 100;
    public ChangeFeedStartFrom StartFrom { get; init; } = ChangeFeedStartFrom.Beginning();
    public bool ProcessInParallel { get; init; } = true;
    public int MaxDegreeOfParallelism { get; init; } = 4;
}
```

### Error Handling

```csharp
public static class CosmosDbErrorHandler {
    public static Exception TranslateException(CosmosException ex) => ex.StatusCode switch {
        HttpStatusCode.NotFound => new StreamNotFound(ex.Message, ex),
        HttpStatusCode.Conflict => new OptimisticConcurrencyException(ex.Message, ex),
        HttpStatusCode.PreconditionFailed => new WrongExpectedVersionException(ex.Message, ex),
        HttpStatusCode.TooManyRequests => new EventStoreThrottledException(ex.Message, ex),
        _ => new EventStoreException(ex.Message, ex)
    };
}
```

## Testing Strategy

### Test Categories

1. **Unit Tests**: Core logic without external dependencies
2. **Integration Tests**: Using CosmosDB emulator via TestContainers
3. **Performance Tests**: Benchmarking with BenchmarkDotNet
4. **Stress Tests**: High-volume concurrent operations

### Test Data Generation

```csharp
public class TestDataGenerator {
    readonly Faker _faker = new();
    
    public NewStreamEvent GenerateEvent() => new(
        Guid.NewGuid(),
        _faker.PickRandom<TestEventType>(),
        _faker.Lorem.Paragraph(),
        new Metadata {
            ["userId"] = _faker.Internet.Email(),
            ["correlationId"] = Guid.NewGuid().ToString(),
            ["timestamp"] = DateTimeOffset.UtcNow
        }
    );
}
```

### Performance Benchmarks

```csharp
[MemoryDiagnoser]
[SimpleJob(RuntimeMoniker.Net80)]
public class CosmosDbEventStoreBenchmarks {
    [Params(1, 10, 100)]
    public int EventCount { get; set; }
    
    [Benchmark]
    public async Task AppendEvents() {
        var events = GenerateEvents(EventCount);
        await _eventStore.AppendEvents(
            StreamName.For<TestAggregate>(Guid.NewGuid()),
            ExpectedStreamVersion.NoStream,
            events,
            CancellationToken.None);
    }
    
    [Benchmark]
    public async Task ReadEvents() {
        await foreach (var evt in _eventStore.ReadEvents(
            _existingStream,
            StreamReadPosition.Start,
            100,
            false,
            CancellationToken.None)) {
            // Process event
        }
    }
}
```

## Success Criteria

### Functional Requirements

- [ ] All existing Eventuous tests pass
- [ ] Event store operations work correctly
- [ ] Subscriptions process events reliably
- [ ] Projections update documents accurately
- [ ] Change feed resumes from checkpoints
- [ ] Optimistic concurrency works as expected

### Performance Requirements

- [ ] Append latency < 50ms for single event
- [ ] Read throughput > 1000 events/second
- [ ] Change feed latency < 2 seconds
- [ ] Projection lag < 5 seconds
- [ ] Support 100+ concurrent connections

### Quality Requirements

- [ ] Code coverage > 80%
- [ ] No critical security vulnerabilities
- [ ] Documentation complete
- [ ] Sample application provided
- [ ] Integration guide written

## Implementation Timeline

| Week | Phase | Deliverables |
|------|-------|--------------|
| 1 | Foundation | Project setup, container configuration, basic tests |
| 2 | Event Store Write | AppendEvents implementation, optimistic concurrency |
| 3 | Event Store Read | ReadEvents, ReadEventsBackwards, StreamExists |
| 4 | Change Feed | Direct API integration, subscription implementation |
| 5 | Projections Core | Projector base class, operation builders |
| 6 | Projections Advanced | Bulk operations, checkpoint batching |
| 7 | Integration | Full integration tests, performance benchmarks |
| 8 | Polish | Documentation, samples, PR preparation |

## Appendix A: Service Registration

```csharp
// Extensions/ServiceCollectionExtensions.cs
public static class ServiceCollectionExtensions {
    public static IServiceCollection AddEventuousCosmosDb(
        this IServiceCollection services,
        string connectionString,
        string databaseName,
        bool initializeDatabase = false) {
        
        services.AddSingleton<CosmosClient>(sp => {
            var options = new CosmosClientOptions {
                ConnectionMode = ConnectionMode.Direct,
                MaxRequestsPerTcpConnection = 16,
                MaxTcpConnectionsPerEndpoint = 32,
                ConsistencyLevel = ConsistencyLevel.Session,
                EnableContentResponseOnWrite = false,
                SerializerOptions = new CosmosSerializationOptions {
                    PropertyNamingPolicy = CosmosPropertyNamingPolicy.CamelCase
                }
            };
            
            return new CosmosClient(connectionString, options);
        });
        
        services.AddSingleton<Database>(sp => {
            var client = sp.GetRequiredService<CosmosClient>();
            
            if (initializeDatabase) {
                var database = client.CreateDatabaseIfNotExistsAsync(
                    databaseName,
                    ThroughputProperties.CreateAutoscaleThroughput(4000))
                    .GetAwaiter().GetResult();
                
                database.Database.CreateContainerIfNotExistsAsync(
                    new ContainerProperties("events", "/partitionKey"))
                    .GetAwaiter().GetResult();
                
                database.Database.CreateContainerIfNotExistsAsync(
                    new ContainerProperties("checkpoints", "/id"))
                    .GetAwaiter().GetResult();
                
                database.Database.CreateContainerIfNotExistsAsync(
                    new ContainerProperties("projections", "/partitionKey"))
                    .GetAwaiter().GetResult();
                
                return database.Database;
            }
            
            return client.GetDatabase(databaseName);
        });
        
        services.AddSingleton<Container>(sp => {
            var database = sp.GetRequiredService<Database>();
            return database.GetContainer("events");
        });
        
        services.AddSingleton<ICheckpointStore, CosmosDbCheckpointStore>();
        services.AddSingleton<CosmosDbEventStore>();
        
        return services;
    }
}
```

## Appendix B: Configuration Options

```csharp
public class CosmosDbEventStoreOptions {
    public string DatabaseName { get; init; } = "eventuous";
    public string ContainerName { get; init; } = "events";
    public string CheckpointContainerName { get; init; } = "checkpoints";
    public ConsistencyLevel ConsistencyLevel { get; init; } = ConsistencyLevel.Session;
    public int MaxRetries { get; init; } = 3;
    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromMilliseconds(100);
    public bool EnableDiagnostics { get; init; } = true;
}

public class CosmosDbSubscriptionOptions : SubscriptionOptions {
    public TimeSpan PollInterval { get; init; } = TimeSpan.FromSeconds(1);
    public int MaxItemsPerPoll { get; init; } = 100;
    public bool ProcessInParallel { get; init; } = false;
    public int MaxDegreeOfParallelism { get; init; } = 1;
}

public class CosmosDbProjectorOptions {
    public string ContainerName { get; init; } = "projections";
    public bool UseBulkOperations { get; init; } = true;
    public int BulkBatchSize { get; init; } = 100;
    public TimeSpan BulkFlushInterval { get; init; } = TimeSpan.FromSeconds(1);
}
```

## Appendix C: Troubleshooting Guide

### Common Issues

1. **Container Not Found**
   - Ensure database and containers are created during initialization
   - Check connection string and database name

2. **Throttling (429 errors)**
   - Increase throughput settings
   - Implement exponential backoff retry policy
   - Consider autoscale configuration

3. **Change Feed Lag**
   - Increase poll frequency
   - Enable parallel processing
   - Scale out with multiple subscription instances

4. **Optimistic Concurrency Failures**
   - Verify ETag handling
   - Check version mapping logic
   - Ensure proper transaction scope

5. **Projection Consistency**
   - Verify checkpoint storage
   - Check event ordering
   - Ensure idempotent operations

---

*This implementation plan is a living document and will be updated as the implementation progresses.*