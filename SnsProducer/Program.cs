// Program.cs
using System.Text.Json;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;

var builder = WebApplication.CreateBuilder(args);

// GetAWSOptions() reads the "AWS" section from appsettings.json.
// Credentials are resolved from environment variables by the SDK automatically.
builder.Services.AddDefaultAWSOptions(builder.Configuration.GetAWSOptions());

// Registers a fully configured, singleton IAmazonSimpleNotificationService.
builder.Services.AddAWSService<IAmazonSimpleNotificationService>();

var app = builder.Build();

const string TopicArn = "<TOPIC_ARN>";

var jsonOptions = new JsonSerializerOptions
{
    PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    WriteIndented = false
};

app.MapPost("/api/events", async (
    IAmazonSimpleNotificationService sns,
    ILogger<Program> logger,
    CancellationToken cancellationToken) =>
{
    var eventId = Guid.NewGuid();

    var orderEvent = new MyEvent(
        EventId: eventId,
        Message: $"New event {eventId}",
        CreatedAt: DateTimeOffset.UtcNow
    );

    // Serialize the event to JSON. The message body is always a string in SNS.
    var messageBody = JsonSerializer.Serialize(orderEvent, jsonOptions);

    var publishRequest = new PublishRequest
    {
        TopicArn = TopicArn,
        Message = messageBody,
        // MessageGroupId and MessageDeduplicationId are required for FIFO topics.
        // For standard topics, Message Attributes are useful for filtering.
        MessageAttributes = new Dictionary<string, MessageAttributeValue>
        {
            ["EventType"] = new MessageAttributeValue
            {
                DataType = "String",
                StringValue = nameof(MyEvent)
            },
            ["Version"] = new MessageAttributeValue
            {
                DataType = "String",
                StringValue = "1.0"
            }
        }
    };

    logger.LogInformation(
        "Publishing {EventType} for order {EventId} to topic {TopicArn}",
        nameof(MyEvent), eventId, TopicArn);

    try
    {
        var response = await sns.PublishAsync(publishRequest, cancellationToken);

        logger.LogInformation(
            "Published {EventType} successfully. MessageId: {MessageId}",
            nameof(MyEvent), response.MessageId);
    }
    catch (Exception ex)
    {
        logger.LogError(ex,
            "Failed to publish {EventType} for order {EventId}",
            nameof(MyEvent), eventId);
        throw;
    }

    return Results.Ok();
});

app.Run();

record MyEvent(
    Guid EventId,
    string Message,
    DateTimeOffset CreatedAt
);