// Program.cs
using System.Text.Json;
using System.Text.Json.Serialization;
using Amazon.SQS;
using Amazon.SQS.Model;

var builder = Host.CreateApplicationBuilder(args);

// GetAWSOptions() reads the "AWS" section from appsettings.json.
// Credentials are resolved from environment variables by the SDK automatically.
builder.Services.AddDefaultAWSOptions(builder.Configuration.GetAWSOptions());

// Registers a fully configured, singleton IAmazonSQS.
builder.Services.AddAWSService<IAmazonSQS>();

builder.Services.AddHostedService<SqsPollingWorker>();

var host = builder.Build();
host.Run();

// ---------------------------------------------------------------------------
// Worker
// ---------------------------------------------------------------------------

public class SqsPollingWorker(IAmazonSQS sqs, ILogger<SqsPollingWorker> logger)
    : BackgroundService
{
    // QueueUrl is hardcoded here for simplicity in this example.
    // In a production codebase, read it from configuration or AWS Parameter Store.
    private const string QueueUrl =
        "<QUEUE_URL>";

    // Long polling: holds the connection open for up to 20 seconds.
    // This drastically reduces empty responses and cuts API call costs.
    private const int WaitTimeSeconds = 20;

    // Retrieve up to 10 messages per poll request (the SQS maximum).
    private const int MaxNumberOfMessages = 10;

    // VisibilityTimeout hides the message from other consumers while processing.
    // If processing fails and the message is not deleted, it reappears after this timeout.
    // Set it comfortably above the maximum expected processing time.
    private const int VisibilityTimeoutSeconds = 30;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true
    };

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("SQS consumer started. Polling queue: {QueueUrl}", QueueUrl);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await PollAndProcessAsync(stoppingToken);
            }
            catch (OperationCanceledException)
            {
                // Expected when the host is shutting down. Break cleanly.
                break;
            }
            catch (Exception ex)
            {
                // Log unexpected errors but keep the loop running.
                // Without this, a single transient error would kill the worker.
                logger.LogError(ex, "Unexpected error in SQS polling loop. Retrying in 5 seconds.");
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }

        logger.LogInformation("SQS consumer stopped.");
    }

    private async Task PollAndProcessAsync(CancellationToken cancellationToken)
    {
        var receiveRequest = new ReceiveMessageRequest
        {
            QueueUrl              = QueueUrl,
            WaitTimeSeconds       = WaitTimeSeconds,
            MaxNumberOfMessages   = MaxNumberOfMessages,
            VisibilityTimeout     = VisibilityTimeoutSeconds,
            MessageSystemAttributeNames        = ["All"],
            MessageAttributeNames = ["All"]
        };

        var response = await sqs.ReceiveMessageAsync(receiveRequest, cancellationToken);

        if (response.Messages == null)
            return; // No messages — long poll timed out. Loop again immediately.

        if (response.Messages.Count == 0)
            return; // No messages — long poll timed out. Loop again immediately.

        logger.LogInformation("Received {Count} message(s) from SQS.", response.Messages.Count);

        // Process each message independently so a failure on one does not
        // prevent the others from being handled.
        await Task.WhenAll(response.Messages
            .Select(msg => ProcessMessageAsync(msg, cancellationToken)));
    }

    private async Task ProcessMessageAsync(Message sqsMessage, CancellationToken cancellationToken)
    {
        try
        {
            // Step 1: Unwrap the SNS envelope.
            // When SNS delivers to SQS it wraps the payload in a notification envelope.
            // The actual event lives inside envelope.Message as a JSON string.
            var envelope = JsonSerializer.Deserialize<SnsEnvelope>(sqsMessage.Body, JsonOptions);

            if (envelope is null || envelope.Type != "Notification")
            {
                logger.LogWarning(
                    "Received non-notification message type '{Type}'. Deleting.",
                    envelope?.Type ?? "unknown");
                // Delete malformed or unexpected messages to avoid infinite retries.
                await DeleteMessageAsync(sqsMessage, cancellationToken);
                return;
            }

            var eventType = envelope.MessageAttributes?.GetValueOrDefault("EventType")?.Value;

            logger.LogDebug(
                "Processing SNS notification. MessageId={MessageId}, EventType={EventType}",
                envelope.MessageId, eventType ?? "unknown");

            // Step 2: Deserialize the inner payload.
            var myEvent = JsonSerializer.Deserialize<MyEvent>(envelope.Message, JsonOptions);

            if (myEvent is null)
            {
                logger.LogError(
                    "Failed to deserialize MyEvent from message {MessageId}. Body: {Body}",
                    sqsMessage.MessageId, envelope.Message);
                // Do NOT delete — let the visibility timeout expire so the message
                // can be retried or moved to a dead-letter queue.
                return;
            }

            // Step 3: Process the event.
            logger.LogInformation(
                "Processing MyEvent: EventId={EventId}, Message={Message}",
                myEvent.EventId, myEvent.Message);

            // Simulate async processing work (e.g., writing to a database,
            // calling a downstream service, triggering a workflow).
            await Task.Delay(TimeSpan.FromMilliseconds(200), cancellationToken);

            logger.LogInformation(
                "Successfully processed MyEvent for EventId={EventId}", myEvent.EventId);

            // Step 4: Delete the message ONLY after successful processing.
            // This is the at-least-once delivery guarantee — if we crash before
            // deleting, SQS will redeliver the message.
            await DeleteMessageAsync(sqsMessage, cancellationToken);
        }
        catch (JsonException ex)
        {
            logger.LogError(ex,
                "JSON deserialization failed for message {MessageId}. Deleting to avoid poison-pill loop.",
                sqsMessage.MessageId);
            await DeleteMessageAsync(sqsMessage, cancellationToken);
        }
        catch (Exception ex)
        {
            logger.LogError(ex,
                "Failed to process message {MessageId}. It will reappear after the visibility timeout.",
                sqsMessage.MessageId);
            // Do NOT delete — let SQS retry (and eventually the DLQ) handle it.
        }
    }

    private async Task DeleteMessageAsync(Message sqsMessage, CancellationToken cancellationToken)
    {
        try
        {
            await sqs.DeleteMessageAsync(QueueUrl, sqsMessage.ReceiptHandle, cancellationToken);
            logger.LogDebug("Deleted message {MessageId} from queue.", sqsMessage.MessageId);
        }
        catch (Exception ex)
        {
            // Deletion failure is non-fatal — the message will reappear after the
            // visibility timeout and may be processed again (idempotency matters here).
            logger.LogWarning(ex,
                "Failed to delete message {MessageId}. It may be processed again.",
                sqsMessage.MessageId);
        }
    }
}

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

// Represents the SNS notification envelope that wraps every message
// delivered to SQS via an SNS subscription. The actual event payload
// lives inside the Message field as a JSON-encoded string.
record SnsEnvelope(
    [property: JsonPropertyName("Type")]      string Type,
    [property: JsonPropertyName("MessageId")] string MessageId,
    [property: JsonPropertyName("TopicArn")]  string TopicArn,
    [property: JsonPropertyName("Message")]   string Message,
    [property: JsonPropertyName("Timestamp")] string Timestamp,
    [property: JsonPropertyName("MessageAttributes")]
        Dictionary<string, SnsMessageAttribute>? MessageAttributes
);

record SnsMessageAttribute(
    [property: JsonPropertyName("Type")]  string Type,
    [property: JsonPropertyName("Value")] string Value
);

// Must match the shape serialized by the producer.
record MyEvent(
    Guid EventId,
    string Message,
    DateTimeOffset CreatedAt
);