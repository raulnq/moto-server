# moto-server

A demo project showcasing asynchronous messaging between .NET 9 services using **AWS SNS** and **AWS SQS**, with a local [moto](http://docs.getmoto.org/) server acting as a drop-in replacement for real AWS endpoints.

## Projects

### SnsProducer

An ASP.NET Core Web API that publishes events to an SNS topic.

- **Endpoint:** `POST /api/events` — creates a `MyEvent` and publishes it to the configured SNS topic with `EventType` and `Version` message attributes.
- **Stack:** ASP.NET Core minimal API, `AWSSDK.SimpleNotificationService`

### SqsConsumer

A .NET Worker Service that continuously polls an SQS queue for messages.

- Unwraps the SNS notification envelope, deserializes the inner `MyEvent` payload, and processes it.
- Uses long polling (20 s) and parallel message processing.
- Implements at-least-once delivery semantics — messages are deleted only after successful processing.
- **Stack:** .NET Generic Host, `AWSSDK.SQS`

## Prerequisites

- [.NET 9 SDK](https://dotnet.microsoft.com/download/dotnet/9.0)
- [Docker](https://www.docker.com/) — used to run the moto server on `http://localhost:5000` (or real AWS credentials)

## Getting Started

### 1. Start the moto server

```bash
docker run -p 5000:5000 motoserver/moto:latest
```

### 2. Create the SNS topic and SQS queue

Use the AWS CLI pointed at the local moto server:

```bash
export AWS_DEFAULT_REGION=us-east-1
export AWS_ACCESS_KEY_ID=testing
export AWS_SECRET_ACCESS_KEY=testing

# Create the SNS topic
aws --endpoint-url http://localhost:5000 sns create-topic --name my-topic

# Create the SQS queue
aws --endpoint-url http://localhost:5000 sqs create-queue --queue-name my-queue

# Subscribe the queue to the topic
aws --endpoint-url http://localhost:5000 sns subscribe \
  --topic-arn arn:aws:sns:us-east-1:123456789012:my-topic \
  --protocol sqs \
  --notification-endpoint arn:aws:sqs:us-east-1:123456789012:my-queue
```

### 3. Update the ARN / URL placeholders

- In `SnsProducer/Program.cs`, replace `<TOPIC_ARN>` with the topic ARN.
- In `SqsConsumer/Program.cs`, replace `<QUEUE_URL>` with the queue URL.

### 4. Run the services

```bash
# Terminal 1 — start the consumer
cd SqsConsumer
dotnet run

# Terminal 2 — start the producer
cd SnsProducer
dotnet run
```

### 5. Publish an event

```bash
curl -X POST http://localhost:<producer-port>/api/events
```

The consumer will pick up the message from SQS and log the processing output.

## Configuration

Both projects read AWS settings from `appsettings.json`:

```json
{
  "AWS": {
    "Region": "us-east-1",
    "ServiceURL": "http://localhost:5000"
  }
}
```

Set `ServiceURL` to point at your moto server. Remove it when targeting real AWS.

## License

[Apache 2.0](LICENSE)
