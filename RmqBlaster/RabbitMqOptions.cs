namespace RmqBlaster;

/// <summary>
/// RabbitMQ connection and target queue settings from appsettings.json "RabbitMq" section.
/// AMQPS (port 5671) is always used.
/// </summary>
public sealed class RabbitMqOptions
{
    public const string SectionName = "RabbitMq";

    public string UserName { get; set; } = "";
    public string Password { get; set; } = "";
    public string Host { get; set; } = "";
    public int Port { get; set; } = 5671;
    public string TargetQueue { get; set; } = "";

    /// <summary>When true, consume from <see cref="TargetQueue"/> instead of publishing.</summary>
    public bool Consume { get; set; }

    /// <summary>Number of AMQP channels with active consumers.</summary>
    public int ConsumerChannels { get; set; } = 1;

    /// <summary>Prefetch count per consumer channel (QoS).</summary>
    public int ConsumerPrefetch { get; set; } = 250;

    /// <summary>Stop when the queue is empty and no message has arrived for this many seconds.</summary>
    public double ConsumeIdleSeconds { get; set; } = 3;

    /// <summary>Number of AMQP channels opened for publishing (each channel is not thread-safe).</summary>
    public int PublisherChannels { get; set; } = 1;

    /// <summary>Number of parallel worker tasks publishing messages.</summary>
    public int PublishParallelism { get; set; } = 1;

    public int ConfirmBatchSize { get; set; } = 250;

    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(UserName))
            throw new InvalidOperationException("RabbitMq:UserName is required.");
        if (string.IsNullOrWhiteSpace(Password))
            throw new InvalidOperationException("RabbitMq:Password is required.");
        if (string.IsNullOrWhiteSpace(Host))
            throw new InvalidOperationException("RabbitMq:Host is required.");
        if (string.IsNullOrWhiteSpace(TargetQueue))
            throw new InvalidOperationException("RabbitMq:TargetQueue is required.");
        if (Port is <= 0 or > 65535)
            throw new InvalidOperationException("RabbitMq:Port must be between 1 and 65535.");

        if (Consume)
        {
            if (ConsumerChannels < 1)
                throw new InvalidOperationException("RabbitMq:ConsumerChannels must be at least 1.");
            if (ConsumerPrefetch < 1)
                throw new InvalidOperationException("RabbitMq:ConsumerPrefetch must be at least 1.");
            if (ConsumeIdleSeconds <= 0)
                throw new InvalidOperationException("RabbitMq:ConsumeIdleSeconds must be greater than 0.");
            return;
        }

        if (PublisherChannels < 1)
            throw new InvalidOperationException("RabbitMq:PublisherChannels must be at least 1.");
        if (PublishParallelism < 1)
            throw new InvalidOperationException("RabbitMq:PublishParallelism must be at least 1.");
        if (ConfirmBatchSize < 1)
            throw new InvalidOperationException("RabbitMq:ConfirmBatchSize must be at least 1.");
    }
}
