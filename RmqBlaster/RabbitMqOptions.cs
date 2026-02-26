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
    }
}
