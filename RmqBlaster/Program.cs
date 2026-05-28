using System.Text.RegularExpressions;
using Microsoft.Extensions.Configuration;
using RabbitMQ.Client;
using RmqBlaster;

const string defaultTemplatePath = "template.json";
const string defaultCsvPath = "data.csv";

string templatePath = defaultTemplatePath;
string csvPath = defaultCsvPath;

if (args.Length >= 1) templatePath = args[0];
if (args.Length >= 2) csvPath = args[1];

try
{
    var config = new ConfigurationBuilder()
        .SetBasePath(Directory.GetCurrentDirectory())
        .AddJsonFile("appsettings.json", optional: false)
        .Build();

    var options = new RabbitMqOptions();
    config.GetSection(RabbitMqOptions.SectionName).Bind(options);
    options.Validate();

    var factory = new ConnectionFactory
    {
        HostName = options.Host,
        Port = options.Port,
        UserName = options.UserName,
        Password = options.Password,
        Ssl = new SslOption
        {
            Enabled = true,
            ServerName = options.Host,
        },
    };

    string appsettingsPath = Path.Combine(Directory.GetCurrentDirectory(), "appsettings.json");
    Exception? shutdownError = null;
    void OnShutdown(Exception ex) => shutdownError ??= ex;

    if (options.Consume)
    {
        StartupDiagnostics.WriteConsume(options, factory, appsettingsPath);
    }
    else
    {
        var csvOptions = new CsvOptions();
        config.GetSection(CsvOptions.SectionName).Bind(csvOptions);
        csvOptions.Validate();

        if (!File.Exists(templatePath))
        {
            Console.Error.WriteLine($"Template file not found: {templatePath}");
            Environment.Exit(1);
        }

        if (!File.Exists(csvPath))
        {
            Console.Error.WriteLine($"CSV file not found: {csvPath}");
            Environment.Exit(1);
        }

        string template = await File.ReadAllTextAsync(templatePath);
        var (csvHeaders, rows) = CsvLoader.Load(csvPath, csvOptions);

        var placeholderRegex = new Regex(@"\{\{(\w+)\}\}", RegexOptions.Compiled);
        string MergeRow(Dictionary<string, string> row) =>
            placeholderRegex.Replace(template, m =>
            {
                var key = m.Groups[1].Value;
                return row.TryGetValue(key, out var value) ? value : m.Value;
            });

        StartupDiagnostics.Write(
            templatePath,
            csvPath,
            template,
            rows,
            csvHeaders,
            csvOptions,
            options,
            factory,
            appsettingsPath,
            MergeRow);

        Console.WriteLine("Connecting to RabbitMQ...");
        using var connection = factory.CreateConnection();
        RegisterConnectionShutdown(connection, OnShutdown);
        StartupDiagnostics.WriteConnectionSuccess(connection);

        if (shutdownError is not null)
            throw shutdownError;

        PublishResult result = ParallelPublisher.Publish(
            connection, options, rows, MergeRow, OnShutdown);

        if (shutdownError is not null)
            throw shutdownError;

        ThroughputReport.Write(result, options.TargetQueue);
        return;
    }

    Console.WriteLine("Connecting to RabbitMQ...");
    using (var connection = factory.CreateConnection())
    {
        RegisterConnectionShutdown(connection, OnShutdown);
        StartupDiagnostics.WriteConnectionSuccess(connection);

        if (shutdownError is not null)
            throw shutdownError;

        ConsumeResult result = QueueConsumer.Run(connection, options, OnShutdown);

        if (shutdownError is not null)
            throw shutdownError;

        ThroughputReport.WriteConsume(result, options.TargetQueue);
    }
}
catch (Exception ex)
{
    Console.Error.WriteLine();
    Console.Error.WriteLine("======== ERROR ========");
    WriteExceptionDetails(Console.Error, ex);
    Environment.Exit(1);
}

static void RegisterConnectionShutdown(IConnection connection, Action<Exception> onShutdown)
{
    connection.ConnectionShutdown += (_, ea) =>
    {
        if (ea.Initiator != ShutdownInitiator.Application)
        {
            onShutdown(new InvalidOperationException(
                $"Connection shutdown: {ea.ReplyText} (code {ea.ReplyCode})"));
        }
    };
}

static void WriteExceptionDetails(TextWriter w, Exception ex, int depth = 0)
{
    string pad = new string(' ', depth * 2);
    w.WriteLine($"{pad}{ex.GetType().Name}: {ex.Message}");
    if (!string.IsNullOrWhiteSpace(ex.StackTrace))
    {
        w.WriteLine($"{pad}Stack trace:");
        foreach (string line in ex.StackTrace.Split(["\r\n", "\n"], StringSplitOptions.RemoveEmptyEntries))
            w.WriteLine($"{pad}  {line}");
    }

    if (ex is RabbitMQ.Client.Exceptions.AlreadyClosedException ace && ace.ShutdownReason is not null)
    {
        var r = ace.ShutdownReason;
        w.WriteLine($"{pad}AMQP shutdown: initiator={r.Initiator}, code={r.ReplyCode}, text={r.ReplyText}, classId={r.ClassId}, methodId={r.MethodId}");
    }

    if (ex.InnerException is not null)
    {
        w.WriteLine($"{pad}Inner exception:");
        WriteExceptionDetails(w, ex.InnerException, depth + 1);
    }
}
