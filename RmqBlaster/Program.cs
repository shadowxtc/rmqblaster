using System.Collections.Generic;
using System.Text.RegularExpressions;
using CsvHelper;
using CsvHelper.Configuration;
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

    var csvConfig = new CsvConfiguration(System.Globalization.CultureInfo.InvariantCulture)
    {
        HasHeaderRecord = true,
        TrimOptions = TrimOptions.Trim,
    };

    List<Dictionary<string, string>> rows = new();
    using (var reader = new StreamReader(csvPath))
    using (var csv = new CsvReader(reader, csvConfig))
    {
        csv.Read();
        csv.ReadHeader();
        if (csv.HeaderRecord is null || csv.HeaderRecord.Length == 0)
        {
            Console.Error.WriteLine("CSV has no header row.");
            Environment.Exit(1);
        }
        while (csv.Read())
        {
            var row = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var header in csv.HeaderRecord)
                row[header!.Trim()] = csv.GetField(header!) ?? "";
            rows.Add(row);
        }
    }

    if (rows.Count == 0)
    {
        Console.Error.WriteLine("CSV has no data rows.");
        Environment.Exit(1);
    }

    var placeholderRegex = new Regex(@"\{\{(\w+)\}\}", RegexOptions.Compiled);

    string MergeRow(Dictionary<string, string> row)
    {
        return placeholderRegex.Replace(template, m =>
        {
            var key = m.Groups[1].Value;
            return row.TryGetValue(key, out var value) ? value : m.Value;
        });
    }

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

    using var connection = factory.CreateConnection();
    using var channel = connection.CreateModel();

    channel.QueueDeclare(
        queue: options.TargetQueue,
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: null);

    foreach (var row in rows)
    {
        string json = MergeRow(row);
        var body = System.Text.Encoding.UTF8.GetBytes(json);
        var props = channel.CreateBasicProperties();
        props.ContentType = "application/json";
        props.DeliveryMode = 2; // persistent
        channel.BasicPublish(
            exchange: "",
            routingKey: options.TargetQueue,
            basicProperties: props,
            body: body);
    }

    Console.WriteLine($"Published {rows.Count} message(s) to {options.TargetQueue}.");
}
catch (InvalidOperationException ex)
{
    Console.Error.WriteLine(ex.Message);
    Environment.Exit(1);
}
catch (Exception ex)
{
    Console.Error.WriteLine(ex.Message);
    Environment.Exit(1);
}
