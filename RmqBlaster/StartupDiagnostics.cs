using System.Text;
using System.Text.RegularExpressions;
using RabbitMQ.Client;

namespace RmqBlaster;

internal static class StartupDiagnostics
{
    public static void WriteConsume(
        RabbitMqOptions options,
        ConnectionFactory factory,
        string appsettingsPath)
    {
        var w = Console.Out;
        string hr = new('=', 60);

        w.WriteLine(hr);
        w.WriteLine("RmqBlaster — startup diagnostics (consume mode)");
        w.WriteLine(hr);

        WriteRuntimeSection(w);
        w.WriteLine();
        w.WriteLine("--- Input paths ---");
        WriteFileInfo(w, "  appsettings", appsettingsPath);

        WriteConfigurationSection(w, appsettingsPath, options, factory);

        w.WriteLine();
        w.WriteLine("--- Consume plan ---");
        w.WriteLine($"  Queue:              {options.TargetQueue}");
        w.WriteLine($"  Consumer channels:  {options.ConsumerChannels}");
        w.WriteLine($"  Prefetch (QoS):     {options.ConsumerPrefetch}");
        w.WriteLine($"  Auto-ack:           yes");
        w.WriteLine($"  Stop when:          queue empty + {options.ConsumeIdleSeconds}s idle (or Ctrl+C)");
        w.WriteLine("  NOTE: template.json and data.csv are not used in consume mode.");
        w.WriteLine(hr);
        w.WriteLine();
    }

    public static void Write(
        string templatePath,
        string csvPath,
        string templateContent,
        IReadOnlyList<Dictionary<string, string>> rows,
        string[] csvHeaders,
        CsvOptions csvOptions,
        RabbitMqOptions options,
        ConnectionFactory factory,
        string appsettingsPath,
        Func<Dictionary<string, string>, string> mergeRow)
    {
        var w = Console.Out;
        string hr = new('=', 60);

        w.WriteLine(hr);
        w.WriteLine("RmqBlaster — startup diagnostics (publish mode)");
        w.WriteLine(hr);

        WriteRuntimeSection(w);
        w.WriteLine();
        w.WriteLine("--- Input paths ---");
        WriteFileInfo(w, "  Template", templatePath);
        WriteFileInfo(w, "  CSV", csvPath);
        WriteFileInfo(w, "  appsettings", appsettingsPath);

        WriteConfigurationSection(w, appsettingsPath, options, factory);

        w.WriteLine();
        w.WriteLine("--- Csv (effective) ---");
        w.WriteLine($"  HasHeaderRecord: {csvOptions.HasHeaderRecord}");
        w.WriteLine($"  Columns:         {(csvOptions.Columns is null ? "(auto)" : string.Join(", ", csvOptions.Columns))}");

        w.WriteLine();
        w.WriteLine("--- Template ---");
        w.WriteLine($"  Path:           {Path.GetFullPath(templatePath)}");
        w.WriteLine($"  Length:         {templateContent.Length} chars");
        var placeholders = Regex.Matches(templateContent, @"\{\{(\w+)\}\}")
            .Select(m => m.Groups[1].Value)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .OrderBy(p => p, StringComparer.OrdinalIgnoreCase)
            .ToList();
        w.WriteLine($"  Placeholders:   {(placeholders.Count == 0 ? "(none)" : string.Join(", ", placeholders))}");
        w.WriteLine("  Content:");
        foreach (var line in templateContent.Replace("\r\n", "\n").Split('\n'))
            w.WriteLine($"    | {line}");

        w.WriteLine();
        w.WriteLine("--- CSV ---");
        string csvFullPath = Path.GetFullPath(csvPath);
        w.WriteLine($"  Path:           {csvFullPath}");
        int physicalLines = File.ReadLines(csvFullPath).Count();
        w.WriteLine($"  Physical lines: {physicalLines:N0}");
        w.WriteLine($"  Parsed rows:    {rows.Count:N0} (data rows via CsvHelper)");
        w.WriteLine($"  Columns:        {string.Join(", ", csvHeaders)}");
        w.WriteLine($"  Column count:   {csvHeaders.Length}");

        var headerSet = new HashSet<string>(csvHeaders, StringComparer.OrdinalIgnoreCase);
        var missing = placeholders.Where(p => !headerSet.Contains(p)).ToList();
        var unused = csvHeaders.Where(h => !placeholders.Contains(h, StringComparer.OrdinalIgnoreCase)).ToList();
        if (missing.Count > 0)
            w.WriteLine($"  WARN placeholders missing from CSV columns: {string.Join(", ", missing)}");
        if (unused.Count > 0)
            w.WriteLine($"  NOTE CSV columns not used in template: {string.Join(", ", unused)}");
        if (csvOptions.HasHeaderRecord
            && csvHeaders.Length > 0
            && csvHeaders.All(h => long.TryParse(h, out _)))
        {
            w.WriteLine("  WARN column names are all numeric — first row may be data, not a header.");
            w.WriteLine("       Set Csv:HasHeaderRecord to false if the file has no header row.");
        }

        int expectedRows = csvOptions.HasHeaderRecord ? physicalLines - 1 : physicalLines;
        if (expectedRows != rows.Count)
            w.WriteLine($"  WARN expected {expectedRows:N0} data row(s) from line count but parsed {rows.Count:N0}");

        w.WriteLine("  Raw file preview (first 6 physical lines):");
        int lineNo = 0;
        foreach (string line in File.ReadLines(csvFullPath).Take(6))
        {
            lineNo++;
            w.WriteLine($"    {lineNo,3}: {line}");
        }
        if (physicalLines > 6)
            w.WriteLine($"    ... ({physicalLines - 6:N0} more lines)");

        w.WriteLine("  Parsed row preview (first 5 data rows):");
        int previewCount = Math.Min(5, rows.Count);
        for (int i = 0; i < previewCount; i++)
        {
            var parts = csvHeaders.Select(h => $"{h}={rows[i].GetValueOrDefault(h, "")}");
            w.WriteLine($"    row {i + 1}: {string.Join(", ", parts)}");
        }

        w.WriteLine();
        w.WriteLine("--- Sample merged message (row 1) ---");
        string merged = mergeRow(rows[0]);
        if (merged.Length > 2000)
        {
            w.WriteLine($"  ({merged.Length} chars, showing first 2000)");
            w.WriteLine(Indent(merged[..2000] + "…"));
        }
        else
            w.WriteLine(Indent(merged));

        w.WriteLine();
        w.WriteLine("--- Publish plan ---");
        w.WriteLine($"  Queue:          {options.TargetQueue}");
        w.WriteLine($"  Exchange:       (default \"\")");
        w.WriteLine($"  Routing key:    {options.TargetQueue}");
        w.WriteLine($"  Delivery mode:  2 (persistent)");
        w.WriteLine($"  Content-Type:   application/json");
        w.WriteLine($"  Publisher channels: {options.PublisherChannels}");
        w.WriteLine($"  Parallel workers:   {options.PublishParallelism}");
        w.WriteLine($"  Publisher confirms: yes (batch size {options.ConfirmBatchSize})");
        w.WriteLine(hr);
        w.WriteLine();
    }

    public static void WriteConnectionSuccess(IConnection connection)
    {
        Console.WriteLine("--- RabbitMQ connection ---");
        Console.WriteLine("  Connected:      yes");
        Console.WriteLine($"  Endpoint:       {connection.Endpoint}");
        Console.WriteLine($"  Server version: {GetServerProperty(connection, "version")}");
        Console.WriteLine($"  Product:        {GetServerProperty(connection, "product")}");
        Console.WriteLine($"  Channel max:    {connection.ChannelMax}");
        Console.WriteLine();
    }

    private static string GetServerProperty(IConnection connection, string key)
    {
        if (connection.ServerProperties is null)
            return "(ServerProperties not available)";

        if (!connection.ServerProperties.TryGetValue(key, out object? value) || value is null)
            return "(not reported)";

        return value switch
        {
            byte[] bytes => Encoding.UTF8.GetString(bytes),
            _ => value.ToString() ?? "(empty)",
        };
    }

    private static void WriteRuntimeSection(TextWriter w)
    {
        w.WriteLine();
        w.WriteLine("--- Runtime ---");
        w.WriteLine($"  UTC now:        {DateTime.UtcNow:O}");
        w.WriteLine($"  Working dir:    {Directory.GetCurrentDirectory()}");
        w.WriteLine($"  Base directory: {AppContext.BaseDirectory}");
        w.WriteLine($"  Process:        {Environment.ProcessPath ?? "(unknown)"}");
        w.WriteLine($"  OS / runtime:   {Environment.OSVersion} / {Environment.Version}");
    }

    private static void WriteConfigurationSection(
        TextWriter w,
        string appsettingsPath,
        RabbitMqOptions options,
        ConnectionFactory factory)
    {
        w.WriteLine();
        w.WriteLine("--- Configuration (effective after bind + validate) ---");
        w.WriteLine($"  Config file:    {Path.GetFullPath(appsettingsPath)}");
        w.WriteLine($"  Section:        {RabbitMqOptions.SectionName}");
        w.WriteLine($"  Host:           {options.Host}");
        w.WriteLine($"  Port:           {options.Port}");
        w.WriteLine($"  UserName:       {options.UserName}");
        w.WriteLine($"  Password:       {options.Password}");
        w.WriteLine($"  TargetQueue:    {options.TargetQueue}");
        w.WriteLine($"  Consume:        {options.Consume}");
        if (options.Consume)
        {
            w.WriteLine($"  ConsumerChannels:   {options.ConsumerChannels}");
            w.WriteLine($"  ConsumerPrefetch:   {options.ConsumerPrefetch}");
            w.WriteLine($"  ConsumeIdleSeconds: {options.ConsumeIdleSeconds}");
        }
        else
        {
            w.WriteLine($"  PublisherChannels:  {options.PublisherChannels}");
            w.WriteLine($"  PublishParallelism: {options.PublishParallelism}");
            w.WriteLine($"  ConfirmBatchSize:   {options.ConfirmBatchSize}");
        }

        w.WriteLine();
        w.WriteLine("--- ConnectionFactory (as passed to RabbitMQ.Client) ---");
        w.WriteLine($"  HostName:       {factory.HostName}");
        w.WriteLine($"  Port:           {factory.Port}");
        w.WriteLine($"  UserName:       {factory.UserName}");
        w.WriteLine($"  Password:       {factory.Password}");
        w.WriteLine($"  VirtualHost:    {factory.VirtualHost}");
        w.WriteLine($"  Ssl.Enabled:    {factory.Ssl.Enabled}");
        w.WriteLine($"  Ssl.ServerName: {factory.Ssl.ServerName}");
        w.WriteLine($"  Endpoint:       amqps://{factory.UserName}:***@{factory.HostName}:{factory.Port}{factory.VirtualHost}");
    }

    private static void WriteFileInfo(TextWriter w, string label, string path)
    {
        string full = Path.GetFullPath(path);
        if (!File.Exists(full))
        {
            w.WriteLine($"{label}: {full} (NOT FOUND)");
            return;
        }

        var info = new FileInfo(full);
        w.WriteLine($"{label}: {full}");
        w.WriteLine($"  Exists: yes, size {info.Length:N0} bytes, modified {info.LastWriteTimeUtc:O}");
    }

    private static string Indent(string text) =>
        string.Join(Environment.NewLine, text.Split(["\r\n", "\n"], StringSplitOptions.None).Select(l => "    | " + l));
}
