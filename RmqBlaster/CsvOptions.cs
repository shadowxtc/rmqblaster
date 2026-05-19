namespace RmqBlaster;

public sealed class CsvOptions
{
    public const string SectionName = "Csv";

    /// <summary>When false, every physical line is a data row (no header row consumed).</summary>
    public bool HasHeaderRecord { get; set; } = true;

    /// <summary>Column names when <see cref="HasHeaderRecord"/> is false. If omitted, uses Column1, Column2, …</summary>
    public string[]? Columns { get; set; }

    public void Validate()
    {
        if (Columns is { Length: 0 })
            throw new InvalidOperationException("Csv:Columns must not be empty when specified.");
        if (Columns is not null && Columns.Any(string.IsNullOrWhiteSpace))
            throw new InvalidOperationException("Csv:Columns must not contain blank names.");
    }
}
