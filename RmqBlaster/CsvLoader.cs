using CsvHelper;
using CsvHelper.Configuration;

namespace RmqBlaster;

internal static class CsvLoader
{
    public static (string[] Headers, List<Dictionary<string, string>> Rows) Load(string csvPath, CsvOptions csvOptions)
    {
        var csvConfig = new CsvConfiguration(System.Globalization.CultureInfo.InvariantCulture)
        {
            HasHeaderRecord = csvOptions.HasHeaderRecord,
            TrimOptions = TrimOptions.Trim,
        };

        var rows = new List<Dictionary<string, string>>();
        string[] headers;

        using var reader = new StreamReader(csvPath);
        using var csv = new CsvReader(reader, csvConfig);

        if (csvOptions.HasHeaderRecord)
        {
            if (!csv.Read())
                throw new InvalidOperationException("CSV file is empty.");

            csv.ReadHeader();
            if (csv.HeaderRecord is null || csv.HeaderRecord.Length == 0)
                throw new InvalidOperationException("CSV has no header row.");

            headers = csv.HeaderRecord.Select(h => h!.Trim()).ToArray();
            while (csv.Read())
                rows.Add(ReadRowByName(csv, headers));
        }
        else
        {
            headers = csvOptions.Columns?.Select(c => c.Trim()).ToArray()
                ?? Array.Empty<string>();

            bool headersFromFirstRow = headers.Length == 0;
            while (csv.Read())
            {
                if (headersFromFirstRow && rows.Count == 0)
                {
                    headers = Enumerable.Range(1, csv.ColumnCount)
                        .Select(i => $"Column{i}")
                        .ToArray();
                }

                if (csv.ColumnCount != headers.Length)
                {
                    throw new InvalidOperationException(
                        $"CSV row {rows.Count + 1} has {csv.ColumnCount} field(s); expected {headers.Length}.");
                }

                rows.Add(ReadRowByIndex(csv, headers));
            }

            if (headers.Length == 0)
                throw new InvalidOperationException("CSV has no data rows.");
        }

        if (rows.Count == 0)
            throw new InvalidOperationException("CSV has no data rows.");

        return (headers, rows);
    }

    private static Dictionary<string, string> ReadRowByName(CsvReader csv, string[] headers)
    {
        var row = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var header in headers)
            row[header] = csv.GetField(header) ?? "";
        return row;
    }

    private static Dictionary<string, string> ReadRowByIndex(CsvReader csv, string[] headers)
    {
        var row = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < headers.Length; i++)
            row[headers[i]] = csv.GetField(i) ?? "";
        return row;
    }
}
