namespace RmqBlaster;

internal static class ThroughputReport
{
    public static void Write(PublishResult result, string targetQueue)
    {
        double seconds = result.Elapsed.TotalSeconds;
        double msgPerSec = result.MessageCount / Math.Max(seconds, 0.000_001);
        double bytesPerSec = result.TotalBytes / Math.Max(seconds, 0.000_001);

        Console.WriteLine();
        Console.WriteLine("--- Throughput ---");
        Console.WriteLine($"  Queue:              {targetQueue}");
        Console.WriteLine($"  Messages confirmed: {result.MessageCount:N0}");
        Console.WriteLine($"  Payload bytes:      {result.TotalBytes:N0}");
        Console.WriteLine($"  Elapsed:            {result.Elapsed.TotalSeconds:F3} s");
        Console.WriteLine($"  Throughput:         {msgPerSec:N1} messages/s");
        Console.WriteLine($"  Throughput:         {FormatBytesPerSec(bytesPerSec)}");
        if (result.MessageCount > 0)
        {
            double avgBytes = (double)result.TotalBytes / result.MessageCount;
            Console.WriteLine($"  Avg message size:   {avgBytes:N0} bytes");
        }

        Console.WriteLine();
        Console.WriteLine(
            $"Done. {result.MessageCount:N0} message(s) published and confirmed on {targetQueue}.");
    }

    public static void WriteConsume(ConsumeResult result, string targetQueue)
    {
        double seconds = result.Elapsed.TotalSeconds;
        double msgPerSec = result.MessageCount / Math.Max(seconds, 0.000_001);
        double bytesPerSec = result.TotalBytes / Math.Max(seconds, 0.000_001);

        Console.WriteLine();
        Console.WriteLine("--- Consumption ---");
        Console.WriteLine($"  Queue:              {targetQueue}");
        Console.WriteLine($"  Messages consumed:  {result.MessageCount:N0}");
        Console.WriteLine($"  Payload bytes:      {result.TotalBytes:N0}");
        Console.WriteLine($"  Elapsed:            {result.Elapsed.TotalSeconds:F3} s");
        Console.WriteLine($"  Consumption rate:   {msgPerSec:N1} messages/s");
        Console.WriteLine($"  Consumption rate:   {FormatBytesPerSec(bytesPerSec)}");
        if (result.MessageCount > 0)
        {
            double avgBytes = (double)result.TotalBytes / result.MessageCount;
            Console.WriteLine($"  Avg message size:   {avgBytes:N0} bytes");
        }

        Console.WriteLine();
        Console.WriteLine(
            $"Done. {result.MessageCount:N0} message(s) consumed from {targetQueue}.");
    }

    private static string FormatBytesPerSec(double bytesPerSec) =>
        bytesPerSec switch
        {
            >= 1_048_576 => $"{bytesPerSec / 1_048_576:N2} MiB/s",
            >= 1024 => $"{bytesPerSec / 1024:N2} KiB/s",
            _ => $"{bytesPerSec:N0} B/s",
        };
}
