using System.Diagnostics;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace RmqBlaster;

internal sealed record ConsumeResult(long MessageCount, long TotalBytes, TimeSpan Elapsed);

internal static class QueueConsumer
{
    public static ConsumeResult Run(
        IConnection connection,
        RabbitMqOptions options,
        Action<Exception> onShutdown)
    {
        int channelCount = options.ConsumerChannels;
        var idleTimeout = TimeSpan.FromSeconds(options.ConsumeIdleSeconds);
        ushort prefetch = (ushort)Math.Min(options.ConsumerPrefetch, ushort.MaxValue);

        var channels = new IModel[channelCount];
        var consumerTags = new string[channelCount];
        long consumedCount = 0;
        long totalBytes = 0;
        long lastMessageTicks = Stopwatch.GetTimestamp();
        var progressLock = new object();

        try
        {
            for (int c = 0; c < channelCount; c++)
            {
                int channelIndex = c;
                channels[c] = connection.CreateModel();
                channels[c].ModelShutdown += (_, ea) =>
                {
                    if (ea.Initiator != ShutdownInitiator.Application)
                    {
                        onShutdown(new InvalidOperationException(
                            $"Channel {channelIndex} shutdown: {ea.ReplyText} (code {ea.ReplyCode})"));
                    }
                };
                channels[c].BasicQos(0, prefetch, global: false);
            }

            ulong initialDepth = GetQueueDepth(channels[0], options.TargetQueue);
            Console.WriteLine(
                $"Consuming from {options.TargetQueue} ({initialDepth:N0} message(s) ready, " +
                $"{channelCount} consumer channel(s), prefetch {prefetch})...");
            Console.WriteLine("Press Ctrl+C to stop early.");
            Console.WriteLine();

            var started = Stopwatch.StartNew();
            int progressInterval = 500;

            for (int c = 0; c < channelCount; c++)
            {
                var channel = channels[c];
                var consumer = new EventingBasicConsumer(channel);
                consumer.Received += (_, ea) =>
                {
                    long done = Interlocked.Increment(ref consumedCount);
                    Interlocked.Add(ref totalBytes, ea.Body.Length);
                    Interlocked.Exchange(ref lastMessageTicks, Stopwatch.GetTimestamp());

                    if (done == 1 || done % progressInterval == 0)
                    {
                        lock (progressLock)
                        {
                            double msgPerSec = done / Math.Max(started.Elapsed.TotalSeconds, 0.001);
                            Console.WriteLine($"  {done:N0} consumed — {msgPerSec:N0} msg/s (in-flight)");
                        }
                    }
                };

                consumerTags[c] = channel.BasicConsume(
                    queue: options.TargetQueue,
                    autoAck: true,
                    consumer: consumer);
            }

            using var stop = new CancellationTokenSource();
            Console.CancelKeyPress += (_, e) =>
            {
                e.Cancel = true;
                stop.Cancel();
                Console.WriteLine();
                Console.WriteLine("Ctrl+C received — stopping consumers...");
            };

            while (!stop.Token.IsCancellationRequested)
            {
                Thread.Sleep(250);

                ulong remaining = GetQueueDepth(channels[0], options.TargetQueue);
                long done = Volatile.Read(ref consumedCount);
                double idleSeconds = (Stopwatch.GetTimestamp() - Volatile.Read(ref lastMessageTicks)) / (double)Stopwatch.Frequency;

                if (remaining == 0 && done > 0 && idleSeconds >= idleTimeout.TotalSeconds)
                    break;

                if (remaining == 0 && done == 0 && idleSeconds >= 1)
                    break;
            }

            started.Stop();
            return new ConsumeResult(Volatile.Read(ref consumedCount), Volatile.Read(ref totalBytes), started.Elapsed);
        }
        finally
        {
            for (int c = 0; c < channels.Length; c++)
            {
                if (channels[c] is null)
                    continue;

                if (!string.IsNullOrEmpty(consumerTags[c]) && channels[c].IsOpen)
                {
                    try
                    {
                        channels[c].BasicCancel(consumerTags[c]);
                    }
                    catch (AlreadyClosedException)
                    {
                    }
                }

                channels[c].Dispose();
            }
        }
    }

    private static ulong GetQueueDepth(IModel channel, string queue)
    {
        try
        {
            return channel.QueueDeclarePassive(queue).MessageCount;
        }
        catch (OperationInterruptedException ex) when (ex.ShutdownReason?.ReplyCode == 404)
        {
            throw new InvalidOperationException($"Queue not found: {queue}");
        }
    }
}
