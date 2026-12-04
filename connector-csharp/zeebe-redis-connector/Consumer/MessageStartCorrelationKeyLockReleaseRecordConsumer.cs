using Io.Zeebe.Exporter.Proto;
using System;

namespace Io.Zeebe.Redis.Connect.Csharp.Consumer
{
    public class MessageStartCorrelationKeyLockReleaseRecordConsumer : IRecordConsumer
    {
        public static string STREAM = "zeebe:MESSAGE_START_CORRELATION_KEY_LOCK_RELEASE";

        private readonly Action<MessageStartCorrelationKeyLockReleaseRecord> _consumer;

        public MessageStartCorrelationKeyLockReleaseRecordConsumer(Action<MessageStartCorrelationKeyLockReleaseRecord> action)
        {
            _consumer = action;
        }

        public void Consume(Record record)
        {
            record.Record_.TryUnpack(out MessageStartCorrelationKeyLockReleaseRecord unpacked);
            _consumer.Invoke(unpacked);
        }
    }
}
