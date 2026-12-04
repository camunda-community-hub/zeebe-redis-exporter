using Io.Zeebe.Exporter.Proto;
using System;

namespace Io.Zeebe.Redis.Connect.Csharp.Consumer
{
    public class MessageStartProcessInstanceRequestRecordConsumer : IRecordConsumer
    {
        public static string STREAM = "zeebe:MESSAGE_START_PROCESS_INSTANCE_REQUEST";

        private readonly Action<MessageStartProcessInstanceRequestRecord> _consumer;

        public MessageStartProcessInstanceRequestRecordConsumer(Action<MessageStartProcessInstanceRequestRecord> action)
        {
            _consumer = action;
        }

        public void Consume(Record record)
        {
            record.Record_.TryUnpack(out MessageStartProcessInstanceRequestRecord unpacked);
            _consumer.Invoke(unpacked);
        }
    }
}
