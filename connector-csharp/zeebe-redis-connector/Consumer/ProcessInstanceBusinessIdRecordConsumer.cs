using Io.Zeebe.Exporter.Proto;
using System;

namespace Io.Zeebe.Redis.Connect.Csharp.Consumer
{
    public class ProcessInstanceBusinessIdRecordConsumer : IRecordConsumer
    {
        public static string STREAM = "zeebe:PROCESS_INSTANCE_BUSINESS_ID";

        private readonly Action<ProcessInstanceBusinessIdRecord> _consumer;

        public ProcessInstanceBusinessIdRecordConsumer(Action<ProcessInstanceBusinessIdRecord> action)
        {
            _consumer = action;
        }

        public void Consume(Record record)
        {
            record.Record_.TryUnpack(out ProcessInstanceBusinessIdRecord unpacked);
            _consumer.Invoke(unpacked);
        }
    }
}
