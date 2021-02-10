# Monitoring Design

Monitoring for Uhrwerk will consist out of (structured) logs and metrics.

## Logging

We use Log4J because it is already heavily integrated in Spark. We need to make sure it works with different cloud monitoring tools.

* Using a log4j appender for a setting 
    * On-premise logging
    * Azure Monitor [has one][1]
    * Cloudwatch [has an unofficial one][2]
    * Google Cloud [has some support][3], this is less important for now

## Current state

There is some logging happening but it is spotty and could be done more organized.

## Minimum level of robust logging

* Logs need to be added at all important events (A lot are there but we can add some as we improve Uhrwerk)
* Logs need to have [context][91] added
* There need to be examples of pushing logs to Cloud-providers (AWS Cloudwatch, Azure Monitor)
* Logs need to be namespaced when sending to cloud providers
* Perhaps examples of pushing log files to object storage and using *spark history-server*.

## Metrics

Spark metric integration is done with [DropWizard metrics][4]. These can be accessed by default already through JMX, Prometheus, Graphite (directly)
and written with lsf4j or csv.

Azure Monitor has [an example][6] with their own [custom integration][5]. One option we have here is build our own [UhrwerkMetricsSystem][7] and integrate
that with the Azure LogAnalytics metric sync that is already build. Another option would be to try and reuse most of UserMetricsSystems as well and
simply add a flag for Cloudwatch. 

On the cloudwatch side of things, Spark EMR has [it's own integration][8] for metrics with Cloudwatch, but this is not something we want to rely on.
There is also an [example spark-project][9] with a custom listener to send metric data to Cloudwatch

### Current state

No metrics are currently provided except for the ones that Spark exposes by default. There are no examples of using the default ones to output information
to any cloud integration. 

### Minimum level of robust metrics

To have at least some reasonable metrics and events we need:

* Event trigger when table fails / succeeds 
* Timer of table-job runtime (add how many partitions it is trying to process)

Preferably we know for each datapoint for which table and if it ran using the DagRunner what the target table
was. If this is very difficult to complete at first, then this information should go into (structured) logs at first.

[1]: https://docs.microsoft.com/en-us/azure/architecture/databricks-monitoring/application-logs#send-application-logs-using-log4j
[2]: https://github.com/speedwing/log4j-cloudwatch-appender
[3]: https://cloud.google.com/functions/docs/concepts/java-logging
[4]: https://metrics.dropwizard.io/4.0.0/index.html
[5]: https://github.com/mspnp/spark-monitoring
[6]: https://docs.microsoft.com/en-us/azure/architecture/databricks-monitoring/application-logs#send-application-metrics-using-dropwizard
[7]: https://github.com/mspnp/spark-monitoring/tree/master/src/spark-listeners/src/main/scala/org/apache/spark/metrics
[8]: https://github.com/pdeyhim/spark-emr/blob/master/core/src/main/scala/org/apache/spark/metrics/sink/CloudwatchSink.scala
[9]: https://github.com/awslabs/aws-cloudwatch-metrics-custom-spark-listener
[91]: https://sematext.com/blog/log4j-tutorial/#toc-nested-diagnostic-context-10