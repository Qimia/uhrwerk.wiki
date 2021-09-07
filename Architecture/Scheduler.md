# Scheduling (Design Notes)

## Current state
There is no specific scheduler. We can run a complete dag with certain tables as outputs for a given set of partitions.
We have cli-tools (`uhrwerk-start.py`) that help with calling spark-submit with the right configuration.

At this point we can use a cron-task to trigger complete dag runs. We can use [Azure Databricks Jobs][1] to start
a spark-submit call which is the output when using `--dryrun` on the cli-tools script.

Something similar is [possible on EMR][2] but requires more manual work at this time.

## Goal

We want a continuous service which makes sure that we can always change the scheduling at any time.
It should be in charge or triggering the jobs.

Triggering could happen at 2 levels. One is inside the spark-job. This is especially useful if
we want to do micro-batches and don't want to pay the start-up/shutdown time of a spark-job. 
Another level would be separate from the complete spark-cluster. In that case the service should
have the ability to trigger Uhrwerk dagruns on different spark clusters.

A management web-ui could be integrated into this service but it could also be made separately.

### Early design

To get a MVP for Uhrwerk triggering we should rely as much as possible on available services.
On an on-premise spark-cluster we can rely on cron-tasks which can use the `Cli-tools/uhrwerk-start.py`
tool. In that case it should be able to trigger jobs on a different machine than the current one. This
still requires a solution for sharing the configuration.

For Azure we could create an Azure Function. There are [time-triggers available][3] and it would make
it easier to use across different spark installations (HDInsight, Databricks, Synapse). But it would
require some work to support all these different platforms.

For AWS it is also more common to use [a similar pattern][4] and trigger Spark jobs using lambda functions.
In both cloud cases this would make it easy to integrate with other services. But it doesn't make it a
scheduling service (only a trigger). The scheduling is still done using the function timer by Azure/AWS.

### Other notes

We could access the Metastore from the service, and store scheduling information in there.


[1]: https://docs.microsoft.com/en-us/azure/databricks/jobs
[2]: https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark-submit-step.html
[3]: https://docs.microsoft.com/en-us/azure/azure-functions/functions-create-scheduled-function
[4]: https://docs.aws.amazon.com/prescriptive-guidance/latest/patterns/launch-a-spark-job-in-a-transient-emr-cluster-using-a-lambda-function.html