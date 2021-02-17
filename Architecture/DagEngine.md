# Dag Engine Architecture
**Suggestion**

* We have to treat every batch separate, therefore a tree out of a dag is 
different for each batch.
* The user can choose to prefer quick output of early nodes or quick output
of end-table of tree (default to end-table)

One part will be a work queue. These are Table+partitions (DagTask) which are ready to
be processed because all their dependencies have been fulfilled. The execution engine
only needs to process them as per the configuration.

But to load this work queue there are multiple solutions. One particular factor is that
we might want to store the state of the dag execution at any time. If something
goes wrong then we want to see where it went wrong and at what part of the whole dag.

Option1: Very plain, keep a list of all dagtasks. Each holds the task itself
and the required dependencies. Whenever a dagtask is done, go over the list and remove
that particular dagtask from all requirement lists.

Upsides:
* easy to encode in the database
* easy to synchronize multithreading in the database
* Easier overview of what still needs to be done

Downsides:
* inefficient (relatively)

Option2: Create a full tree for every batch. Each node holds the dagtask,
the required dependencies, and references to the dagtasks which depend on it.
Whenever a dagtask is done, go to the referenced dagtask and remove the requirement
there.

At the start of the running process, put all dependencyless dagtasks on the queue.

Upsides:
* More efficient
* More natural memory layout

Downsides:
* More difficult overview (requires extra tree parsing)
* Difficult to encode in the db (can be done quite direct, using recursive queries)
* Needs thread barriers / syncing in the Requirements-update code (Can't be done on db)

Option3: A change in Option2 to use an ordered hashmap to hold all dagtasks.
The reference every node holds is simply a key in the hashmap.

Now it should be able to encode the hashmap as a list easily in the database.
We can encode the requirements in the database as well and sync on accessing that requirements table.
(Just like option 1).

It should still be relatively efficient where in cases with a lot of dagtasks it does not have
to over all of them to update the values.

We could have multiple keys for each node, or simply use the tuple of partitions in the key.

## Parallelization and bulking
Bulking means doing multiple partitions in a single spark job but still treating them as separate partitions.
This table setting will be obeyed when doing dag execution when possible.

If you want to bulk hourly batches at the last table of a tree, previous nodes will be bulked up too
if they are allowed to in their config. If they aren't then separate tasks will be made.

In the other direction, if you have an output table with 30 minute partitions and you request a
full day to be processed. Then the dag-builder should try and merge those 30 minutes together if
bulking is allowed for an upstream table. (Except if the target is getting an end partition as 
soon as possible, then this optimization is dropped)

Parallelism of 4 set for a table means that that table can be processed with 4 (bulk) batches
at a time. This will be ignored in the dag execution case. It is a difficult problem to solve how
to combine multiple parallelism-set tables which run at the same time. For now I suggest that we have a
parallelism set for the complete dag execution. This can be a crude multiplier when a cluster is scaled
up for backfill (or a separate cluster is used).

**Future**: It is interesting to see how other orchestration engines fix this.

Oozie is the most Hadoop-native. It uses queues with a certain capacity. You need to
set the capacity for each queue, and how much capacity each job gets. And it has features to
use more capacity if it is available.

Airflow only sees a spark-submit operator whenever a dagtask needs to run. Any capacity planning
the user builds ontop of that.

Azkaban has a notion of [running concurrently](https://azkaban.readthedocs.io/en/latest/useAzkaban.html#concurrent-options)
but capacity planning is also not really part of the feature set.

## Current Implementation of Async Dag Execution

At the moment, we have implemented an asynchronous method for running the DAG engine. Given a target table and partition, a task list is prepared and passed to the DAG Dispatcher. Given a number of threads `n` that should be used, which dictates how many TablePartitions will be processed concurrently. All the table partitions that have no missing dependencies, will immediately be scheduled to run immediately. Of course only `n` of them can ran concurrently. 

Upon the completion of a TablePartition,:
1. We control its upstream dependencies and remote the finished task from their missing dependencies list. 
2. We check these upstream dependencies if they have any missing dependencies now. For any upstream dependency `x`
    a.  If `x` has no missing dependencies left, then we can schedule the task by  adding to run in the Thread pool. Once it completes, the steps 1 & 2 will be repeated for `x`.
    b. If there are missing dependencies, then `x` has to wait. Its other dependencies are surely in the Thread Pool, and once they're all done, `x` will be triggered and steps 1 & 2 will be repeated for `x`.
At the moment, we're not doing any prioritization of the tasks. It's simply the first task to clear all its missing dependencies will be run first.