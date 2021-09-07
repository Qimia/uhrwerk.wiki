# Uhrwerk engine
The engine is responsible for the orchestration of the different parts and elements of uhrwerk.
The engine is the user's access point to Uhrwerk. 

The engine includes the *UhrwerkAppRunner*, 
which runs the transformation that a user defines for a certain table configuration.
Both transformations and table metadata are wrapped in the *TableWrapper*, 
which is parsed to the *Environment*.
The environment keeps track of all tables currently loaded, and 
offers methods to load new tables and new connection configurations.
The `io.qimia.uhrwerk.engine.dag` package adds the possibility to process multiple
tables concurrently, in order to produce a particular (end) point in a user's graph.

## UhrwerkAppRunner
The AppRunner includes the `run` method for running Uhrwerk.
The user parses the configuration,
the table that should be processes with a given start and end date,
the spark session
and further Uhrwerk specific configurations to that method.
The run method then creates an environment object from that information
and adds the given tables with their transform function to it.
Finally, the task are executed using the `DagTaskDispatcher` or the TableWrapper's `runTask` method.

## TableWrapper
The TableWrapper ties the usercode to Uhrwerk's table model, and gives it a means of execution. To allow for this
execution the environment has to give the wrapper a *FrameManager* implementation.
This implementation is chosen by the user.

The TableWrapper implements a `runTasks` which tries to process a table for a given set of partitions. It does this using the
following rough steps:

1.  Call TableDependencyService processingPartitions
2.  Split partitions up into consecutive groups of partitions set by max-bulk parameter
3.  For each group of partitions start a Future

and then for each future: 

4.  Load all dependencies
5.  Load all (automatic) sources + prepare non-automatic ones
6.  Run the usercode on sources and dependencies
7.  Write usercode's output to targets

and then for every success reported by a future

8. Write partition and partition-dependency logs using those services

There is also a convenience wrapper for runTasks with a threadpool, so user's can run a single TableWrapper easily.

## Environment
The environment is there for keeping track of all the tables and setting up the scene for processing.
Generally a user asks the environment to load connections first and then tables, or a complete dag at once.
Each can be loaded from a yaml file or from a uhrwerk-common model object (created by builders for instance).

The main ways of interacting with the environment are

*  Load Connection
*  Load Table
*  Load DAG
*  Get TableWrapper


## Dag execution
The execution part is concerned with being able to process a particular table in the dag, and all it's dependencies
for a given list of partitions required. It is split up into two parts. `DagTaskBuilder` for creating a queue of tasks and `DagTaskDispatcher` for running this queue of tasks.

DagBuilder builds it's queue by recursively going down the dependencies of a target table and tracking which partitions
are needed (by mapping transformations). It also adds depts information for each table. The ordering by default is
all tables needed for a particular partition-group, and then everything needed for the next.

The Dispatcher works by filtering duplicate builder-tasks, and then running down the queue one after each other.
There is a parallel mode in which all builder-tasks are ordered by dept, running tasks with the same dept at the
same time.






