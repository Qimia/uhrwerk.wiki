# Uhrwerk backend
The backend module is responsible for all communication with the metastore.
Generally there are two sets of interfaces defined in the common module that the backend has
to implement.

One is related to the storing and retrieving of graphs / tables and related objects.
Another is checking if a set of partitions is ready to be processed for a particular
table.

At this point there is only a MySQL implementation for the backend but there is no
reason not to implement more variants in the future.

## Storing model data
For most of the model objects defined in the common module in `io.qimia.uhrwerk.common.model`
there is a service defined there as well in `io.qimia.uhrwerk.common.metastore.config` which is implemented
for each backend by its Data Access Objects (DAOs).

Generally users of the backend store objects using only 4 of those services.
* Connection
* Table
* Partition
* PartitionDependency

Of those Connection, Partition and PartitionDependency are straightforward store and retrieve functions.

Storing a table means that the TableDAO will call the SourceDAO/DependencyDAO/TargetDAO to make sure all the
elements are stored.

![save_sequence](../image/table_save_sequence.svg)

The TableDAO is also responsible on saving to perform the second verification. This is a verification
only possible by combining the configuration of one table with all the already stored tables. Like checking
if a dependency exists and if it has indeed the right partition size. It will also double check if the source 
has a matching partitioning to the table.

The return object for the table save contains the return objects of the other DAOs used plus information about
storing the table model object. These return objects are structured similarly with a success, error, saved object, 
and error reporting.

## processingPartitions
The dependency checking service described in the common module in `io.qimia.uhrwerk.common.metastore.dependency`
revolves around an interface with a single method called `processingPartitions`. It says for a given table
and list of partition starting timestamps, which timestamps are ready to run, which are not ready yet and which
were already completed.

The returning object `TablePartitionResultSet` has a `TablePartitionResult` for each partition, and it has a
`DependencyResult` for each dependency of the table.

Calling this does not change the state of the metastore but only provides information. The implementation does
contain a lot of logic about when a partition is ready to be processed or not.

![dependency_checking](../image/table_processingPartitions.svg)
 
