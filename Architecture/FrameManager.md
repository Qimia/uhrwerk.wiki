# Frame Manager Module

# Components
The Frame Manager module includes all implementations of the FrameManager 
interface in uhrwerk-common.
These implementations either write or load data frames.
There could be spark, iceberg, deltalake or hudi versions to get or write dataframes.
Up to now there is a SparkFrameManager implemented.
The three possible write and load methods that are implemented are explained in the following.

## 1 Write Data Frame

The method writeDataFrame takes a data frame as input.
This is provided by the FrameManger interface in the *uhrwerk-comon* module.
Furthermore, the method takes a location (Table object) where to write to
and optional partitioning information as input. 
The data frame is then written to the given location in the data storage.

![writeDF](../image/writeDF.svg)


## 2 Load Dependency Data Frame

The method loadDependencyDataFrame takes a BulkDependenyResult
and optional Spark reading options as input.
The BulkDependenyResult is a list of partition timestamps, the dependency, a connection and 
the information whether the specific partition has successfully been processed.
The successful dependency partitions are then read from the data storage and 
returned to the FrameManager interface as data frame.

![writeDF](../image/dependencyDF.svg)

## 3 Load Source Data Frame

Similarly to the dependency loader,
the method loadSourceDataFrame loads a data frame from the data storage.
The method's input is one source object and an optional start and end timestamp (exclusive).
Further spark reading options can be provided to specify the parallel loading.
Again, this information is provided through the FrameManager interface,
to which the data frame, which is read from data storage is also returned to. 

![writeDF](../image/sourceDF.svg)
