# Common Module

# Components
The common module is the central module over which all modules communicate.
The central model definitions are made here
and the interfaces provide the connection to metastore and data storage.
Here, we will explain the architecture by presenting the different intersections with the other modules.

## 1 Connection to the config module
The common module contains the central model definitions of all uhrwerk elements,
i.e.:
* Metastore
* Connection
* Dag
* Table
* Partition
* Source
* Dependency
* Target

These definitions are POJOs, which contain the data that is provided by the user through the 
*config-module*. For example the user may define a table that has a source by writing a config.yml.
The config-module passes that information into the common-model POJOs for
a Table and Source.


## 2 Connection to the backend module
The common module contains the interfaces to the metastore together with their companion objects.
There are the interfaces for storing or getting objects from the metastore, i.e.:
* ConnectionService
* TableService
* PartitionService
* DependencyStoreService
* SourceService
* TargetService
* PartitionService
* PartitionDependencyService

Their save method returns the result of the saving 
(old object, new object, success, error, message) through their companion objects, i.e.:
* ConnectionResult
* TableResult
* ...

The get methods of the interfaces return a central model definition.\
Besides that, there is the TableDependencyService interface for checking in the metastore
which dependency partitions are processed.
Again, a TablePartitionResultSet is implemented to store this information.
The implementations of the interfaces are independently done in the uhrwerk backend.

## 3 Connection to the Frame Manager
The common module contains an interface to the Frame Manager.
This interface is used for loading Source and Dependency data frames from the data storage,
but also to write data frames to the storage.
The implementation of the FrameManager interface is independently done in the uhrwerk frame manager.

## 4 Connection to the Engine
There is no explicit input from the engine to the common module.
The engine just calls the methods that are implemented there, 
for executing the jobs.
The engine's TableWrapper calls the get and save methods from the metastore interface
and the write or load data frame methods from the frame manager interface.