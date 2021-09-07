# Uhrwerk Architecture
This document gives an high-level overview on the Uhrwerk architecture.
For further details, you will find references to the different subcomponents.

# 1 Components
Uhrwerk is composed of five modules:
* [uhrwerk-engine](./Engine)
* [uhrwerk-frame-manager](./FrameManager)
* [uhrwerk-common](./Common)
* [uhrwerk-config](./Config)
* [uhrwerk-backend](./Backend)

The interaction of these components is visualized in the graph below.

![architecture_image](../image/uhrwerk_architecture.svg)

The modules of uhrwerk are visualized inside the dashed box.
The user provides the rest:
* config files or input
* storage for data and the metastore
* transformation functions
* Spark session

# 2 Overview
The **uhrwerk-config** module contains the config-file reader, a low level validation and builders.
The user defines all resources and their connections either 
through the builders or in YAML config files.
These configurations are read by the config reader.
The config reader passes the input to an internal representation.
The input is validated using this representation.
Finally, the config reader parses the validated config in the model format defined in the *uhrwerk-common*.

The **uhrwerk-common** module contains model definitions and interfaces.
The model definitions are POJOs which contain all information about the dag (it's tables and connections) and the metastore. 
This information is basically given by the user's input.\
Besides that, there are two interfaces for the metastore and for the frame manager.
They basically provide the communication between the *uhrwerk-frame-manager* and the *uhrwerk-backend* modules.
The metastore interface has two purposes again.
One for storing or getting objects from the metastore such as tables, connection or partitions.
The other one is used for checking the dependencies in the metastore.
Both types come with companion objects,
which actually contain that information.
More detailed, they contain information about which connection, table or partition was successful or not.
The metastore interface is basically independent of how the backend is exactly implemented.
It provides the communication on an abstract level.
Similarly, the frame manager interface is independent of how the frame manager is exactly implemented.

The **uhrwerk-backend** module implements the storing and dependency checking of the metastore interface.
This is done in the the data access objects (DAOs), 
that are providing the abstract communication to the metastore
and doing the validation with all information that the metastore has,
like checking whether a certain dependency exists or whether a specific partition is ready to be used.

The **uhrwerk-frame-manager** module contains all implementations for the frame manager interface.
These implementations are used for reading and writing data frames from and to storage.
The first implementation is the Spark Frame Manager.
The user provides the Spark Session and the data storage to that Spark Frame Manager.
The tasks that a frame manager has to execute are delivered by the uhrwerk-engine via the frame manager interface.

The **uhrwerk-engine** module contains the environment, the task dispatcher, the table wrapper
and the `UhrwerkAppRunner`.
The engine coordinates all modules.
With the app runner the engine contains the main point of interaction with the user.
The user provides all configurations to the app runner, 
either as paths to the config.yml or as specific model definitions.
All that information is passed to the `Environment`,
which is calling the config reader and wrapping the transformations to the corresponding table objects.
The `DagTaskDispatcher` creates a DAG for a given time range first and then calls the table wrapper
for all the subsequent tasks. 
The table wrapper is then communicating with the metatore and the frame manager interfaces,
first, for reading and writing information on successfully processed partitions,
second, for doing the transformations.

# 3 Infrastructure
Current version of Uhrwerk uses [Apache Spark](https://spark.apache.org/) for reading, transforming and writing data. All metadata is stored in a MySQL/MariaDB database.

Currently Uhrwerk runs on a single Spark cluster. The Spark environment with all settings are given by the user to the selected FrameManager. The connection to the MySQL metastore is set by the environment configuration.

There are plans for:
*  Making use of multiple clusters automatically (can be done manually now)
*  Support direct transformations in SQL on DB (avoiding Spark)
*  Alternative database backends
*  Support spark extensions for managing datalakes (Apache Iceberg, Deltalake, Apache Hudi)