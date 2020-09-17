# Uhrwerk Architecture
This document gives an high-level overview on the Uhrwerk architecture.
For further details, you will find references to the different subcomponents.

# 1 Components
Uhrwerk is composed of five modules:
* uhrwerk-engine
* uhrwerk-frame-manager
* uhrwerk-common
* uhrwerk-config
* uhrwerk-backend

The interaction of these components is visualized in the graph below.

![architecture_image](image/uhrwerk_architecture.svg)

The modules of uhrwerk are visualized inside the dashed box.
The user provides the rest:
* config files or input
* storage for data and the metastore
* transformation functions
* Spark session

# 2 Overview
The **uhrwerk-config** module contains the config-file reader, first validation and builders.
The user defines all resources and their connections either 
through the builders or in YAML config files.
These configurations are read by the config reader.
The config reader passes the input to an internal representation.
The input is validated using this representation.
Finally, the config reader passes the validated config in the model format defined in the *uhrwerk-common*.

The **uhrwerk-common** module contains model definitions and interfaces.
There are basically two types of POJOs, namely Metastore and Model.
The **Model** definitions are POJOs which contain all information about the dag (it's tables and connections), the metastore, tables and connections, 
which are basically determined by the user's input.
The **Metastore** POJOs contain the information that the metastore has about tables, sources and connections.
More detailed, it contains information about which connection was successful or not
and all information about which source was successfully processed
or which table being a target or dependency for other tables are successfully processed.\
There are also two types of interfaces.
The Metastore and the Frame Manager interfaces.
They basically provide the communication between the uhrwerk-frame-manager and the uhrwerk-backend modules.

The **uhrwerk-backend** module contains the DAOs, 
that are basically the providing the abstract communication to the metastore.
Here, all meta information is manifested in tables.

The **uhrwerk-frame-manager** module contains the Spark Frame Manager.
The user provides the Spark Session and the data storage to the Spark Frame Manager.
The Spark Frame Manager is then executing tasks like
transforming, moving, joining, aggregating data.
The tasks that the frame manager has to execute are delivered by the uhrwerk-engine.

The **uhrwerk-engine** module essentially contains the environment and the executor.
The engine coordinates and runs all modules.
With the environment the engine contains the main point of interaction with the user.
The user provides all of the previously described configurations to the environment object,
which is calling the config reader and manifesting the information in the metastore.
Furthermore, the user provides the transformation functions to the environment, 
that the Spark Frame Manager has to execute on the data.
All the information of the environment is given to the executor, 
which creates a DAG first for a given time range and then runs the subsequent tasks 
by calling the Spark Frame Manager.
