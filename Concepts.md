# Uhrwerk Concepts
Uhrwerk is a frame work for continues pipeline execution.
It helps setting up and running pipelines efficiently on a regular temporal basis like hourly or daily.
But how does that exactly look like?
This and other core concept questions will be answered in the following.

![Uhrwerk concept](image/UhrwerkIdea.svg)

## The Uhrwerk Principle
The Uhrwerk principle is visualized in the graph below.
The main idea is having several data **sources**,
from which data is processed to certain **targets**.
The targets can be in a data warehouse or a cloud storage or even local files,
more general a data lake, that the user provides.
Each target in Uhrwerk is represented by a **table**.
These tables are the nodes inside the DAG that describes all pipelines, sources and tables.
Each table and source also comes with a **connection**, 
which is defining where the data is stored or should be written to in the data lake. 

![Uhrwerk concept](image/UhrwerkPrinciple.svg)

Uhrwerk devides the data processing into abstract **areas**.
Typically these areas are steps in your processing, 
like staging, processing, loading, dumping.
They might be connected to different data storage types, 
like it is shows in the graph.
Besides the area and the table name,
Uhrwerk structures the tables also by their **version** and **vertical**.
The vertical might depict the department or the business process to which 
the table belongs to.
The version of a table is used to keep track of changes in pipelines.

Now, each table either depends on another table or on a source.
The sources are out of control of the Uhrwerk user.
They are external data systems.
However, each table on which another tables depends on is called a **dependency**.

These dependencies form the DAG execution plan.
The level of dependency determines how parallel the DAG can be executed.
In the graph, the tables A would have level 0 dependency, 
whereas the tables B have level 1 dependency.
All tables in the same level can be executed in parallel
and therefore optimizing computation time.

Each table of a DAG can be executed or filled with a given temporal regularity.
Therefore, the tables are typically divided into temporal **partitions**.
This is depicted in the graph below.
There can be partitioned or unpartitioned sources.
Depending on the **select** that extracts the data,
also the first layer of tables can be partitioned (Table A1 and A2) or unpartitioned (Table A3).

![Uhrwerk_transform](image/UhrwerkPartitions.svg)

Now, the dependencies that one table has, are actually dependencies to a certain partition of another table.
Uhrwerk knows three types of transformations:
- **Identity**
- **Aggregate** 
- **Window**

Each type of transformation causes another set of partitions.
This is also depicted in the graph below.
The identity transformation conserves the number of partitions.
The aggregate transformation divides the number of partitions by the number that
is aggregated on. In this case two partitions.
The window transformation typically conserves the number of partitions, 
but aggregates data from multiple partitions.
In this case three.
In some cases you might want to have some more special window,
like aggregating data from four partitions, but only write that
every second partition time step.
This is also possible, but only with dividable amount of partitions.
Meaning, its not possible to aggregate three hours data every second hour.
Furthermore, windows will be obviously aggregated on past data.
Therefore, table B2 can only contain the partition 3:00 - 8:00.
There is no data for 1:00 or 2:00. 

![Uhrwerk_transform](image/transformType.svg)

-> To add: The Metastore
All information about:
- tables
- dependencies
- partitions
- sources
- connections

is stored in the metastore. 