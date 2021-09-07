This page provides a guidance on how to perform basic operations using Uhrwerk.

## 1. Registering an Environment
The Environment is the connection to the backend of uhrwerk, also called metastore. 
To create an Environment, write a yaml config file and hand it over to the Environment.build method together with a Frame Manager. This is an example of an Environment Config: 
```yaml 
metastore:
  jdbc_url: 'jdbc:mysql://localhost:53306/UHRWERK_METASTORE'
  jdbc_driver: 'com.mysql.cj.jdbc.Driver'
  user: UHRWERK_USER
  pass: Xq92vFqEKF7TB8H9
```

To build the Environment, create a Frame Manager and then use Environment.build(), specifying the path where the config can be found:
```scala 
val sparkSess = SparkSession.builder()
    .appName("loadDims")
    .master("local[*]")
    .config("driver-memory", "6g")
    .getOrCreate()

val frameManager = new SparkFrameManager(sparkSess)

val uhrwerkEnvironment = Environment.build("testing-env-config.yml", frameManager)
```

## 2. Register connections
Registering connections enables Uhrwerk to read from- and write to them. Connections will be of type JDBC, S3 or File System. To register connections, use either the ConnectionBuilder or a yaml file with the Environment.addConnections method. This is an example of a Connection Config: 
```yaml
- name: "yelp_mysql"
  jdbc:
    jdbc_url: 'jdbc:mysql://localhost:53306/yelp_db'
    jdbc_driver: 'com.mysql.cj.jdbc.Driver'
    user: root
    pass: mysql

- name: "local_fs_lake"
  file:
    path: './example_datalake'

- name: "local_fs_source"
  file:
    path: './example_dataset'

- name: "yelp_dwh"
  jdbc:
    jdbc_url: 'jdbc:mysql://localhost:53306'
    jdbc_driver: 'com.mysql.cj.jdbc.Driver'
    user: root
    pass: mysql

- name: "retail_mysql"
  jdbc:
    jdbc_url: 'jdbc:mysql://localhost:43306/'
    jdbc_driver: 'com.mysql.cj.jdbc.Driver'
    user: root
    pass: mysql
```

To build the connections, run the addConnections() method of your Environment object:
```scala
uhrwerkEnvironment.addConnections("testing-connection-config.yml")
```

## 3. Register a table 
__Preconditions__:
* Uhrwerk Backend is set up and running
* Connectivity to source and target is ensured

Data in Uhrwerk can come from two different places: 
* Sources: External and not yet registered in the Uhrwerk metastore, can be json, parquet, jdbc, orc, libsvm, csv, text, avro
* Dependencies: Internal results of other processing on Uhrwerk, already registered in Uhrwerk metastore including location information

To load data from A to B, you have to register a table in the Uhrwerk metastore using either yml files or code. To do so, you will first have to register the connection(s) that the table sources and targets are tied to. The table config has to contain at least one source or dependency and at least one target. In the metastore, the table is identified by:
* area
* vertical
* table(name)
* version

These attributes will also be used to create the path where the table is stored after processing.

### 3.1 Partitioned tables
We often come across tables that contain a DateTime column, indicating when an entry was inserted or last updated. In Uhrwerk, you can make use of this column to only read the necessary partition in a specified frequency. 
To do so, we need to specify a select query and the column name for the source table, as well as the partition unit and size.   
Following is an example of a Table Config Yaml for a partitioned table:
```yaml
area: "staging"
vertical: "retail"
table: "sales"
version: "1.0"
parallelism: 1
max_bulk_size: 1
partition:
  unit: "days"
  size: 3

sources:
  - connection_name: "retail_mysql"
    path: "qimia_oltp.sales"
    format: "jdbc"
    version: "1.0"
    partition:
      unit: "days"
      size: 3
    select:
      query: "SELECT * FROM <path> WHERE selling_date >= '<lower_bound>' and selling_date < '<upper_bound>'"
      column: "selling_date"

targets:
  - connection_name: "retail_mysql"
    format: "jdbc"
```

### 3.2 Custom sql query file
Instead of defining the query directly in the config yaml file, it also possible to substitute it with the path to an sql file that contains the query as seen below. 
```yaml
area: "staging"
vertical: "retail"
table: "salesFacts"
version: "1.0"
parallelism: 1
max_bulk_size: 1
partition:
  unit: "days"
  size: 1

sources:
  - connection_name: "retail_mysql"
    path: "qimia_oltp.sales_items"
    format: "jdbc"
    version: "1.0"
    partition:
      unit: "days"
      size: 1
    select:
      query: "retail_examples/salesFact-loader.sql"
      column: "selling_date"

targets:
  - connection_name: "retail_mysql"
    format: "jdbc"
```

```sql
SELECT si.product_id, si.quantity, s.*
FROM qimia_oltp.sales_items si
JOIN qimia_oltp.sales s
ON si.sales_id = s.sales_id
WHERE s.selling_date >= '<lower_bound>'
AND s.selling_date < '<upper_bound>'
```

### 3.3 Unpartitioned tables
Tables are not always partitioned and sometimes we simply want to read a whole table, especially when it is small. To make Uhrwerk read an unpartitioned table, simply leave out the fields for partitioning and querying. 

```yaml
area: "staging"
vertical: "retail"
table: "employeeDim"
version: "1.0"
parallelism: 1
max_bulk_size: 1

sources:
  - connection_name: "retail_mysql"
    path: "qimia_oltp.employees"
    format: "jdbc"
    version: "1.0"

targets:
    - connection_name: "retail_mysql"
      format: "jdbc"
```

### 3.4 Perform the registration
A table has to be accompanied by a transformation function. The transformation function receives a TaskInput as parameter and produces a TaskOutput. The TaskInput is a Map of table identities and their respective data frames. The TaskOuput is essentially a data frame with optional custom writing parameters. In the simplest case, the transformation will simply get a data frame from the TaskInput and return it wrapped in a TaskOutput. The following is an example of a HOF that produces such a loading function.
```scala 
def simpleLoad(ident: SourceIdent): (TaskInput => TaskOutput) = {
    def udf(in: TaskInput): TaskOutput = {
      in.loadedInputFrames.get(ident) match {
        case Some(x) => TaskOutput(x)
        case None => throw new Exception(s"Table ${ident.toString} not found!")
      }
    }
    udf
  }
```

Once the transformation function is written, the table can be registered in Uhrwerk. To do so, the Environment.addTable() method has to be called. As input, it takes the path the yaml file and the transformation function. It returns a table wrapper for the table. The following shows how to register a table using the HOF shown above. 
```scala
val salesWrapper = uhrwerkEnvironment.addTable("retail_examples/staging/retail/salesFact_1.0.yml",
    simpleLoad(SourceIdent("retail_mysql", "qimia_oltp.sales_items", "jdbc")))
```

## 4 Use Cli-tools
Easily start, review the state of, or change the configuration, of Uhrwerk.

### 4.1 Use `uhrwerk-start.py` to process tables
Uhrwerk-start is a method Uhrwerk as a framework. In the background it runs spark-submit against a spark-cluster with the right parameters.

An explanation of the settings are:

**TABLE_ID**: The "area.vertical.name.version" string that is defining the target table that needs to run. Class needs to be present in the *USER_JAR*.

**USER_JAR**: The jar with compiled user-transform classes. This is loaded by the framework according to class_name rules (custom classname in 
the settings or `area.vertical.name.version` if none is set).

**--spark_properties**: This is a file containing the settings for connecting to a spark-cluster (or running locally) and setting the
other [spark configuration options](https://spark.apache.org/docs/latest/configuration.html). There is an example next to the script, called
"example_spark.conf". This one is loaded by default when this setting is not set.

**--uhrwerk_jar_location**: The Uhrwerk jar location, required for the Uhrwerk framework to start. Default is set to the repository's standard
build location.

For setting up the configuration of Uhrwerk there are multiple options.

Either set **--config_directory** to a config directory, and make sure the configuration is layed out according to the following rules:
* *uhrwerk.yml* at toplevel contains the uhrwerk-metastore configuration
* All other top level yml files are connection configuration files
* Every table configuration is in a subdirectory `/area/vertical/tablename/` and is called `tablename_version.yml`

Another option is to load a complete dag-file at once. Set **--uhrwerk_config** to the uhrwerk configuration (metastore connection information), and
point **--dag_config** to the dag configuration yaml file.

Finally there is an option to add all individually. Set **--uhrwerk_config** to the uhrwerk configuration. For **--table_configs** give a list of locations
for each of the tables you want loaded (separated by space). For **--conn_configs** give a list of connection configuration locations.

The following options adjust which partitions will be processed.

**--lower_bound**: timestamp of the start of the first partition that needs to be processed (inclusive start of the range).
If no lower bound is given, but some partitions have been processed in the past for this table, then Uhrwerk will find the last
processed partition and continue from that point.

**--upper_bound**: timestamp of the start of the first partition that shouldn't be processed anymore (exclusive end of the range).
If no upper bound is given, uhrwerk will take the last full partition-slot as end-date.

**--dag_mode**: process the dependencies too in this single spark context (using a dag-runner).

And there are options to setup how uhrwerk should process tables.

**--parallel**: How many threads should be used (**not by spark directly**) to start separate Uhrwerk tasks.

**--clusterdeploy**: Activate spark-submit cluster mode (by default it starts in client mode). See [here](https://spark.apache.org/docs/latest/submitting-applications.html#launching-applications-with-spark-submit)

**--overwrite**: Uhrwerk starts by storing input configurations. By default, it will throw an error if the configuration has
changed, relative to what is already stored in the metastore. If the overwrite flag is activated it will simply overwrite what
it has found (which can be easier for development).

Now to test if your setting's are being read correctly there is a **--dryrun** command which prints the spark-submit command
instead of executing it.

### 4.2 Use `uhrwerk-partitions-table.py` to get processed partitions

Uhrwerk-partitions-table is a method to check which partitions have been processed according to the metastore.
The most basic way of using it is:
```
./uhrwerk-partitions-table.py uhrwerk-config.yml
```
Here, only the path to the config.yml that is used to create the metastore needs to be parsed.
However, there are several other options, that are explained in the following:

**--table_id**:
the table_id option takes a string of `area.vertical.table.version` as argument.
Then, only the partitions from that table are selected.

**--l** / **--lower_bound**:
the lower_bound option takes a date time as input.
Then, only the partitions above that time point are selected.

**--u** / **--upper_bound**:
the lower_bound option takes a date time as input.
Then, only the partitions below that time point are selected.

```
./uhrwerk-partitions-table.py uhrwerk-config.yml -table_id area.vertical.table.version --l 2020-01-01T00:00:00 --u 2020-01-10T00:00:0
```