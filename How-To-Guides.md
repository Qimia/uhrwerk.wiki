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

