This page provides a guidance on how to perform basic operations using Uhrwerk.

## 1. Registering an Environment
The Environment is the connection to the backend of uhrwerk. To create an Environment, write a yaml config file and hand it over to the Environment.build method together with a Frame Manager. This is an example of an Environment Config: 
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

## 3. Loading Data 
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

These attributes will also be used to create the path where the table is stored after processing. Following is an example of a Table Config Yaml:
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
To setup Uhrwerk for processing, create the following objects:
1. FrameManager: responsible for reading and writing DataFrames. A SparkFrameManager is already provided, but you can also write a custom one.
2. Environment: The connection to the backend where all of the meta info is stored. Takes the FrameManager as input. Needs to be configured programmatically or with a yaml config file.

To process data, create a table wrapper by handing over the Table config and your custom transformation function.
As a parameter, the transformation function takes a TaskInput, which is a Map of Table Identities and their respective Data Frames for each of the sources and dependencies. The transformation function needs to hand back a Data Frame. In the simplest case of not changing the incoming Data Frame at all, a transformation function could look like this: 
```scala 
def udf(in: TaskInput): DataFrame =  {
    val ident = new SourceIdent("retail_mysql", "qimia_oltp.sales", "jdbc")
    in.inputFrames.get(ident) match {
      case Some(x) => x
      case None => throw new Exception("Table not found!")
    }
  }
```

A complete program for the simple loading and saving of one Data Frame might look like the following: 
```scala
package io.qimia.uhrwerk.example.retail_examples

import java.time.LocalDateTime

import io.qimia.uhrwerk.engine.Environment.SourceIdent
import io.qimia.uhrwerk.engine.{Environment, TaskInput}
import io.qimia.uhrwerk.framemanager.SparkFrameManager
import org.apache.spark.sql.{DataFrame, SparkSession}

object Simple_Loading_toJDBC extends App {
  val sparkSess = SparkSession.builder()
    .appName("Retail_SimpleLoading")
    .master("local")
    .getOrCreate()

  val frameManager = new SparkFrameManager(sparkSess)

  def udf(in: TaskInput): DataFrame = {
    //in.inputFrames.values.head
    val ident = new SourceIdent("retail_mysql","qimia_oltp.sales","jdbc")
    in.inputFrames.get(ident) match {
      case Some(x) => x
      case None => throw new Exception("Table not found!")
    }
  }

  val uhrwerkEnvironment = Environment.build("testing-env-config.yml", frameManager)
  uhrwerkEnvironment.addConnections("testing-connection-config.yml")
  val wrapper = uhrwerkEnvironment.addTable("retail_examples/simple_loading_tojdbc.yml", udf, true)

  val runTimes = Array(
    LocalDateTime.of(2020, 6, 1, 0, 0),
    LocalDateTime.of(2020, 6, 2, 0, 0),
    LocalDateTime.of(2020, 6, 3, 0, 0)
  )

  val results = wrapper.get.runTasksAndWait(runTimes, true)
  println(results)
}
```