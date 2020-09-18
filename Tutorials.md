# Tutorial 1: Getting Started
When starting do develop your data pipelines with Uhrwerk, there are a few core concept to understand.
This tutorial will focus on building a simple DAG that combines and transforms tables from an operational retail schema 
and produces a star schema for data warehousing.

## Step 1: Designing your DAG
The core of your Uhrwerk infrastructure is made up by DAGs (Directed Acyclic Graphs). 
DAGs define dependencies between the nodes which are made of tables. The dependencies will reflect on the order of 
execution once the DAG is setup and running.
Each table that can be found in the DAG will contain information on how it is sourced and where it is written. 
In that context, "Sources" will be used to describe data that is stored externally and not(!) computed by Uhrwerk. 
The term "Dependency" on the other hand describe data that is a result of computation in Uhrwerk, 
more specifically data that is a "Target" of another table inside of Uhrwerk. 

In our examples, we have tables about sales transactions for a clothing retailer. 
We will use Uhrwerk to build a classical Data Warehouse to facilitate faster reading and a user-friendly analysis of 
the data. 
Our DAG will look like the following. 
![DAG](image/Uhrwerk_Tutorial_DAG.png)
As you can see, we have the sales transactions as fact table and the products, employees and stores as dimensions. 
As usual when developing a Data Warehouse, the fact table is depicting a process and as such has a timestamp. 
This timestamp can be used to partition the data. 
Uhrwerk can make use of this by only loading the necessary partitions and thus reducing the load. 
Assuming the pipeline is supposed to run daily, we will only read the sales transactions of one day and load them to 
the staging area. 
We will also load the dimensions to that staging area, while creating a surrogate key from the hash of their columns, 
effectively enabling a type 2 slowly changing dimension. 
We then read the fact and dimension tables from the staging area and join them to insert the generated surrogate key in 
the fact table. 
The tables are then written to the "dwh" area.

## Step 2: Defining tables and connections
Once we know how our DAG should look like, we can go ahead and define the tables and the connections. 
Because Uhrwerk will automatically load the data for us, we need to provide it with information on where to find the 
data by creating connection objects. 
In this tutorial, we will create the configuration objects by writing yaml files, but it also possible to create the 
configuration objects programmatically by using their builders. 
For our case, the data is stored on a local mysql database running in docker. 
The yaml configuration looks like the following: 
```yaml
- name: "retail_mysql"
  jdbc:
    jdbc_url: 'jdbc:mysql://localhost:43306/'
    jdbc_driver: 'com.mysqgi.cj.jdbc.Driver'
    user: root
    pass: mysql
```
For convenience, we will use this connection both for the source and the target database in this tutorial. 
Obviously, the source and target database will usually be different, so the analytical workloads being executed do not 
hinder the normal operations on the OLTP database.

The table configuration will be looking very similar for all of the dimensions. 
They all do not have any data column that can be used for reading partitions. 
The following shows the product dimension as an example: 
```yaml
area: "staging"
vertical: "retail"
table: "productDim"
version: "1.0"
parallelism: 1
max_bulk_size: 1

sources:
  - connection_name: "retail_mysql"
    path: "qimia_oltp.products"
    format: "jdbc"
    version: "1.0"

targets:
  - connection_name: "retail_mysql"
    format: "jdbc"
```
The dimensions will be read as unpartitioned tables in our case, because their size is rather small and they do not 
contain a last_updated column. 
Once they are read to the staging area and used to process the fact table, they can be written to the dwh area. 
The yaml for the product dimension in the dwh area looks like the following.
```yaml
area: "dwh"
vertical: "retail"
table: "productDim"
version: "1.0"

dependencies:
  - area: "staging"
    vertical: "retail"
    table: "productDim"
    format: "jdbc"
    version: "1.0"

targets:
  - connection_name: "retail_mysql"
    format: "jdbc"
```

The sales facts that we load into the staging area will also look mostly similar. 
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
However, in contrast to the dimensions, the facts will be read as partitioned. 
In this case, we specify that they should be read daily and specify a sql file as the select query.
This sql file will join the sales and the sales_items table on the source database to achieve the granularity that we 
strive for.
```sql
SELECT si.product_id, si.quantity, s.*
FROM qimia_oltp.sales_items si
JOIN qimia_oltp.sales s
ON si.sales_id = s.sales_id
WHERE s.selling_date >= '<lower_bound>'
AND s.selling_date < '<upper_bound>'
```

The table definition for the sales facts in the dwh area is a little different. 
There are now a bunch of dependencies and no source. 
This means that this table will only be computed once the dependencies are done.  
The yaml file looks like this:
```yaml
area: "dwh"
vertical: "retail"
table: "salesFact"
version: "1.0"
parallelism: 1
max_bulk_size: 1
partition:
  unit: "days"
  size: 1

dependencies:
  - area: "staging"
    vertical: "retail"
    table: "salesFacts"
    format: "jdbc"
    version: "1.0"
    transform:
      type: "identity"
  - area: "staging"
    vertical: "retail"
    table: "productDim"
    format: "jdbc"
    version: "1.0"
  - area: "staging"
    vertical: "retail"
    table: "employeeDim"
    format: "jdbc"
    version: "1.0"
  - area: "staging"
    vertical: "retail"
    table: "storeDim"
    format: "jdbc"
    version: "1.0"

targets:
  - connection_name: "retail_mysql"
    format: "jdbc"


```

We then reuse the salesFact that gets written to compute a daily aggregation of it. 
This salesFactDaily will be executed every three days and as such be of type `aggregation`, since the normal salesFact is 
running daily. 
The yaml for it looks like the following:
```yaml
area: "dwh"
vertical: "retail"
table: "salesFactsDaily"
version: "1.0"
partition:
  unit: "days"
  size: 3

dependencies:
  - area: "dwh"
    vertical: "retail"
    table: "salesFact"
    version: "1.0"
    format: "jdbc"
    transform:
      type: "aggregate"
      partition:
        size: 3

targets:
  - connection_name: "retail_mysql"
    format: "jdbc"
```

We also reuse the salesFact to perform a transformation of type `window` on it.
The transformation is similar to the aggregation, but instead of running every three days, it will run every day and 
collect the data from the last three days.
The configuration for that table looks like the following.
```yaml
area: "dwh"
vertical: "retail"
table: "salesFactWindow"
version: "1.0"
partition:
  unit: "days"
  size: 1

dependencies:
  - area: "dwh"
    vertical: "retail"
    table: "salesFact"
    version: "1.0"
    format: "jdbc"
    transform:
      type: "window"
      partition:
        size: 3

targets:
  - connection_name: "retail_mysql"
    format: "jdbc"
```

## Step 3: Executing the DAG
Once the Configuration is setup, it is time to do the coding. 
For a more systematic overview, we have divided the processing in three programs, but it can be easily integrated into one. 
The following shows the Scala Singleton for loading the dimensions into the staging area.  
```scala
package io.qimia.uhrwerk.example.retail_examples

import io.qimia.uhrwerk.engine.Environment.SourceIdent
import io.qimia.uhrwerk.engine.{Environment, TaskInput, TaskOutput}
import io.qimia.uhrwerk.framemanager.SparkFrameManager
import org.apache.log4j.{Level, Logger}
import org.apache.spark.sql.functions.{col, hash}
import org.apache.spark.sql.{DataFrame, SparkSession}

object LoadDims extends App {
  val sparkSess = SparkSession
    .builder()
    .appName("loadDims")
    .master("local[*]")
    .config("driver-memory", "6g")
    .getOrCreate()

  Logger.getLogger("org").setLevel(Level.WARN)

  def simpleHashLoad(ident: SourceIdent, colName: String): (TaskInput => TaskOutput) = {
    def udf(in: TaskInput): TaskOutput = {
      in.loadedInputFrames.get(ident) match {
        case Some(df) => TaskOutput(df.withColumn(colName, hash(df.columns.map(col): _*)))
        case None => throw new Exception(s"Table ${ident.toString} not found!")
      }
    }

    udf
  }

  val frameManager = new SparkFrameManager(sparkSess)

  val uhrwerkEnvironment = Environment.build("testing-env-config.yml", frameManager)
  uhrwerkEnvironment.addConnectionFile("testing-connection-config.yml")

  val prodWrapper = uhrwerkEnvironment.addTableFile(
    "retail_examples/staging/retail/productDim_1.0.yml",
    simpleHashLoad(SourceIdent("retail_mysql", "qimia_oltp.products", "jdbc"), "productKey")
  )
  val employeeWrapper = uhrwerkEnvironment.addTableFile(
    "retail_examples/staging/retail/employeeDim_1.0.yml",
    simpleHashLoad(SourceIdent("retail_mysql", "qimia_oltp.employees", "jdbc"), "employeeKey")
  )
  val storeWrapper = uhrwerkEnvironment.addTableFile(
    "retail_examples/staging/retail/storeDim_1.0.yml",
    simpleHashLoad(SourceIdent("retail_mysql", "qimia_oltp.stores", "jdbc"), "storeKey")
  )

  val prodResult = prodWrapper.get.runTasksAndWait()
  val employeeResult = employeeWrapper.get.runTasksAndWait()
  val storeResult = storeWrapper.get.runTasksAndWait()

  println(s"Product Dimension processed: ${prodResult}")
  println(s"Employee Dimension processed: ${employeeResult}")
  println(s"Store Dimension processed: ${storeResult}")

}
```
We first build up the Uhrwerk Environment and give it a Frame Manager. 
Then, we use our yaml file to register the connections. 
We then register the tables and subsequently create a table wrapper for each one of them. 
To do so, we call the `SimpleHashLoad()` function, that will return a function which builds a new column with the hash 
of all other columns. 
After we register the tables, we go ahead and execute the DAG.   

The Singleton to compute the facts looks mostly similar, but the transformation functions differ. 
The sales fact only gets loaded to the staging area, without any hashing. 
The second transformation gets a bunch of task inputs, one for each of the dependencies in the yaml. 
It then joins the dependencies and the fact together to include the foreign surrogate key in the fact table.
```scala 
package io.qimia.uhrwerk.example.retail_examples

import java.time.LocalDateTime

import io.qimia.uhrwerk.engine.Environment.{SourceIdent, TableIdent}
import io.qimia.uhrwerk.engine.{Environment, TaskInput, TaskOutput}
import io.qimia.uhrwerk.framemanager.SparkFrameManager
import org.apache.log4j.{Level, Logger}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, count, sum}

object LoadFacts extends App {
  val numberOfCores = Runtime.getRuntime.availableProcessors
  val sparkSess = SparkSession.builder()
    .appName("loadDims")
    .master(s"local[${numberOfCores - 1}]")
    .config("driver-memory", "4g")
    .getOrCreate()

  Logger.getLogger("org").setLevel(Level.WARN)

  def simpleLoad(ident: SourceIdent): (TaskInput => TaskOutput) = {
    def udf(in: TaskInput): TaskOutput = {
      in.loadedInputFrames.get(ident) match {
        case Some(x) => TaskOutput(x)
        case None => throw new Exception(s"Table ${ident.toString} not found!")
      }
    }

    udf
  }

  def computeFactTable(in: TaskInput): TaskOutput = {
    val facts = in.loadedInputFrames.get(TableIdent("staging", "retail", "salesFacts", "1.0")) match {
      case Some(x) => x
      case None => throw new Exception(s"Table salesFact not found!")
    }
    val employeeDim = in.loadedInputFrames.get(TableIdent("staging", "retail", "employeeDim", "1.0")) match {
      case Some(x) => x
      case None => throw new Exception(s"Table employeeDim not found!")
    }
    val storeDim = in.loadedInputFrames.get(TableIdent("staging", "retail", "storeDim", "1.0")) match {
      case Some(x) => x
      case None => throw new Exception(s"Table storeDim not found!")
    }
    val storeEmployees = in.loadedInputFrames.get(SourceIdent("retail_mysql", "qimia_oltp.stores_employees", "jdbc")) match {
      case Some(x) => x
      case None => throw new Exception(s"Table storeEmployees not found")
    }
    val productDim = in.loadedInputFrames.get(TableIdent("staging", "retail", "productDim", "1.0")) match {
      case Some(x) => x
      case None => throw new Exception(s"Table productDim not found!")
    }

    val pFacts = facts.as("f").join(productDim.as("p"), col("f.product_id") === col("p.product_id"))
      .select("f.product_id", "f.quantity", "f.sales_id", "f.cashier", "f.store", "f.selling_date", "f.year",
        "f.month", "f.day", "p.productKey")

    val sFacts = pFacts.as("p").join(storeDim.as("s"), col("p.store") === col("s.store_id"))
      .select("p.product_id", "p.quantity", "p.sales_id", "p.cashier", "p.store", "p.selling_date", "p.year",
        "p.month", "p.day", "p.productKey", "s.storeKey")

    val eFacts = sFacts.as("s").join(employeeDim.as("e"), col("s.cashier") === col("e.employee_id"))
      .select("s.product_id", "s.quantity", "s.sales_id", "s.store", "s.selling_date", "s.year",
        "s.month", "s.day", "s.productKey", "s.storeKey", "e.employeeKey")

    TaskOutput(eFacts)
  }

  def computeThreeDays(in: TaskInput): TaskOutput = {
    val salesFacts = in.loadedInputFrames.get(TableIdent("dwh", "retail", "salesFact", "1.0")) match {
      case Some(x) => x
      case None => throw new Exception("Table salesFact not found!")
    }

    TaskOutput(salesFacts.drop("employeeKey", "store", "year", "month", "day")
      .groupBy("selling_date", "storeKey", "productKey")
      .agg(count("sales_id"), sum("quantity")))
  }

  def computeFactWindow(in: TaskInput): TaskOutput = {
    val salesFacts = in.loadedInputFrames.get(TableIdent("dwh", "retail", "salesFact", "1.0")) match {
      case Some(x) => x
      case None => throw new Exception("Table salesFact not found!")
    }
    TaskOutput(salesFacts.drop("employeeKey", "store", "year", "month", "day")
      .groupBy("selling_date", "storeKey", "productKey")
      .agg(count("sales_id"), sum("quantity")))
  }

  val frameManager = new SparkFrameManager(sparkSess)

  val uhrwerkEnvironment = Environment.build("testing-env-config.yml", frameManager)
  uhrwerkEnvironment.addConnectionFile("testing-connection-config.yml")

  val salesWrapper = uhrwerkEnvironment.addTableFile("retail_examples/staging/retail/salesFact_1.0.yml",
    simpleLoad(SourceIdent("retail_mysql", "qimia_oltp.sales_items", "jdbc")))
  val salesFactWrapper = uhrwerkEnvironment.addTableFile("retail_examples/dwh/retail/salesFact_1.0.yml", computeFactTable)
  val salesFactDailyWrapper = uhrwerkEnvironment.addTableFile("retail_examples/dwh/retail/salesFactsDaily_1.0.yml", computeThreeDays)

  val runTimes = Array(
    LocalDateTime.of(2020, 6, 1, 0, 0),
    LocalDateTime.of(2020, 6, 2, 0, 0),
    LocalDateTime.of(2020, 6, 3, 0, 0),
  )

  val salesResult = salesWrapper.get.runTasksAndWait(runTimes)
  val salesFactResult = salesFactWrapper.get.runTasksAndWait(runTimes)
  val salesFactDailyResult = salesFactDailyWrapper.get.runTasksAndWait(runTimes)

  println(s"Sales Fact processed: ${salesResult}")
  println(s"Sales Fact processed to dwh: ${salesFactResult}")
  println(s"Sales Fact Daily processed to dwh: ${salesFactDailyResult}")
}
```

While the sales are being computed, the dimensions can also be loaded to the dwh area.
```scala
package io.qimia.uhrwerk.example.retail_examples

import io.qimia.uhrwerk.engine.{Environment, TaskInput, TaskOutput}
import io.qimia.uhrwerk.framemanager.SparkFrameManager
import org.apache.log4j.{Level, Logger}
import org.apache.spark.sql.SparkSession

object DWHDims extends App {
  val sparkSess = SparkSession
    .builder()
    .appName("DWHDims")
    .master("local[*]")
    .config("driver-memory", "6g")
    .getOrCreate()

  Logger.getLogger("org").setLevel(Level.WARN)

  def dwh(input: TaskInput): TaskOutput = {
    TaskOutput(input.loadedInputFrames.head._2)
  }

  val frameManager = new SparkFrameManager(sparkSess)

  val uhrwerkEnvironment = Environment.build("testing-env-config.yml", frameManager)
  uhrwerkEnvironment.addConnectionFile("testing-connection-config.yml")

  val prodWrapper = uhrwerkEnvironment.addTableFile(
    "retail_examples/dwh/retail/productDim_1.0.yml",
    dwh
  )
  val employeeWrapper = uhrwerkEnvironment.addTableFile(
    "retail_examples/dwh/retail/employeeDim_1.0.yml",
    dwh
  )
  val storeWrapper = uhrwerkEnvironment.addTableFile(
    "retail_examples/dwh/retail/storeDim_1.0.yml",
    dwh
  )

  val prodResult = prodWrapper.get.runTasksAndWait()
  val employeeResult = employeeWrapper.get.runTasksAndWait()
  val storeResult = storeWrapper.get.runTasksAndWait()

  println(s"Product Dimension processed: ${prodResult}")
  println(s"Employee Dimension processed: ${employeeResult}")
  println(s"Store Dimension processed: ${storeResult}")

}

```

