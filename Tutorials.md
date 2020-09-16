# Tutorial 1: Getting Started
When starting do develop your data pipelines with Uhrwerk, there are a few core concept to understand.
This tutorial will focus on building a simple DAG that combines and transforms tables from an operational retail schema and produces a star schema for data warehousing.

## Step 1: Designing your DAG
The core of your Uhrwerk infrastructure is made up by DAGs (Directed Acyclic Graphs). 
DAGs define dependencies between the nodes which are made of tables. The dependencies will reflect on the order of execution once the DAG is setup and running.
Each table that can be found in the DAG will contain information on how it is sourced and where it is written. 
In that context, "Sources" will be used to describe data that is stored externally and not(!) computed by Uhrwerk. The term "Dependency" on the other hand describe data that is a result of computation in Uhrwerk, more specifically data that is a "Target" of another table inside of Uhrwerk. 

In our examples, we have tables about sales transactions for a clothing retailer. We will use Uhrwerk to build a classical Data Warehouse to facilitate faster reading and a user-friendly analysis of the data. Our DAG will look like the following. 

As you can see, we have the sales transactions as fact table and the products, employees and stores as dimensions. As usual when developing a Data Warehouse, the fact table is depicting a process and as such has a timestamp. This timestamp can be used to partition the data. Uhrwerk can make use of this by only loading the necessary partitions and thus reducing the load. Assuming the pipeline is supposed to run daily, we will only read the sales transactions of one day and load them to the staging area. We will also load the dimensions to that staging area, while creating a surrogate key from the hash of their columns, effectively enabling a type 2 slowly changing dimension. We then read the fact and dimension tables from the staging area and join them to insert the generated surrogate key in the fact table. The tables are then written to the "dwh" area.

## Step 2: Defining tables and connections
Once we know how our DAG should look like, we can go ahead and define the tables and the connections. Because Uhrwerk will automatically load the data for us, we need to provide it with information on where to find the data by creating connection objects. In this tutorial, we will create the configuration objects by writing yaml files, but it also possible to create the configuration objects programmatically by using their builders. 
For our case, the data is stored on a local mysql database running in docker. The yaml configuration looks like the following: 
```yaml
- name: "retail_mysql"
  jdbc:
    jdbc_url: 'jdbc:mysql://localhost:43306/'
    jdbc_driver: 'com.mysql.cj.jdbc.Driver'
    user: root
    pass: mysql
```
The table configuration will be looking very similar for all of the dimensions. They all do not have any data column that can be used for reading partitions. The following shows the product dimension as an example: 
```yaml
area: "staging"
vertical: "retail"
table: "productDim"
version: "1.0"
parallelism: 1
max_bulk_size: 1
partition:
  unit: "days"
  size: 1

sources:
  - connection_name: "retail_mysql"
    path: "qimia_oltp.products"
    format: "jdbc"
    version: "1.0"
    partition:
      unit: "days"
      size: 1
    select:
      query: "retail_examples/productDim-loader.sql"
      column: "selling_date"

targets:
  - connection_name: "retail_mysql"
    format: "jdbc"
```

The sales facts that we load into the staging area will also look similar. 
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

    