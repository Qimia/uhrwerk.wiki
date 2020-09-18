# Config Module

The config module reads the configurations that the user provides and 
validates them on a low level.
It then hands over that information to the common model representation.
The sequence diagram below visualizes the data flow in that module.

![config](../image/config_architecture.svg)

# 1 Components
The uhrwerk-config module consist of three components:
* the reader (YamlConfigReader)
* the config representation
* the builders

However, before explaining the components, 
we give a short example on the input YAML structure

## 1.0 The Input YAMLs
The user provides .yml files to the uhrwerk, 
which contain the complete configuration of uhrwerk, 
namely:
* connections
* table
* metastore

One can also configure a complete DAG, which consists of
tables and connections.
As an example, a connection YAML could look like this:

```
- name: "mysql"
  jdbc:
    jdbc_url: 'jdbc:mysql://localhost:3306'
    jdbc_driver: 'com.mysql.jdbc.Driver'
    user: root
    pass: mysql

- name: "s3"
  s3:
    path: "s3://bucketname/somesuffix/"
    secret_id: mysecretID
    secret_key: mysecretKEY

- name: "local_filesystem"
  file:
    path: '/path/to/local/datalake'
```

## 1.1 The Reader
The YamlConfigReader class is the main component of the uhrwerk-config.
The YamlConfigReader contains the functions for reading the .yml files, that the user provides, namely:

* readConnections
* readDag
* readTable
* readEnv

All of these functions have the path to the .yml as input and 
return a common-model representations.
However, they first read the data from the config files and pass them 
into the config representation POJOs.
Then they call the getModel functions, which are:

* getModelConnection
* getModelDag
* getModelTable
* getModelMetastore

They all have their corresponding config representation POJO as an input
and they return a corresponding uhrwerk-common model representation POJO, 
by using getters and setters of config and common model POJOs.
Furthermore, these methods call the validate function on the config POJOs.\
There are two more details for the YamlConfigReader.
The first is on the getModelDag function.
As a DAG config just consists of lists of tables and connections,
the function calls multiple times the getModelConnection and getModelTable functions.
The second is on a helper function that is not shown in the graphic.
This is the *readQueryOrFileLines* method.
This method is responsible for differentiating between SELECT statements
and .sql files that the user provides in the configs for querying the data.
In case of an .sql file, it reads the statements and returns them as a String.

## 1.2 The Config Representation
The config representation consist of several POJOs,  
that are very similar to the config structure.
They contain the exact same variables that are defined in the .yml files, 
together with their getters and setters.
Furthermore, they all contain a validate function.
The validate function checks the data stored in the POJO on a low level.
It essentially checks whether all necessary fields are filled.
There is no cross-checking among the POJOs.
For example, it is validated whether a table that the user defines contains
at least one source or one dependency.
But, it is not validated whether the dependency that is defined by its 
area, vertical, table name and version already exists.
This higher level validation is done in the uhrwerk-backend, 
which is aware of what is stored in the metastore.\
The sequence diagram above shows the four main representation POJOs, 
for which the user can write configs.
However, the representation contains POJOs for every field that the YAML provides.
For example, for correctly reflecting the above shown connection.yaml,
a connection object is needed, which contains a name but also JDBC, S3 or File objects.

## 1.3 The Builders
The builders provide an alternative way of providing configurations to Uhrwerk.
There are builders for every representation object.
In the graphic above, we only mention the four main builders for 
connection, dag, table and metastore.
All builders contain the methods for setting all variables in the representation objects.
However, when the build() function is called on one of the four main builders, 
the corresponding methods from the YamlConfigReader are called, 
returning the common-model POJOs, 
whereas calling the build() for example on a JDBCBuilder returns a config object.
This config object can then be used in one of the main builders, 
returning a common-model object.
For example:
```
var s3 = new S3Builder()
        .path("s3Path")
        .secretId("secretID")
        .secretKey("secretKey")
        .build();

var connection = new ConnectionBuilder()
        .name("s3_connection")
        .s3(s3)
        .build();
```
Here, the s3 would be a config object, whereas the connection is a common-model object.