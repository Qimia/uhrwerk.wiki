This page provides a guidance on how to perform basic operations using Uhrwerk.

## 1. Loading Data 
__Preconditions__:
* Uhrwerk Backend is setup and running
* Connectivity to source and target is ensured

Data in Uhrwerk can come from two different places: 
* Sources: External and not yet registered in the Uhrwerk metastore, can be json, parquet, jdbc, orc, libsvm, csv, text, avro
* Dependencies: Internal results of other processing on Uhrwerk, already registered in Uhrwerk metastore including location information

To load data from A to B, you have to register a table in the Uhrwerk metastore using either yml files or code. The table config has to contain at least one source or dependency and at least one target. In the metastore, the table is identified by:
* area
* vertical
* table(name)
* version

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

