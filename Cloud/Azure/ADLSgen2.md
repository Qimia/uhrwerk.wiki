# Azure Data Lake Storage Gen2

Like S3 the easiest way of writing to ADLS Gen2 is using the normal FS. Please note that you shouldn't use 
`wasb://` links [meant for blob storage][1], but that there is an [`abfs://` or `abfss://`][2] alternative.

Another problem similar as S3 is that any FS implementations for Hadoop 2.7 do not support ADLS Gen2. Where on
the S3 side there are still some difficult ways to get it to work in Hadoop 2.7 (and in Intellij).
For ADLS Gen2 you need a Spark install with Hadoop 3.2.

Ofcourse the easiest way to use ADLS Gen2 with spark is to use Azure's hosted Spark offerings (Databricks,
HDInsight, Synapse). See [Databricks][3] and [Azure's][1] documentation.

## Local development

The best way I've found to set up local development for Uhrwerk is to download Spark with Hadoop 3.2 and
install that. Afterwards either use `spark-submit` or `spark-shell` to run software.

Now you can make sure using `--packages org.apache.hadoop:hadoop-azure:3.2.1` that you have ADLS Gen2 support.
And using `--jars ./path/to/uhrwerk-cli-0.1.0-SNAPSHOT-jar-with-dependencies.jar` gives Uhrwerk support. Finally
you need to give access to the container using `--conf fs.azure.account.key.STORAGE_ACCOUNT_NAME.dfs.core.windows.net=STORAGE_ACCOUNT_KEY`.

Example connection name can then be:

```
- name: "data_lake_connection_name"
  file:
    path: 'abfs://container_name@storage_account_name.dfs.core.windows.net/'
```

We're actively working on improving the key management aspect (See #65)


 [1]: https://docs.microsoft.com/en-us/azure/databricks/data/data-sources/azure/azure-datalake-gen2
 [2]: https://hadoop.apache.org/docs/current/hadoop-azure/abfs.html
 [3]: https://docs.databricks.com/data/data-sources/azure/azure-datalake-gen2.html