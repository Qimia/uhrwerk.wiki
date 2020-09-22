# Uhrwerk concepts
Uhrwerk is a frame work for continues pipeline execution.
It helps setting up and running pipelines efficiently on a regular temporal basis like hourly or daily.
But how das that exactly look like?
This and other core concept questions will be answered in the following.

## The Uhrwerk Principle
The Uhrwerk principle is visualized in the graph below.
The main idea is that you have several data sources,
from which you want to process data to certain targets.
The targets can be a data warehouse or a cloud storage or even local files,
more general a data lake, that the user provides.
Each target in Uhrwerk is represented by a **table**.
These tables are the nodes inside the DAG that describes your whole pipeline.


- sources
- nodes in DAG are tables
- tables have dependencies or sources
- target -> must not be the final target
- can have different areas
- each area can have different data storage systems


All data flows that are needed to process the data can contain many substeps,
like staging, processing, loading, dumping


![Uhrwerk concept](image/UhrwerkPrinciple.svg)


The transform types

![Uhrwerk_transform](image/transformType.svg)
