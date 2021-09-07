# Config directory format

## Status
accepted

## Context
When starting a task using `Uhrwerk-start.py` there are a lot of configurations which need to be passed on to the Uhrwerk main class. Uhrwerk is very
convention heavy, and it would be better to have a convention for loading multiple configuration files.

## Decision
We chose a new directory format, if given to the `Uhrwerk-start.py` script, it can find the right configuration files by convention.

The new convention is as follows:

A directory path is given by the user, from here on the top-level directory.

In this directory there is an `uhrwerk.yml` file with the metastore configuration, necessary for setting up Uhrwerk. Any other yml file
in the top level is considered a connections config file and will be always passed on to Uhrwerk. For the table configurations we adhere to
a sub directory pattern. They are organized in `/top-level/area/vertical/tablename/tablename_tableversion.yml` files.

### Not discussed

Current implementation passes only the selected table when running just the single table, and will load the latest table of each table found when using
the dag-execution mode (using alphabetical ordering). This could be discussed more. Furthermore, there is plenty of room for extentions of where possible spark-properties configurations
could go and query _.sql_ files.

## Consequences
`Uhrwerk-start.py` has a new option to use a folder instead of a couple of configuration file parameters. Examples should adhere to this pattern, even 
if they do not use the `Uhrwerk-start.py` script to run. Later tools should make use of this convention, when possible.

