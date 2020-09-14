Documentation-goal: We must have a complete documentation for this project. We want the 4 types of documentation mentioned [here](https://documentation.divio.com/), and it needs to be kept up to date. In our case that means:

- Tutorial explaining how to use the framework step-by-step
- How-To guides for quick reference how to use a particular feature (or common combined feature cases)
- Architecture documentation how the different components interact and what happens where.
- JavaDoc and ScalaDoc which what each piece of code doess

# Architecture
The *Uhrwerk-common* module contains all classes used for representing our data-model (`io.qimia.uhrwerk.common.model`) and interfaces between other modules (`io.qimia.uhrwerk.common.metastore` & `io.qimia.uhrwerk.common.framemanager`) with their own classes.

From a top-down look, *uhrwerk-engine* runs the whole process. The user also needs to create a *Frame-Manager* which is passed to the engine.
1.  The engine calls *uhrwerk-config* for reading a configuration or the user can use it to build a configuration-object
2.  The engine creates a connection to the backend and creates the backend-object which adheres to the metastore interface specification in common
3.  When loading connections or tables, it first uses the backend for storing that information (and will complain when storing fails or a config is set wrong).
4. For a table, the user must always give some code. Then it will return a TableWrapper class which can be executed by a user or by some kind of orchestration
5. Whenever a TableWrapper runs, it firsts need to use the backend to check for data availability. This is called `processPartitions`. If dependencies are met, it pulls in data using the Frame-Manager, runs the user's code, then stores the data using the Frame-Manager