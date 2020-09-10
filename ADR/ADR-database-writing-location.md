# Database writing location

## Status
rejected

## Context
When first using the framework, it is unexpected that when writing data to tables on a database, it creates it's own schema and ignores the schema given by the user in the url.

## Decision
We decided to not change things for now but leave an option for an extra feature later. We dictate how things look on the data-lake and thus it is consistent to also dictate how the data warehouse looks.

This consistent look is important for users which do not want to spend time on designing the data warehouse. And it also helps in educating developers.

Still, we consider this as a feature (later on) because many organizations will already have a data warehouse with data on it and it is still a confusing result.

## Consequences
We need to review this as a feature later in the development cycle of Uhrwerk.