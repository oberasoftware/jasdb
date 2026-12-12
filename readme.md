JasDB is a **High Performance Document Storage** database that can be used to store unstructured data. The database can be used standalone and accessed
through a Java client library or the REST interface. This database is optimized for **High Performance** with **quick prototyping** with low overhead and **reduces Developer Toil** as much as possible.

The database can be used in process of your Java application, ideal for embedded projects where a small lightweight database is needed or **quick Prototyping**.

## Features
JasDB has the following features:
* Document Storage with Flexible Query support
* API First developed, API for any DB operation
* Java client API (both for remote over REST and local via embedded mode)
* Lightweight memory and cpu profile
* High throughput on a single machine
* Full query capabilities
* BTree and Inverse index structure for quick lookups
* Full REST API for flexible remote usage
* Quick and easy installation via Docker or for Embedded just include the Maven dependency

## Documentation
For more information have a look at http://www.oberasoftware.com

Wiki for installation and API usage: https://github.com/oberasoftware/jasdb/wiki
Javadoc: http://www.oberasoftware.com/api/

## Quick Installation via Docker
We have a docker container available that allows you to very quickly get a running JasDB installation.

To run the published image locally, use `docker run --rm -p 127.0.0.1:7050:7050 renarj/jasdb:2.0`.

To build the image from this checkout, use JDK 25 and Maven 3.9 or later.

```sh
mvn -pl jasdb_assembly -am clean package
docker build --pull -t jasdb:local .
docker run --rm -p 127.0.0.1:7050:7050 -v jasdb-data:/jasdb-data jasdb:local
```

The packaged configuration enables HTTP on port 7050 with authentication disabled. The command above limits access to the local machine. The image runs as UID and GID 10001. A host bind mount at `/jasdb-data` must be writable by that identity. Stop the container with `docker stop` to allow the database to close its files.

To enable the console, add `-e CONSOLE_ENABLED=true` to the run command.

For authenticated REST, enable `<Security Enabled="true"/>` in `jasdb.xml`, mount that configuration at `/jasdb/configuration/jasdb.xml`, and configure HTTPS using Spring Boot's `server.ssl` settings. On the first startup of a secured store, set `JASDB_BOOTSTRAP_PASSWORD_FILE` to a mounted, readable secret file. JasDB uses the first line as the password for the loopback-only `admin` account. Existing stores keep their credentials. Keep passwords and TLS keys outside the build context.

## Running from Command Line
1. Install JasDB by unzipping the download from the Release page
2. Start the database using start.bat or start.sh
3. Open http://localhost:7050

For more details see here: https://github.com/oberasoftware/jasdb/wiki/Installing-and-configuring-JasDB

## Access the Console
JasDB has a simple UI Console available to explore the stored Data and Configure access controls, simply browse to 
```http://localhost:7050/console```

In order to get access to the console you need to have enabled the Console, for Security reasons it is not enabled by default. You can enable it via an Environment variable:
```CONSOLE_ENABLED=true```

See in the above section on how to use this with Docker.

### Java with Object mapping Example
In JasDB we have an object mapper available which allows you to do quick operations using your regular Java objects. All you have to do is add some annotations on top of your Java beans.

Example bean:
```java
@JasDBEntity(bagName = "TEST_BAG")
public class TestEntity {
    private String id;
    private String firstName;
    private String lastName;

    @Id
    @JasDBProperty
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }

    @JasDBProperty
    public String getFirstName() { return firstName; }
    public void setFirstName(String firstName) { this.firstName = firstName; }

    @JasDBProperty
    public String getLastName() { return lastName; }
    public void setLastName(String lastName) { this.lastName = lastName; }
}
```

The following code can be used for persisting these beans:
```java
DBSession session = new LocalDBSession(); //new RestDBSession();
EntityManager entityManager = session.getEntityManager();

TestEntity entity = new TestEntity(null, "Renze", "de Vries");

String id = entityManager.persist(entity).getInternalId();
```

The following can be used to query and retrieve the entities back from the database
```java
DBSession session = new LocalDBSession(); //new RestDBSession();
EntityManager entityManager = session.getEntityManager();
TestEntity foundEntity = entityManager.findEntity(TestEntity.class, id);

//This will find all entities
List<TestEntity> allEntities = entityManager.findEntities(TestEntity.class, QueryBuilder.createBuilder());

//Get all people named Piet
QueryBuilder query = QueryBuilder.createBuilder().field("firstName").value("Piet");
List<TestEntity> peopleNamedPiet = entityManager.findEntities(TestEntity.class, query);
```

For more details on the entity mapping, please check this page on the wiki: https://github.com/oberasoftware/jasdb-open/wiki/Object-Entity-Mapping-API

### Regular Java Client Example
Besides using the object mapper you can also use JasDB object model which allows more finer grained control over the data itself. Also the API offers more operations to create indexes and other database operations.

Example on how to insert and retrieve data:
```java
//Open DB Session
DBSession session = new LocalDBSession();
EntityBag bag = session.createOrGetBag("MyBag");

//Insert some data
SimpleEntity entity = new SimpleEntity();
entity.addProperty("title", "Title of my content");
entity.addProperty("text", "Some big piece of text content");
bag.addEntity(entity);

//Retrieve entity by Id
SimpleEntity e = bag.getEntity("056f8058-e1f7-4f8e-a2f8-332e62c15961");

//Query the DB
QueryExecutor executor = bag.find(QueryBuilder.createBuilder().field("field").value(queryKey));
QueryResult result = executor.execute();
for(SimpleEntity entity : result) {
   //access the properties if desired
   entity.getProperty("field1");
}
```

## Jasdb 1.x to 2.0 Upgrade
As of JasDB 2.0 we no longer support Android as a platform. JasDB is now runnable either embedded
or via a Docker container.

## Further Documentation

For more information:
* WIKI: https://github.com/oberasoftware/jasdb-open/wiki/Java-Client-API
* JavaDoc API: http://oberasoftware.github.io/jasdb/apidocs/

## For Developers: Build the latest Dev Branch
Build, run the Maven reactor tests, and generate the combined Java coverage report with JDK 25.

```sh
mvn -Pcoverage clean install
```

Open `testing/jasdb-coverage/target/site/jacoco-aggregate/index.html` for line and branch coverage, including code exercised by integration tests. Jenkins checks the aggregate report for zero missed production lines and branches and runs the remaining checks even when coverage falls short. To scan the installed reactor dependencies against published advisories, use the following command.

```sh
mvn org.owasp:dependency-check-maven:13.0.0:aggregate -DfailBuildOnCVSS=7
```

The HTML scan report is written under `target/`. For console development, run `npm ci` and `npm test` from `jasdb_console` with Node.js 22 or later. Run `npm run watch` there to copy resource changes into `target/classes`.

## Write durability

Writes use buffered persistence by default, restoring the behavior before the synchronous
journaling change. Explicit bag flush and clean shutdown persist records and indexes;
a process or machine crash can lose recent writes or require index recovery. Buffered
mode does not promise atomic crash recovery of individual mutations.

Set the JVM startup option `-Djasdb.syncWrites=true` to force write-ahead journals before
acknowledging each mutation. This costs synchronous disk I/O on every write. Record and
index pages are flushed at checkpoints rather than after each document. Existing journals
are recovered on open in either mode, so switching modes does not ignore pending recovery.
Keep this setting fixed for the lifetime of the database process.


## License
This software adheres to the MIT X11 license:
Copyright (c) 2014 Obera Software

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the “Software”), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED “AS IS”, WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

There is an additional requirement to the above MIT X11 License:
Redistribution of this software in source or binary forms shall be free of all charges or fees to the recipient of this software.
