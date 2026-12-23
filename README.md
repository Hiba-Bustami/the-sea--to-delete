# The Sea Within

A fashion store where a dress and a room react to live data.

The project invents what happens in a store (people look at garments, rooms get crowded, a wearer's
heart beats faster), analyses these events within seconds, and shows the result on a dashboard with a
glowing dress and a living room.

Course project for Big Data Analytics (489124), An-Najah National University, Winter 2026/2027.

1. [Start it](#1-start-it)
2. [What to do after it has started](#2-what-to-do-after-it-has-started)
3. [If something does not work](#3-if-something-does-not-work)
4. [How it works](#4-how-it-works)
5. [Which file does what](#5-which-file-does-what)
6. [Useful commands](#6-useful-commands)
7. [Tests and measurements](#7-tests-and-measurements)

---

## 1. Start it

The steps are the same on Windows, Mac and Linux.

**Step 1. Install [Docker Desktop](https://www.docker.com/products/docker-desktop/) and open it.** Wait until it says that the engine is
running. You need nothing else: no Python, Java, Kafka or MongoDB. Docker needs about 6 GB of memory.

**Step 2. Get the project.** Either

* with Git: `git clone https://github.com/Hiba-Bustami/the-sea-within.git`
* or on the GitHub page: **Code**, **Download ZIP**, then unpack it.

**Step 3. Open a terminal in the project folder**, the folder that contains `docker-compose.yml`.
On Windows, open the folder in the Explorer, click the address bar, type `powershell` and press Enter.

**Step 4. Start everything:**

```
docker compose up --build
```

The first time takes 5 to 15 minutes, because Docker downloads and builds everything. Later starts take
about a minute. **Leave this window open.** The project runs as long as the command runs.

**Step 5. Wait for this line** among the many others:

```
web-1  | THE DASHBOARD IS READY. Open http://localhost:8090
```

**Step 6. Open <http://localhost:8090> in the browser.** The page may say "Spark is starting" for up to a
minute. Then the charts fill.

---

## 2. What to do after it has started

**First check that all parts run.** Open a *second* terminal in the same folder and type:

```
docker compose ps -a
```

| Service | Should say | What it is |
|---|---|---|
| `kafka` | Up (healthy) | keeps the messages |
| `mongo` | Up (healthy) | the database |
| `setup` | **Exited (0)** | prepared everything and stopped. This is correct |
| `producer` | Up | sends events |
| `spark` | Up | analyses events |
| `web` | Up (healthy) | the dashboard |

**Then try the dashboard, from top to bottom:**

1. **Look at the top right.** "Events sent" should show about 1,000 per second.
2. **Make the dress react.** Press **Raise this wearer's activation**. After 10 to 20 seconds the dress goes from
   blue to bright purple. After a minute it calms down.
3. **Make the room react.** Choose a zone under "Living interior" and press **Fill this zone with people**. The art on
   the wall changes, and later the ventilation.
4. **Break the algorithm.** Move **Accepted sketch error** to the far left (0.05) and wait about a minute. Wrong
   garments enter the top ten, and "How accurate is the sketch?" shows the error. Move it back to 0.001.
5. **Ask the history.** Scroll down and press **Run on the last hour**. Spark SQL fills the tables below, for example
   garments that are tried on but not bought.

**Look behind the dashboard:**

```
docker compose exec producer python consumer.py --topic fashion_events --show 3
```
shows three messages inside Kafka.

```
docker compose exec mongo mongosh sea_within --quiet --eval "db.fashion_trends.find().sort({_id:-1}).limit(1)"
```
shows the newest result in MongoDB. Spark's own status page is at <http://localhost:4040>.

**Stop:** press `Ctrl+C` in the first terminal. Start again with `docker compose up`.

---

## 3. If something does not work

| You see | Reason | What to do |
|---|---|---|
| "Not found" or an unknown page | Another program on your computer answers at this address | Use port **8090**, not 8080. If 8090 is taken too, see below |
| "This site can't be reached" | The dashboard is not running yet | Wait for "THE DASHBOARD IS READY". Check `docker compose ps -a`, then `docker compose logs web` |
| The terminal stops at `Attaching to kafka-1, mongo-1, ...`, and `docker compose ps -a` says **Created** for every part | Docker made the containers but did not start them. Docker Desktop is probably stuck | See "Docker is stuck" below |
| `port is already allocated`, `ports are not available` | Another program uses the port | Close it, or choose another port, see below |
| `no configuration file provided` | The terminal is in the wrong folder | Go to the folder that contains `docker-compose.yml` |
| `Cannot connect to the Docker daemon`, `dockerDesktopLinuxEngine` | Docker Desktop is not open | Open it and wait until the engine runs |
| `spark` says Exited (137) | Not enough memory | Close other programs. In Docker Desktop, Settings, Resources, give Docker 6 GB or more |
| "Spark is starting" for more than 3 minutes | Spark stopped or is very slow | `docker compose logs spark --tail 50` |
| Charts look wrong after many restarts | Old data | `docker compose down -v`, then start again. This deletes all stored data |

**Docker is stuck** (every part stays "Created" for more than two minutes):

1. Press `Ctrl+C` in the terminal.
2. Quit Docker Desktop completely: right-click the whale icon near the clock (on a Mac, at the top of the screen)
   and choose **Quit Docker Desktop**.
3. On Windows only: type `wsl --shutdown` in PowerShell. This also stops other Linux windows, so save your work there first.
4. Open Docker Desktop again and wait until the engine runs.
5. In the project folder: `docker compose down`, then `docker compose up -d`. It does not build everything again.
6. After one minute, `docker compose ps -a` should show the table from [section 2](#2-what-to-do-after-it-has-started).

If it is still stuck, restart the computer and repeat step 5.

**Another port for the dashboard**, here 8095:

| Windows PowerShell | Mac or Linux |
|---|---|
| `$env:WEB_PORT=8095; docker compose up --build` | `WEB_PORT=8095 docker compose up --build` |

Then open <http://localhost:8095>.

---

## 4. How it works

![Architecture](docs/architecture.png)

**Follow one event.** Someone touches a purple dress in the gallery:

| Step | What happens | Where |
|---|---|---|
| 1 | The simulator invents the event. The producer sends it to Kafka as a small JSON text | `producer/` |
| 2 | Kafka keeps it in the topic `fashion_events`, in the partition that belongs to this garment | container `kafka` |
| 3 | Spark reads it within about 3 seconds, adds it to the current one-minute window and updates the ranking | `spark/`, `StreamingApp.scala` |
| 4 | Spark writes the event and the new ranking to MongoDB | container `mongo` |
| 5 | Later, Spark SQL uses the stored event to answer longer questions | `spark/`, `BatchAnalytics.scala` |
| 6 | The dashboard reads the ranking from MongoDB and draws it | `web/` |

Signals of rooms and wearables take the same way. For them Spark also decides what the room and the dress
should do. These decisions are called *design commands*.

**And back.** A slider or button writes to the collection `control` in MongoDB. The producer and Spark
read it and change their behaviour. The browser never talks to Kafka or Spark directly.

**Words used in the code**

| Word | Meaning |
|---|---|
| Topic, partition | A named list of messages in Kafka, split into parts that can be read at the same time |
| Producer, consumer | A program that writes to Kafka, a program that reads from it. Here Spark is the main consumer |
| Window, slide | "60 s window, 20 s slide": count the last 60 seconds, and start a new count every 20 seconds |
| Watermark | How long Spark waits for late events (20 s) |
| Count-Min Sketch | A small table that estimates how often each garment occurs, without one counter per garment |
| ε (epsilon) | The error we accept in that estimate. Smaller means more exact and more memory |
| Collection, document | MongoDB's words for table and row |
| Checkpoint | Spark's note of how far it has read, so that it can continue after a crash |

---

## 5. Which file does what

```
the-sea-within/
├── docker-compose.yml            starts all containers, explained line by line
│
├── producer/                     STEPS 0 and 1, Python: create and send data
│   ├── catalog.py                the store: zones, colours, styles, garments, wearers
│   ├── simulator.py              invents the events
│   ├── producer.py               sends events to Kafka, live or from files
│   ├── generate_data.py          writes fake data files, 50,000 records or more
│   ├── consumer.py               shows what is inside Kafka
│   └── setup_store.py            runs once: topics, indexes, garment catalogue
│
├── spark/                        STEPS 3 and 5, Scala: analyse data
│   ├── build.sbt                 versions of Spark and the connectors
│   └── src/
│       ├── main/scala/seawithin/
│       │   ├── StreamingApp.scala      START HERE: all live queries, Kafka to MongoDB
│       │   ├── TrendAggregator.scala   Count-Min Sketch and top ten
│       │   ├── SketchParams.scala      size of the sketch from the accepted error
│       │   ├── DesignRules.scala       which light, which colour, which mood
│       │   ├── BatchAnalytics.scala    Spark SQL questions about the history
│       │   ├── Mongo.scala             reading and writing MongoDB
│       │   ├── Model.scala             shapes of the data
│       │   └── SketchBenchmark.scala   measurements for the paper
│       └── test/                       unit tests
│
├── web/                          STEP 6: the dashboard
│   ├── app.py                    reads MongoDB, receives slider changes
│   ├── templates/index.html      the page
│   └── static/                   app.js: charts, scenes.js: dress and room, style.css: look
│
├── docs/
│   ├── STORAGE.md                event shapes, every MongoDB collection and why it looks that way
│   ├── DEMO.md                   video script, plan for the live session, likely questions
│   └── CHECKLIST.md              every requirement and where it is fulfilled, future work
├── benchmarks/                   scripts and results behind the numbers in the paper
├── paper/                        the demo paper (main.pdf and LaTeX)
└── proposal/                     the one-page proposal
```

**Reading order:** `docker-compose.yml`, `simulator.py`, `producer.py`, `StreamingApp.scala`,
`TrendAggregator.scala`, `DesignRules.scala`, `BatchAnalytics.scala`, `app.py`. Each file says at its
top which step it is, what comes in, what goes out and what comes next.

---

## 6. Useful commands

Type them in a second terminal while the project runs.

**Create fake data.** The files appear in the folder `data`.

```
docker compose exec producer python generate_data.py --out /data
docker compose exec producer python generate_data.py --out /data --records 200000
```

The first line makes 60,000 records, the second 200,000. All data is synthetic. `simulator.py` lists the
patterns that were put in on purpose.

**Send these files instead of live events:**

```
docker compose stop producer
docker compose run --rm producer python producer.py --replay /data --speed 10
docker compose start producer
```

The second line takes about a minute. Without `--speed 10` the files play at their real speed, 10 minutes.

| Task | Command |
|---|---|
| Is everything running? | `docker compose ps -a` |
| Messages of one part | `docker compose logs web --tail 50` (or `spark`, `producer`, `setup`) |
| Count messages per partition, every second | `docker compose exec producer python consumer.py` |
| Run in the background | `docker compose up --build -d` |
| Stop, keep the data | `docker compose down` |
| Stop and delete all data | `docker compose down -v` |

---

## 7. Tests and measurements

The unit tests run every time Docker builds the Spark container. If one fails, the build stops.

| Script in `benchmarks/` | What it shows |
|---|---|
| `run_sketch.sh` | Count-Min Sketch and HyperLogLog++ against exact counting: error, memory, time |
| `load_test.py` | time from event to database at 1,000, 4,000 and 8,000 events per second |
| `crash_test.py` | kills Spark and checks that no event is missing |
| `make_figures.py` | figure and tables of the paper |

These scripts run on your computer, not in a container. They need Python and
`pip install -r producer/requirements.txt matplotlib`, and `run_sketch.sh` needs Git Bash on Windows.

Results with 4 virtual cores: the sketch uses 106 KB instead of 8.5 MB, with 0.68 % error on the top ten
garments. At 8,000 events per second, half of the events are in the database within 2.9 seconds.

## AI assistance

Code, documentation and the paper draft were written with the help of Claude (Anthropic).
