# Copyright 2026 Nokia  
# Licensed under the BSD 3-Clause License.  
# SPDX-License-Identifier: BSD-3-Clause  
  
'''  
@author: Joerg.Abendroth  
'''

# Telemetry Aggregator - Description

The Telemetry Aggregator is the entry point of the Secure Information Event Acquisition (SIEA) pipeline. It fetches the security indicators from the kafka topic, notifies the Telemetry-26-distributor. Purpose 
of the aggregator is to aggregate the security indicators, such as duplicate or high frequency events, and to reduce the number of events sent to the Telemetry-26-distributor.
Additionally, the aggregator can also flag the indicators with a piority level, which helps the Telemetry-26-distributor to forward them timely in high-load situations. 

New sensors can be added to the pipeline by adding a new Kafka topic and configuring the aggregator to consume from it. The aggregator will then process the events from the 
new sensor. If that indicator is to be sent to a different consumer additional siea instances can be added to the pipeline.


# Full Secure Information Event Acquisition Pipeline

```text 
  [KAFKA] --> +-------------------------+ --REST--> +-------------------------+
              | Telemetry-siea-aggregator |          | Telemetry-siea-distributor |
              +-------------------------+          +-------------------------+
                                                             |
                                                          [KAFKA]
                                                             v
                                            +==================================+
                                            ||   Telemetry-siea-siea instances  ||
                                            ||   +------------------------+   ||
                                            ||   | Telemetry-siea-siea      |   ||
                                            ||   +------------------------+   ||
                                            +==================================+
                                                ^                         |
                                                |                         v
                                             [REST]                    [REST]

                         +------------+
                         |   mydb     |<---- read/write ---- Telemetry-siea-distributor
                         |  database  |<---- read/write ---- Telemetry-siea-siea
                         +------------+
```

## Requirements

- Linux and Python 3
- Access to a Kafka broker and the destination REST services

From the project root, create a virtual environment and install dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```


## Run / Usage

First edit the [configuration] 

Do the [inital setup]

The telemetry aggregator can be started as python script or as a docker container. 
The start order of the pipeline components are:
1. Telemetry-siea-siea instances
2. Telemetry-siea-distributor
3. Telemetry-siea-aggregator

Once the telemety-siea-siea and telemety-siea-distributor services are running, you can start the aggregator service by doing:
From the project root:

```bash
bash ./run_aggregator.sh
```

The script runs `Main.py` using `cfg/aggregator.cfg` and writes logs to `logs/aggregator.log`. Stop the service with `Ctrl+C`.


## Configuration

Edit `cfg/aggregator.cfg` for your environment, by replacing the sample values. In particular:
1. Set the Kafka broker (`cServers`), 
2. subscribed topics (`cTopics`), and 
3. REST endpoint URLs

###  Rest Endpoints
You can configure the REST endpoints (of the distributor), where the events are pushed to. As well as the Kafka topics, which are consumed by the aggregator. The 
cTopics is the topic the aggregator listens too. There need to be a logic within the aggregator to process the events from the topic. It can be said that this is the 
glue code that adapts the topic events to the further processing within the telemetry Secure Information Event Acquisition pipeline. 

Three special topics exist, 
    cTopics	ResetEvent
    cTopics	StartMaintenance
    cTopics	EndMaintenance
They are to halt and reset the events.

### Kafka Parameters
Finally the address of the kafka server and kafka client parameters are needed, change the name keep the default values.


## Initial setup
From the project root:

```bash
mkdir -p logs
```



## Project status

This project was developed within the TELEMETRY EU project, see https://telemetry-project.eu/ for more information. 


## License

This project is under the BSD License, see License.txt for details.
