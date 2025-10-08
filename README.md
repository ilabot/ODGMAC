# ODGMAC Scheduler

## Overview

ODGMAC is an on-demand grouping-based MAC solution designed for dense IoT deployments, such as smart homes and industrial environments with numerous low-power sensor nodes. Traditional Wi-Fi transmission modes suffer from high association overhead and severe channel contention in such scenarios. ODGMAC addresses these challenges by enabling unassociated data transmission and dynamically grouping transmission-awaiting nodes, allocating time slots on a per-group basis to improve transmission efficiency and reduce node energy consumption.

Key features and innovations:

- **Fuzzy Control-Based Transmission Demand Estimation:**  
  At the access point (AP), ODGMAC uses a fuzzy proportional-integral-derivative (PID) control algorithm to model and predict node transmission demands in real time, tailored to the characteristics of unassociated transmission.

- **Hierarchical Group-Based Time Slot Allocation:**  
  Nodes are first clustered according to their per-packet airtime requirements. Within each cluster, nodes are evenly partitioned into multiple groups, and each group is assigned a unique time slot for intra-group channel contention. The optimal number of time slots is determined by a renewal-theory–based analytical model with discrete search.

- **Real-World Validation:**  
  ODGMAC has been implemented and tested with one AP and 100 IoT nodes in a dense environment.

## Directory Structure

```
├── include/           # Header files
│   └── spdlog/
├── src/               # Source code
│   ├── scheduler.cpp  # Main entry
│   ├── fuzzyPID/      # Fuzzy PID logic
│   └── cluster/       # Clustering logic
├── CMakeLists.txt     # CMake configuration
├── README.md          # Project documentation
```

## Build Instructions

ODGMAC uses CMake for building. Make sure dependencies (`libubus`, `spdlog`, etc.) are installed.

```sh
mkdir build
cd build
cmake ..
make
```

The executable will be in the `bin/` directory.

## Usage

```sh
./bin/scheduler [options]
```

Common options:

| Option | Description | Default |
|--------|-------------|---------|
| -D INT | Set log level (0~3) | 1 |
| -T NAME | Interface name | wlan0 |
| -L DIR | Log directory | . |
| -t INT | Runtime in minutes | 0 |
| -O | Enable offset adjustment | Enabled |
| -J | Enable delay judge | Enabled |
| -p FLOAT | PID parameter p | 1.8 |
| -i FLOAT | PID parameter i | 1.2 |
| -d FLOAT | PID parameter d | 0.0 |
| -o INT | offset_adj_enableTimes | 6 |
| -j INT | delay_judge_enableTimes | 2 |
| -b INT | beacon_period_ms | 200 |
| -c INT | beacon_channelRes_ms | 80 |
| -e INT | eps (clustering) | 150 |
| -m INT | minPts (clustering) | 4 |
| -s INT | scopelimit (clustering) | 300 |
| -h | Show help |  |
| -v | Show version |  |

## Dependencies

- spdlog
- [libubus](https://openwrt.org/docs/techref/ubus)
- C++11

## Entry Point

The main logic is in [`src/scheduler.cpp`](src/scheduler.cpp).

## License

GNU Affero General Public License v3.0

---

For more details, see the source code comments or contact the developer.