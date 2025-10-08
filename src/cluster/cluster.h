#ifndef _CLUSTER_H_
#define _CLUSTER_H_

#include <iostream>
#include <vector>
#include <queue>
#include <chrono>
#include <unordered_map>
#include <set>
#include <algorithm>
#include <cmath>
#include <random>

#define UNDEFINED -1
#define NOISE -2

// #define OPTICS_DEBUG_OUTPUT
// #define KMEANS_DEBUG_OUTPUT
// #define Cluster_DEBUG_OUTPUT
// #define CalK_DEBUG_OUTPUT

extern uint16_t phy_rate_index[];
extern uint16_t ACK_len;
extern uint16_t PLCP_time;
extern uint16_t SIFS_time;

struct Point
{
    int id;
    std::string macStr;
    uint16_t packetLen;
    uint16_t transRate;
    double confidence;
    std::vector<double> features;
    double coreDistance;
    double reachabilityDistance;
    bool processed;
    std::vector<int> neighbor;
    int clusterId;
    int secondClusterId;
    int tsAssigned;
    Point() : id(UNDEFINED), coreDistance(UNDEFINED), reachabilityDistance(INFINITY), processed(false), clusterId(UNDEFINED), secondClusterId(UNDEFINED), tsAssigned(UNDEFINED) {}
    Point(int id, std::vector<double> features) : id(id), features(features), coreDistance(UNDEFINED), reachabilityDistance(INFINITY), processed(false), clusterId(UNDEFINED), secondClusterId(UNDEFINED), tsAssigned(UNDEFINED) {}
    Point(int id, std::string macStr, uint16_t packetLen, uint16_t transRateIndex, double confidence) : id(id), macStr(macStr), packetLen(packetLen), transRate(phy_rate_index[transRateIndex]), confidence(confidence), coreDistance(UNDEFINED), reachabilityDistance(INFINITY), processed(false), clusterId(UNDEFINED), secondClusterId(UNDEFINED), tsAssigned(UNDEFINED)
    {
        double demondTime_us = static_cast<double>(packetLen + ACK_len) / transRate * 8 + SIFS_time + PLCP_time * 2;
        features.push_back(demondTime_us);
    }
};

struct Cluster
{
    int id;
    std::vector<Point *> sPoint;
    int nodeNums;
    double min, max, avg, sum, real;
    bool deprecated;
    int slotNums;
    double allocTime;
    Cluster() : id(UNDEFINED), nodeNums(0), min(INFINITY), max(0), avg(0), sum(0), real(0), deprecated(false), slotNums(UNDEFINED), allocTime(UNDEFINED) {}
    Cluster(int id, std::vector<Point *> sPoint) : id(id), sPoint(sPoint), nodeNums(sPoint.size()), min(INFINITY), max(0), avg(0), sum(0), real(0), deprecated(false), slotNums(UNDEFINED), allocTime(UNDEFINED) {}
};

std::unordered_map<int, Cluster> clusterCal_ODGMAC(std::vector<Point> &points, double eps, int minPts, double scopelimit, uint32_t channelRes, bool calK);
#endif //_CLUSTER_H_