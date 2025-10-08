#include <unistd.h>
#include <stdio.h>
#include <getopt.h>
#include <sys/time.h>
#include <iostream>
#include <sstream>
#include <iomanip>
#include <string>
#include <chrono>
#include <thread>
#include <cstdlib>
#include <fstream>
#include <algorithm>
#include <unordered_map>
#include <unordered_set>
#include <pthread.h>
#include "spdlog/spdlog.h"
#include "spdlog/sinks/stdout_color_sinks.h"
#include "spdlog/sinks/basic_file_sink.h"
#include "fuzzyPID.h"
#include "cluster.h"
extern "C"
{
#include <libubus.h>
#include <libubox/blobmsg_json.h>
#include <libubox/uloop.h>
#include <libubox/utils.h>
#include <libubox/ustream.h>
}

static uint32_t hostapd_id, iw_id;
static struct ubus_context *ctx;
static struct ubus_subscriber hostapd_event;
static struct uloop_timeout beacon_timeout, runtime_timeout, beacon_last_timeout;
static struct lws *wsi;
static struct lws_context *context;
static pthread_t ws_thread;
std::string INTERFACE_NAME = "wlan0";
std::string WISL_METHOD_NAME = "send_action";
std::string IW_NAME = "iwinfo";
std::string IW_METHOD_NAME = "assoclist";
std::string logDir = ".";
std::shared_ptr<spdlog::logger> main_logger, ubus_logger, pid_logger, cluster_logger;
int32_t beacon_period_ms = 200;							// >120
uint32_t beacon_channelRes_ms = beacon_period_ms - 120; // arg1:120(50+50+20)
bool offset_adj_func = true;
uint8_t offset_adj_enableTimes = 6;
bool delay_judge_func = true;
uint8_t delay_judge_enableTimes = 2;
uint8_t convergence_judgeTimes = 2;
uint8_t output_debugMode = 1;
struct fuzzy *com_fuzzy;
int eps = 150; // us
int minPts = 4;
int scopelimit = 300; // us
int currentRound = -1;
int runtime_min = 0;
bool run_over = false;
const float version = 2.0;
const char *HELP =
	"Usage: scheduler [OPTION]...\n"
	"Scheduler for IoT Wi-Fi.\n\n"
	"Options:\n"
	"  -D INT         specify output debug log level (0~3 1)\n"
	"  -T NAME        specify interface name (wlan0)\n"
	"  -L DIR         specify log directory (.)\n"
	"  -t INT         specify runtime_min (0)\n"
	"  -O             enable offset adjust function (Enabled)\n"
	"  -J             enable delay judge function (Enabled)\n"
	"  -p FLOAT       set parameter p (1.8)\n"
	"  -i FLOAT       set parameter i (1.2)\n"
	"  -d FLOAT       set parameter d (0.0)\n"
	"  -o INT         set parameter offset_adj_enableTimes (6)\n"
	"  -j INT         set parameter delay_judge_enableTimes (2)\n"
	"  -b INT         set parameter beacon_period_ms (>150 200 ms)\n"
	"  -c INT         set parameter beacon_channelRes_ms (10~(beacon_period_ms-120) 80 ms)\n"
	"  -e INT         set parameter eps (150 us)\n"
	"  -m INT         set parameter minPts (4)\n"
	"  -s INT         set parameter scopelimit (300 us)\n"
	"  -h             print help info\n"
	"  -v             print version\n";

struct iotNode
{
	int16_t id;
	uint16_t packetLen;
	uint16_t transRateIndex; // 11b：0-3
	float coarse_demond;
	int32_t estiPeriod;
	int32_t last_estiPeriod;
	int32_t branch_estiPeriod;
	int32_t packetReceived;
	int32_t wasteSlots;
	int8_t e;
	int8_t last_e;
	int8_t last_E;
	uint8_t e0_times;
	uint8_t e1_times;
	uint8_t en1_times;
	int16_t offset;
	int16_t offset_max;
	int16_t offset_min;
	int16_t last_final_offset;
	float branch_pidCache;
	bool adjust_offset_flag;
	bool judge_delay_flag;
	bool main_sche_flag;
	bool branch_sche_flag;
	struct timeval last_RecvTime;
	struct timeval branch_scheTime;
	struct PID *pid;
	uint8_t state;
	float confidence;
};

struct commonNode
{
	int16_t id;
	int16_t signal;
	int16_t avg_signal;
	int16_t noise;
	int16_t snr;
	uint32_t inactive_ms;
	uint32_t connectedTime_s;
	uint32_t rx_dropMisc;
	uint32_t rx_packets;
	uint64_t rx_bytes;
	uint32_t rx_rate;
	float channelUse;
	float delta_channelUse;
};

float fuzzy_pid_params[pid_params_count] = {1.8f, 1.2f, 0.0f, 120, 0, 0, 0, 0};
float delta_K = 0.8;
float delta_E = 1.0;

std::unordered_map<std::string, int> macMap =
	{{"f37c", 0}, {"efb8", 1}, {"c328", 2}, {"5128", 3}, {"c348", 4}, {"c354", 5}, {"c684", 6}, {"c314", 7}, {"c668", 8}, {"f4c4", 9}, {"50fc", 10}, {"c3d4", 11}, {"f530", 12}, {"c604", 13}, {"f41c", 14}, {"c18c", 15}, {"f268", 16}, {"efe0", 17}, {"c690", 18}, {"f29c", 19}, {"f43c", 20}, {"f2f0", 21}, {"f13c", 22}, {"c660", 23}, {"50f4", 24}, {"50c0", 25}, {"c36c", 26}, {"f52c", 27}, {"f1c4", 28}, {"c4dc", 29}, {"c4f0", 30}, {"5498", 31}, {"c6c0", 32}, {"c2e8", 33}, {"f2f4", 34}, {"546c", 35}, {"c6bc", 36}, {"f290", 37}, {"c67c", 38}, {"ecf0", 39}, {"510c", 40}, {"c2b4", 41}, {"f220", 42}, {"c540", 43}, {"c2d0", 44}, {"c6b0", 45}, {"f160", 46}, {"c2f8", 47}, {"f1b0", 48}, {"c310", 49}, {"c6d0", 50}, {"f26c", 51}, {"5480", 52}, {"f2c4", 53}, {"c358", 54}, {"f514", 55}, {"54cc", 56}, {"f338", 57}, {"f4dc", 58}, {"c6cc", 59}, {"5f2c", 60}, {"5ecc", 61}, {"5ebc", 62}, {"5ea4", 63}, {"5e5c", 64}, {"5eb0", 65}, {"5f34", 66}, {"5e88", 67}, {"5ef4", 68}, {"5ec0", 69}, {"5e50", 70}, {"5f4c", 71}, {"5e8c", 72}, {"5e90", 73}, {"5e6c", 74}, {"5ed8", 75}, {"5f1c", 76}, {"5f3c", 77}, {"5f28", 78}, {"5ed4", 79}, {"5ea0", 80}, {"5ee4", 81}, {"5eac", 82}, {"5e68", 83}, {"5efc", 84}, {"5e94", 85}, {"5ed0", 86}, {"5f14", 87}, {"5f18", 88}, {"5ef0", 89}, {"5e54", 90}, {"5ea8", 91}, {"5e7c", 92}, {"5f10", 93}, {"5e80", 94}, {"5f30", 95}, {"5ef8", 96}, {"5edc", 97}, {"5f48", 98}, {"5ee0", 99}, {"2888", 100}, {"2a5c", 101}, {"2a4c", 102}, {"2a58", 103}, {"2674", 104}, {"27fc", 105}, {"2814", 106}, {"27c8", 107}, {"288c", 108}, {"29f8", 109}};
std::unordered_map<std::string, struct iotNode *> iotDeviceMap;
std::unordered_set<std::string> allocDeviceSet;
struct PairHash
{
	template <typename T1, typename T2, typename T3>
	std::size_t operator()(const std::pair<T1, std::pair<T2, T3>> &p) const
	{
		return std::hash<T1>{}(p.first);
	}
};
std::unordered_set<std::pair<std::string, std::pair<uint16_t, uint16_t>>, PairHash> newDeviceSet;

enum
{
	ACTION_ELEMENTS,
	__ACTION_MAX
};

static const struct blobmsg_policy action_send_policy[__ACTION_MAX] = {
	[ACTION_ELEMENTS] = {"elements", BLOBMSG_TYPE_STRING},
};

enum
{
	ADDR,
	LEN,
	TIMESTAMP,
	MAC_TYPE,
	TRANS_RATE,
	MORE_FLAG,
	__NODE_MAX
};

static const struct blobmsg_policy node_info_policy[__NODE_MAX] = {
	[ADDR] = {"addr", BLOBMSG_TYPE_STRING},
	[LEN] = {"len", BLOBMSG_TYPE_INT16},
	[TIMESTAMP] = {"timestamp", BLOBMSG_TYPE_STRING},
	[MAC_TYPE] = {"macType", BLOBMSG_TYPE_INT16},
	[TRANS_RATE] = {"transRate", BLOBMSG_TYPE_INT16},
	[MORE_FLAG] = {"moreFlag", BLOBMSG_TYPE_BOOL},
};

static struct ubus_object_type bss_object_type = {
	.name = "scheduler_bss",
	.id = 0,
	.methods = bss_methods,
	.n_methods = (sizeof(bss_methods) / sizeof((bss_methods)[0])),
};

static struct ubus_object bss_object = {
	.name = "scheduler",
	.type = &bss_object_type,
	.methods = bss_methods,
	.n_methods = ARRAY_SIZE(bss_methods),
};

int16_t get_device_index(const std::string mac)
{
	if (macMap.count(mac))
	{
		return macMap[mac];
	}
	else
	{
		return -1;
	}
}

void printNowTime()
{
	struct timeval currentTime;
	gettimeofday(&currentTime, NULL);
	std::cout << currentTime.tv_sec << "." << std::setfill('0') << std::setw(6) << currentTime.tv_usec << std::endl;
}

struct timeval calCurBeaconTime()
{
	struct timeval currentTime, curBeaconTime;
	gettimeofday(&currentTime, NULL);

	int64_t curTimestamp = currentTime.tv_sec * 1000 + currentTime.tv_usec / 1000;
	int64_t beaconTimestamp = curTimestamp / beacon_period_ms * beacon_period_ms;

	curBeaconTime.tv_sec = beaconTimestamp / 1000;
	curBeaconTime.tv_usec = (beaconTimestamp % 1000) * 1000;

	return curBeaconTime;
}

int64_t calTimeToNextBeacon()
{
	struct timeval currentTime, nextBeaconTime;
	gettimeofday(&currentTime, NULL);

	int64_t currentTimestamp = currentTime.tv_sec * 1000 + currentTime.tv_usec / 1000;
	int64_t nextBeaconTimestamp = (currentTimestamp / beacon_period_ms + 1) * beacon_period_ms;

	nextBeaconTime.tv_sec = nextBeaconTimestamp / 1000;
	nextBeaconTime.tv_usec = (nextBeaconTimestamp % 1000) * 1000;

	int64_t timeToNextBeacon = (nextBeaconTime.tv_sec - currentTime.tv_sec) * 1000 +
							   (nextBeaconTime.tv_usec - currentTime.tv_usec) / 1000;

	return timeToNextBeacon;
}

int64_t getMs_sub_timeval(struct timeval &a, struct timeval &b)
{
	int pastTimeMS;
	struct timeval sub_tv;
	sub_tv.tv_sec = a.tv_sec - b.tv_sec;
	sub_tv.tv_usec = a.tv_usec - b.tv_usec;
	if (sub_tv.tv_usec < 0)
	{
		sub_tv.tv_sec--;
		sub_tv.tv_usec += 1000000;
	}
	pastTimeMS = sub_tv.tv_sec * 1000 + sub_tv.tv_usec / 1000;
	return pastTimeMS;
}

struct timeval getTv_add_timeMs(struct timeval &a, int32_t b)
{
	struct timeval add_tv;
	add_tv.tv_sec = a.tv_sec + b / 1000;
	add_tv.tv_usec = a.tv_usec + b % 1000 * 1000;
	if (add_tv.tv_usec >= 1000000)
	{
		add_tv.tv_sec++;
		add_tv.tv_usec -= 1000000;
	}
	return add_tv;
}

struct timeval getTv_sub_timeMs(struct timeval &a, int32_t b)
{
	struct timeval sub_tv;
	sub_tv.tv_sec = a.tv_sec - b / 1000;
	sub_tv.tv_usec = a.tv_usec - b % 1000 * 1000;
	if (sub_tv.tv_usec < 0)
	{
		sub_tv.tv_sec--;
		sub_tv.tv_usec += 1000000;
	}
	return sub_tv;
}

bool judgeTv_equal(struct timeval &a, struct timeval &b)
{
	if (a.tv_sec == b.tv_sec && a.tv_usec == b.tv_usec)
		return true;
	else
		return false;
}

static int handle_hostapd_notify(struct ubus_context *ctx, struct ubus_object *obj,
								 struct ubus_request_data *req,
								 const char *method, struct blob_attr *msg)
{

	struct blob_attr *tb[__NODE_MAX];
	std::string device_mac;

	if (strcmp(method, "bss-get-node-info") == 0)
	{
		if (!msg)
			return 1;

		blobmsg_parse(node_info_policy, __NODE_MAX, tb, blob_data(msg), blob_len(msg));
		std::string mac_str = blobmsg_get_string(tb[ADDR]), timestamp_str = blobmsg_get_string(tb[TIMESTAMP]);
		int macType = blobmsg_get_u16(tb[MAC_TYPE]);
		uint16_t len = blobmsg_get_u16(tb[LEN]), trans_rate = blobmsg_get_u16(tb[TRANS_RATE]);
		int e = static_cast<int>(blobmsg_get_bool(tb[MORE_FLAG]));

		if (mac_str.length() == 17)
			device_mac = mac_str.substr(12, 2) + mac_str.substr(15, 2);
		else
			return 1;

		ubus_logger->info("handle_hostapd_notify: -id:{}\t-ts:{}\t-mt:{}\t-pl:{}\t-tr:{}\t-mb:{}", get_device_index(device_mac), timestamp_str, macType, len, trans_rate, e);

		if (macType == 1)
		{
			auto it = iotDeviceMap.find(device_mac);
			if (it != iotDeviceMap.end())
			{
				it->second->e = e;
				it->second->packetLen = len;
				it->second->transRateIndex = trans_rate;
				it->second->coarse_demond = it->second->packetLen * 1.0 / phy_rate_index[it->second->transRateIndex];
			}
			else
			{
				newDeviceSet.insert({device_mac, {len, trans_rate}});
			}
		}
		else
		{
			main_logger->error("macType:{} error!", macType);
		}
	}
	return 0;
}

static void hostapd_handle_remove(struct ubus_context *ctx,
								  struct ubus_subscriber *obj, uint32_t id)
{
	main_logger->error("hostapd remove handler...");
	uloop_end();
	run_over = true;
}

static int ODGMAC()
{
	auto start_total = std::chrono::high_resolution_clock::now();
	auto start_estiDemond = start_total;
	auto start_clustering = start_total;
	auto end_clustering = start_total;
	auto end_estiDemond = start_total;
	auto end_total = start_total;

	std::string ie = "0409010203FF";
	ie += std::string(100 * 6, 'F');
	std::vector<Point> points;
	int slot_index = 0;
	int slot_sums = 10;
	struct timeval cur_beacon_tv = calCurBeaconTime();
	struct timeval last_beacon_tv = getTv_sub_timeMs(cur_beacon_tv, beacon_period_ms);

	while (!newDeviceSet.empty())
	{
		if (currentRound == -1)
			currentRound = 0;
		auto it = newDeviceSet.begin();
		struct iotNode *newNode = new struct iotNode;
		newNode->id = get_device_index((*it).first);
		newNode->packetLen = (*it).second.first;
		newNode->transRateIndex = (*it).second.second;
		newNode->coarse_demond = newNode->packetLen * 1.0 / phy_rate_index[newNode->transRateIndex];
		newNode->estiPeriod = 1;
		newNode->last_estiPeriod = newNode->estiPeriod;
		newNode->branch_estiPeriod = newNode->estiPeriod;
		newNode->packetReceived = 1;
		newNode->wasteSlots = 0;
		newNode->e = -1;
		newNode->last_e = -1;
		newNode->last_E = 0;
		newNode->last_RecvTime = last_beacon_tv;
		newNode->e0_times = 0;
		newNode->e1_times = 0;
		newNode->en1_times = 0;
		newNode->adjust_offset_flag = false;
		newNode->offset = -1;
		newNode->last_final_offset = -1;
		newNode->judge_delay_flag = false;
		newNode->pid = fuzzy_pid_init(fuzzy_pid_params, delta_K, com_fuzzy);
		newNode->state = 0;
		newNode->confidence = 0.5;
		iotDeviceMap.insert({(*it).first, newNode});
		newDeviceSet.erase(it);
	}

	if (currentRound != -1)
		currentRound++;

	start_estiDemond = std::chrono::high_resolution_clock::now();

	while (!allocDeviceSet.empty())
	{
		auto it = allocDeviceSet.begin();
		auto map_it = iotDeviceMap.find(*it);
		if (map_it != iotDeviceMap.end())
		{
			bool pid_enable = true;
			int E = 0;
			int e = map_it->second->e;
			map_it->second->e = -1;
			map_it->second->confidence = 1;

			if (e != -1)
				map_it->second->packetReceived++;
			else
				map_it->second->wasteSlots++;

			if (map_it->second->adjust_offset_flag)
			{
				int last_offset = map_it->second->offset;
				while (map_it->second->offset == last_offset)
				{
					if (e == 1)
					{
						map_it->second->last_RecvTime = last_beacon_tv;

						float coefficient = map_it->second->offset * 5.0f / map_it->second->estiPeriod + 1;
						for (uint8_t ei = 1; ei < coefficient; ei++)
							fuzzy_pid_output(ei * delta_E, 0.0f, map_it->second->pid);
						map_it->second->estiPeriod = fuzzy_pid_output(0, 0.0f, map_it->second->pid);
						map_it->second->last_final_offset = -1;

						map_it->second->adjust_offset_flag = false;
						pid_logger->info("id:{} (adjust_offset finish) e:{} final_offset:{} adj_estiP:{}", map_it->second->id, e, map_it->second->offset, map_it->second->estiPeriod);
						break;
					}

					if (map_it->second->offset_min < map_it->second->offset_max)
					{
						if (e == 0)
						{
							map_it->second->offset_min = std::min(map_it->second->offset + 1, map_it->second->estiPeriod - 1);
							map_it->second->last_RecvTime = getTv_add_timeMs(map_it->second->last_RecvTime, map_it->second->estiPeriod * beacon_period_ms);
						}
						else if (e == -1)
						{
							map_it->second->offset_max = std::max(map_it->second->offset - 1, 0);
						}
						map_it->second->offset = map_it->second->offset_min + (map_it->second->offset_max - map_it->second->offset_min) / 2;
						pid_logger->debug("id:{} (adjust_offset running) e:{} offset:{} in [{},{}]", map_it->second->id, e, map_it->second->offset, map_it->second->offset_min, map_it->second->offset_max);
					}
					else
					{
						if (e == 0)
						{
							map_it->second->last_RecvTime = getTv_add_timeMs(map_it->second->last_RecvTime, map_it->second->estiPeriod * beacon_period_ms);
						}
						else if (e == -1)
						{
							map_it->second->offset = std::max(map_it->second->offset - 1, 0);
						}

						map_it->second->last_RecvTime = getTv_sub_timeMs(map_it->second->last_RecvTime, map_it->second->offset * beacon_period_ms);

						if (getMs_sub_timeval(cur_beacon_tv, map_it->second->last_RecvTime) > map_it->second->estiPeriod * beacon_period_ms)
						{
							pid_logger->info("id:{} e:{} loss or esti<real, need judge_delay", map_it->second->id, e);

							map_it->second->judge_delay_flag = true;
							map_it->second->branch_estiPeriod = map_it->second->estiPeriod;
							map_it->second->branch_pidCache = map_it->second->pid->intergral;
							map_it->second->branch_scheTime = getTv_add_timeMs(last_beacon_tv, map_it->second->branch_estiPeriod * beacon_period_ms);
							pid_logger->info("id:{} (judge_delay begin)", map_it->second->id);

							E = e;
							map_it->second->last_e = e;
							map_it->second->last_E = E;
							map_it->second->estiPeriod = fuzzy_pid_output(E * delta_E, 0.0f, map_it->second->pid);

							map_it->second->last_final_offset = map_it->second->offset;
							map_it->second->adjust_offset_flag = false;
							pid_logger->info("id:{} (adjust_offset finish) e:{} final_offset:{} adj_estiP:{}", map_it->second->id, e, map_it->second->offset, map_it->second->estiPeriod);
							break;
						}

						if (map_it->second->last_final_offset * map_it->second->offset > 0)
						{
							float coefficient = map_it->second->offset * 5.0f / map_it->second->estiPeriod + 1;
							for (uint8_t ei = 1; ei < coefficient; ei++)
								fuzzy_pid_output(ei * delta_E, 0.0f, map_it->second->pid);
							map_it->second->estiPeriod = fuzzy_pid_output(0, 0.0f, map_it->second->pid);
							map_it->second->last_final_offset = -1;
						}
						else
						{
							map_it->second->last_final_offset = map_it->second->offset;
						}

						map_it->second->adjust_offset_flag = false;
						pid_logger->info("id:{} (adjust_offset finish) e:{} final_offset:{} adj_estiP:{}", map_it->second->id, e, map_it->second->offset, map_it->second->estiPeriod);
						break;
					}
				}
			}
			else
			{
				if (map_it->second->judge_delay_flag)
				{
					if (e >= 0)
					{
						if (map_it->second->main_sche_flag && !map_it->second->branch_sche_flag)
						{
							pid_logger->info("id:{} e:{} (judge_delay finish) keep main", map_it->second->id, e);
							map_it->second->judge_delay_flag = false;
						}
						else if (map_it->second->branch_sche_flag && !map_it->second->main_sche_flag)
						{
							pid_logger->info("id:{} e:{} (judge_delay finish) choose branch", map_it->second->id, e);
							map_it->second->pid->intergral = map_it->second->branch_pidCache;
							map_it->second->pid->current_error = 0;
							map_it->second->judge_delay_flag = false;
						}
						else if (map_it->second->branch_sche_flag && map_it->second->main_sche_flag)
						{
							pid_logger->debug("id:{} (judge_delay running) judge next time", map_it->second->id);
						}
						else
						{
							pid_logger->error("id:{} (judge_delay error) main_sche=false branch_sche=false", map_it->second->id);
						}
					}
					else
					{
						if (map_it->second->branch_sche_flag && !map_it->second->main_sche_flag)
						{
							pid_logger->info("id:{} e:{} (judge_delay finish) keep main", map_it->second->id, e);
							map_it->second->judge_delay_flag = false;
							pid_enable = false;
						}
					}

					map_it->second->main_sche_flag = false;
					map_it->second->branch_sche_flag = false;
				}
				else
				{
					if (delay_judge_func && e == -1 && map_it->second->estiPeriod != 1 && map_it->second->e0_times >= delay_judge_enableTimes)
					{
						map_it->second->judge_delay_flag = true;
						map_it->second->state = 4;
						map_it->second->branch_estiPeriod = map_it->second->estiPeriod;
						map_it->second->branch_pidCache = map_it->second->pid->intergral;
						map_it->second->branch_scheTime = getTv_add_timeMs(last_beacon_tv, map_it->second->branch_estiPeriod * beacon_period_ms);
						pid_logger->info("id:{} (judge_delay begin)", map_it->second->id);
					}
				}

				if (pid_enable)
				{
					if (e * map_it->second->last_e <= 0)
						E = e;
					else
						E = e + map_it->second->last_E;

					if (e == 0)
						map_it->second->e0_times++;
					else
					{
						map_it->second->e0_times = 0;
						map_it->second->last_final_offset = -1;
					}

					if (e == -1)
						map_it->second->en1_times++;
					else
						map_it->second->en1_times = 0;

					if (map_it->second->e0_times >= convergence_judgeTimes)
					{
						map_it->second->state = 1;
					}
					else
					{
						if (map_it->second->state)
						{
							map_it->second->state = 2;
						}
					}

					if (offset_adj_func && !map_it->second->judge_delay_flag && map_it->second->e0_times >= offset_adj_enableTimes && map_it->second->last_final_offset)
					{
						map_it->second->adjust_offset_flag = true;
						map_it->second->state = 3;
						map_it->second->offset_min = 0;
						map_it->second->offset_max = map_it->second->estiPeriod - 1;
						map_it->second->offset = map_it->second->offset_min + (map_it->second->offset_max - map_it->second->offset_min) / 2;
						pid_logger->info("id:{} (adjust_offset begin) offset:{} in [{},{}]", map_it->second->id, map_it->second->offset, map_it->second->offset_min, map_it->second->offset_max);
					}

					map_it->second->last_e = e;
					map_it->second->last_E = E;
					if (e != -1)
						map_it->second->last_RecvTime = last_beacon_tv;

					if (e == 1)
					{
						map_it->second->e1_times++;
						map_it->second->estiPeriod = 1;
						map_it->second->state = 5;
						map_it->second->confidence = 1;
					}
					else
					{
						if (map_it->second->e1_times)
						{
							map_it->second->last_RecvTime = getTv_sub_timeMs(last_beacon_tv, map_it->second->e1_times * beacon_period_ms);

							int32_t esti_tmp = map_it->second->last_estiPeriod;
							uint8_t ei = 1;
							while (esti_tmp > map_it->second->last_estiPeriod / 2)
							{
								esti_tmp = fuzzy_pid_output(ei++ * delta_E, 0.0f, map_it->second->pid);
								if (esti_tmp == 1)
									break;
							}
							map_it->second->e1_times = 0;
						}

						map_it->second->estiPeriod = fuzzy_pid_output(E * delta_E, 0.0f, map_it->second->pid);
						map_it->second->last_estiPeriod = map_it->second->estiPeriod;

						switch (map_it->second->state)
						{
						case 0:
							if (map_it->second->en1_times)
								map_it->second->confidence = std::min(0.9, 0.5 + map_it->second->en1_times * 0.05);
							else
								map_it->second->confidence = 0.95;
							break;
						case 2:
							if (map_it->second->en1_times)
								map_it->second->confidence = std::min(1.0, 0.8 + map_it->second->en1_times * 0.05);
							else
								map_it->second->confidence = 0.95;
							break;
						default:
							map_it->second->confidence = 1;
							break;
						}
					}

					if (map_it->second->judge_delay_flag)
					{
						map_it->second->state = 4;
					}
				}
			}

			pid_logger->info("-id:{}\t-e:{}\t-E:{}\t-P:{}\t-st:{}\t-cf:{}\t-ob:{}\t-of:{}\t-jb:{}\t-bp:{}",
							 map_it->second->id, e, E, map_it->second->estiPeriod,
							 map_it->second->state, map_it->second->confidence,
							 map_it->second->adjust_offset_flag, map_it->second->offset,
							 map_it->second->judge_delay_flag, map_it->second->branch_estiPeriod);

			main_logger->info("#1 -id:{}\t-e:{}\t-P:{}\t-pr:{}\t-ws:{}",
							  map_it->second->id, e, map_it->second->estiPeriod,
							  map_it->second->packetReceived, map_it->second->wasteSlots);
		}
		else
		{
			// 异常
			main_logger->error("iotDeviceMap not find");
		}
		allocDeviceSet.erase(it);
	}
	end_estiDemond = std::chrono::high_resolution_clock::now();

	for (auto it = iotDeviceMap.begin(); it != iotDeviceMap.end(); ++it)
	{
		int nextIntval, pastIntval;
		bool transChance = false;

		pastIntval = getMs_sub_timeval(cur_beacon_tv, it->second->last_RecvTime) / beacon_period_ms;

		ie.replace(12 + it->second->id * 6, 6, "000000"); // 0x000000

		if (it->second->adjust_offset_flag)
		{
			nextIntval = it->second->estiPeriod - it->second->offset;
		}
		else
		{
			nextIntval = it->second->estiPeriod;
		}

		if (pastIntval >= nextIntval)
		{
			transChance = true;
			it->second->main_sche_flag = true;
		}

		if (it->second->judge_delay_flag && judgeTv_equal(cur_beacon_tv, it->second->branch_scheTime))
		{
			transChance = true;
			it->second->branch_sche_flag = true;
			pid_logger->debug("id:{} (branch_sche give chance)", it->second->id);
			it->second->branch_scheTime = getTv_add_timeMs(it->second->branch_scheTime, it->second->branch_estiPeriod * beacon_period_ms);
		}

		if (transChance)
		{
			std::stringstream tsIndex_ss, tsLen_ss;
			tsIndex_ss << std::hex << std::setfill('0') << std::setw(3) << beacon_channelRes_ms / slot_sums * slot_index;
			tsLen_ss << std::hex << std::setfill('0') << std::setw(3) << beacon_channelRes_ms / slot_sums;
			std::string tsIndex_str = tsIndex_ss.str(), tsLen_str = tsLen_ss.str();
			ie.replace(12 + it->second->id * 6, 3, tsIndex_str);
			ie.replace(12 + it->second->id * 6 + 3, 3, tsLen_str);

			slot_index++;
			if (slot_index == slot_sums)
				slot_index = 0;

			allocDeviceSet.insert(it->first);
		}
	}

	start_clustering = std::chrono::high_resolution_clock::now();
	if (points.size() > 0)
	{
		int pointsNum = points.size(), clustersNum = 0, slotsSum = 0, mintsLen = beacon_channelRes_ms * 1000;
		std::unordered_map<int, Cluster> clusters;
		clusters = clusterCal_ODGMAC(points, eps, minPts, scopelimit, beacon_channelRes_ms * 1000, true);

		for (auto &c : clusters)
		{
			cluster_logger->info("C{} X:{} N:{} L:{} K:{}", c.second.id, c.second.deprecated, c.second.nodeNums, c.second.allocTime, c.second.slotNums);
			if (!c.second.deprecated)
			{
				clustersNum++;
				slotsSum += c.second.slotNums;
				int tsLen = static_cast<int>(c.second.allocTime / c.second.slotNums);
				mintsLen = std::min(mintsLen, tsLen);
				if (tsLen < 1000)
				{
					cluster_logger->error("tsLen:{} is too small, reset to 1000", tsLen);
					tsLen = 1000;
				}

				for (auto &p : c.second.sPoint)
				{
					cluster_logger->debug("id:{} tsIndex:{} tsLen:{}", p->id, p->tsAssigned, tsLen);
					if (p->tsAssigned != UNDEFINED)
					{
						std::stringstream tsIndex_ss, tsLen_ss;
						tsIndex_ss << std::hex << std::setfill('0') << std::setw(3) << p->tsAssigned / 1000;
						tsLen_ss << std::hex << std::setfill('0') << std::setw(3) << tsLen / 1000;
						std::string tsIndex_str = tsIndex_ss.str(), tsLen_str = tsLen_ss.str();
						ie.replace(12 + p->id * 6, 3, tsIndex_str);
						ie.replace(12 + p->id * 6 + 3, 3, tsLen_str);

						allocDeviceSet.insert(p->macStr);
					}
				}
			}
		}
		cluster_logger->info("#0 -pn:{} -cn:{} -ss:{} -mints:{}", pointsNum, clustersNum, slotsSum, mintsLen);
	}
	end_clustering = std::chrono::high_resolution_clock::now();

	static struct blob_buf buf;
	blob_buf_init(&buf, 0);
	blobmsg_add_string(&buf, action_send_policy[ACTION_ELEMENTS].name, ie.c_str());
	ubus_logger->debug("ie:{}", ie);
	end_total = std::chrono::high_resolution_clock::now();

	auto estiDemond_time = std::chrono::duration_cast<std::chrono::microseconds>(end_estiDemond - start_estiDemond);
	auto clustering_time = std::chrono::duration_cast<std::chrono::microseconds>(end_clustering - start_clustering);
	auto total_time = std::chrono::duration_cast<std::chrono::microseconds>(end_total - start_total);

	main_logger->info("#TIME - Round:{} - EstiDemond:{}us - Clustering:{}us - Total:{}us",
					  currentRound,
					  estiDemond_time.count(),
					  clustering_time.count(),
					  total_time.count());

	struct timeval cur_tv;
	gettimeofday(&cur_tv, NULL);
	int diff_100ms = cur_tv.tv_usec / 1000 % 100;
	int target_ms = 50; // arg2:50  ex.550/50
	if (diff_100ms < target_ms)
		std::this_thread::sleep_for(std::chrono::milliseconds(target_ms - diff_100ms));
	else
		ubus_logger->error("ubus_call too late!");
	ubus_logger->info("ubus_call...");
	return ubus_invoke(ctx, hostapd_id, WISL_METHOD_NAME.c_str(), buf.head, NULL, NULL, 20);
}

static int schedule_task()
{
	int ret = -1;
	ret = ODGMAC();
	return ret;
}

static void beacon_timer_callback(struct uloop_timeout *timeout)
{
	int ret;
	static bool first_boot = true;

	if (first_boot)
	{
		first_boot = false;
		uloop_timeout_set(timeout, calTimeToNextBeacon() + 2 + beacon_period_ms);
	}
	else
	{
		ubus_logger->info("beacon_timer_call");
		ret = schedule_task();
		ubus_logger->info("schedule_task finish with {}", ret);
		uloop_timeout_set(timeout, calTimeToNextBeacon() + 2);
	}
}

static void runtime_timer_callback(struct uloop_timeout *timeout)
{
	uloop_end();
	run_over = true;
}

static int main_init(void)
{
	int ret;

	// Default fuzzy rule base of delta kp/ki/kd
	int rule_base[][qf_default] = {
		// delta kp rule base
		{PB, PB, PM, PM, PS, ZO, ZO},
		{PB, PB, PM, PS, PS, ZO, NS},
		{PM, PM, PM, PS, ZO, NS, NS},
		{PM, PM, PS, ZO, NS, NM, NM},
		{PS, PS, ZO, NS, NS, NM, NM},
		{PS, ZO, NS, NM, NM, NM, NB},
		{ZO, ZO, NM, NM, NM, NB, NB},
		// delta ki rule base
		{NB, NB, NM, NM, NS, ZO, ZO},
		{NB, NB, NM, NS, NS, ZO, ZO},
		{NB, NM, NS, NS, ZO, PS, PS},
		{NM, NM, NS, ZO, PS, PM, PM},
		{NM, NS, ZO, PS, PS, PM, PB},
		{ZO, ZO, PS, PS, PM, PB, PB},
		{ZO, ZO, PS, PM, PM, PB, PB},
		// delta kd rule base
		{PS, NS, NB, NB, NB, NM, PS},
		{PS, NS, NB, NM, NM, NS, ZO},
		{ZO, NS, NM, NM, NS, NS, ZO},
		{ZO, NS, NS, NS, NS, NS, ZO},
		{ZO, ZO, ZO, ZO, ZO, ZO, ZO},
		{PB, PS, PS, PS, PS, PS, PB},
		{PB, PM, PM, PM, PS, PS, PB}};

	// Default parameters of membership function
	int mf_params[4 * qf_default] = {-3, -3, -2, 0,
									 -3, -2, -1, 0,
									 -2, -1, 0, 0,
									 -1, 0, 1, 0,
									 0, 1, 2, 0,
									 1, 2, 3, 0,
									 2, 3, 3, 0};
	com_fuzzy = fuzzy_init(2, 3);
	fuzzy_params_init(com_fuzzy, 4, 1, 0, mf_params, rule_base);

	beacon_timeout.cb = beacon_timer_callback;
	uloop_timeout_set(&beacon_timeout, beacon_period_ms);

	runtime_timeout.cb = runtime_timer_callback;
	if (runtime_min)
	{
		uloop_timeout_set(&runtime_timeout, (runtime_min + 1) * 60 * 1000);
	}

	ret = ubus_add_object(ctx, &bss_object);
	if (ret)
	{
		fprintf(stderr, "Failed to add object: %s\n", ubus_strerror(ret));
		return -1;
	}

	hostapd_event.cb = handle_hostapd_notify;
	hostapd_event.remove_cb = hostapd_handle_remove;

	ret = ubus_register_subscriber(ctx, &hostapd_event);
	if (ret)
	{
		fprintf(stderr, "Failed to add watch handler: %s\n", ubus_strerror(ret));
		return -1;
	}

	std::string HOSTAPD_NAME = "hostapd." + INTERFACE_NAME;
	ret = ubus_lookup_id(ctx, HOSTAPD_NAME.c_str(), &hostapd_id);
	if (ret)
	{
		fprintf(stderr, "Failed to lookup object: %s %s\n", HOSTAPD_NAME.c_str(), ubus_strerror(ret));
		return -1;
	}

	ret = ubus_subscribe(ctx, &hostapd_event, hostapd_id);
	if (ret)
	{
		fprintf(stderr, "Failed to subscribe: %s\n", ubus_strerror(ret));
		return -1;
	}

	return 0;
}

void cmd_init(int argc, char *argv[])
{
	int opt;

	while ((opt = getopt(argc, argv, "D:JOT:L:t:p:i:d:o:j:b:c:e:m:s:hv")) != -1)
	{
		switch (opt)
		{
		case 'D':
			std::cout << "Debug mode:" << optarg << std::endl;
			try
			{
				output_debugMode = std::stoi(optarg);
			}
			catch (const std::exception &e)
			{
				std::cerr << "Error: Invalid value " << optarg << std::endl
						  << e.what() << std::endl;
				std::exit(EXIT_FAILURE);
			}
			break;
		case 'J':
			std::cout << "Function delay judge enabled" << std::endl;
			delay_judge_func = true;
			break;
		case 'O':
			std::cout << "Function offset adjust enabled" << std::endl;
			offset_adj_func = true;
			break;
		case 'T':
			std::cout << "Interface name:" << optarg << std::endl;
			INTERFACE_NAME = optarg;
			break;
		case 'L':
			std::cout << "Log directory:" << optarg << std::endl;
			logDir = optarg;
			break;
		case 't':
			std::cout << "Runtime (min):" << optarg << std::endl;
			try
			{
				runtime_min = std::stoi(optarg);
			}
			catch (const std::exception &e)
			{
				std::cerr << "Error: Invalid value " << optarg << std::endl
						  << e.what() << std::endl;
				std::exit(EXIT_FAILURE);
			}
			break;
		case 'p':
			std::cout << "Parameter p:" << optarg << std::endl;
			try
			{
				fuzzy_pid_params[0] = std::stof(optarg);
			}
			catch (const std::exception &e)
			{
				std::cerr << "Error: Invalid value " << optarg << std::endl
						  << e.what() << std::endl;
				std::exit(EXIT_FAILURE);
			}
			break;
		case 'i':
			std::cout << "Parameter i:" << optarg << std::endl;
			try
			{
				fuzzy_pid_params[1] = std::stof(optarg);
			}
			catch (const std::exception &e)
			{
				std::cerr << "Error: Invalid value " << optarg << std::endl
						  << e.what() << std::endl;
				std::exit(EXIT_FAILURE);
			}
			break;
		case 'd':
			std::cout << "Parameter d:" << optarg << std::endl;
			try
			{
				fuzzy_pid_params[2] = std::stof(optarg);
			}
			catch (const std::exception &e)
			{
				std::cerr << "Error: Invalid value " << optarg << std::endl
						  << e.what() << std::endl;
				std::exit(EXIT_FAILURE);
			}
			break;
		case 'o':
			std::cout << "Parameter offset_adj_enableTimes:" << optarg << std::endl;
			try
			{
				offset_adj_enableTimes = std::stoi(optarg);
			}
			catch (const std::exception &e)
			{
				std::cerr << "Error: Invalid value " << optarg << std::endl
						  << e.what() << std::endl;
				std::exit(EXIT_FAILURE);
			}
			break;
		case 'j':
			std::cout << "Parameter delay_judge_enableTimes:" << optarg << std::endl;
			try
			{
				delay_judge_enableTimes = std::stoi(optarg);
			}
			catch (const std::exception &e)
			{
				std::cerr << "Error: Invalid value " << optarg << std::endl
						  << e.what() << std::endl;
				std::exit(EXIT_FAILURE);
			}
			break;
		case 'b':
			std::cout << "Parameter beacon_period_ms:" << optarg << std::endl;
			try
			{
				beacon_period_ms = std::stoi(optarg);
				if (beacon_period_ms < 150)
				{
					std::cerr << "Error: beacon_period_ms is too small" << std::endl;
					std::exit(EXIT_FAILURE);
				}
				beacon_channelRes_ms = beacon_period_ms - 120;
			}
			catch (const std::exception &e)
			{
				std::cerr << "Error: Invalid value " << optarg << std::endl
						  << e.what() << std::endl;
				std::exit(EXIT_FAILURE);
			}
			break;
		case 'c':
			std::cout << "Parameter beacon_channelRes_ms:" << optarg << std::endl;
			try
			{
				int channelRes = std::stoi(optarg);
				if (channelRes < 10 || channelRes > (beacon_period_ms - 120))
				{
					std::cerr << "Error: beacon_channelRes_ms is out of range" << std::endl;
					std::exit(EXIT_FAILURE);
				}
				beacon_channelRes_ms = channelRes;
			}
			catch (const std::exception &e)
			{
				std::cerr << "Error: Invalid value " << optarg << std::endl
						  << e.what() << std::endl;
				std::exit(EXIT_FAILURE);
			}
			break;
		case 'e':
			std::cout << "Parameter eps:" << optarg << std::endl;
			try
			{
				eps = std::stoi(optarg);
			}
			catch (const std::exception &e)
			{
				std::cerr << "Error: Invalid value " << optarg << std::endl
						  << e.what() << std::endl;
				std::exit(EXIT_FAILURE);
			}
			break;
		case 'm':
			std::cout << "Parameter minPts:" << optarg << std::endl;
			try
			{
				minPts = std::stoi(optarg);
			}
			catch (const std::exception &e)
			{
				std::cerr << "Error: Invalid value " << optarg << std::endl
						  << e.what() << std::endl;
				std::exit(EXIT_FAILURE);
			}
			break;
		case 's':
			std::cout << "Parameter scopelimit:" << optarg << std::endl;
			try
			{
				scopelimit = std::stoi(optarg);
			}
			catch (const std::exception &e)
			{
				std::cerr << "Error: Invalid value " << optarg << std::endl
						  << e.what() << std::endl;
				std::exit(EXIT_FAILURE);
			}
			break;
		case 'h':
			std::cout << HELP << std::endl;
			std::exit(EXIT_SUCCESS);
		case 'v':
			std::cout << "Version:" << version << std::endl;
			std::exit(EXIT_SUCCESS);
		default:
			std::cerr << "Invalid option: -" << static_cast<char>(optopt) << std::endl;
			std::exit(EXIT_FAILURE);
		}
	}
}

void log_init()
{
	std::vector<spdlog::sink_ptr> sinks;
	auto console_sink = std::make_shared<spdlog::sinks::stdout_color_sink_mt>();
	sinks.push_back(console_sink);

	time_t t = time(nullptr);
	tm *local_time = localtime(&t);
	std::stringstream filename;
	filename << "wisl_debug_" << std::put_time(local_time, "%Y%m%d%H%M%S") << ".log";
	std::string logName = filename.str();

	auto file_sink = std::make_shared<spdlog::sinks::basic_file_sink_mt>(logDir + "/" + logName);
	sinks.push_back(file_sink);

	main_logger = std::make_shared<spdlog::logger>("main", file_sink);
	ubus_logger = std::make_shared<spdlog::logger>("ubus", file_sink);
	pid_logger = std::make_shared<spdlog::logger>("pid", file_sink);
	cluster_logger = std::make_shared<spdlog::logger>("cluster", file_sink);

	switch (output_debugMode)
	{
	case 0:
		main_logger->set_level(spdlog::level::info);
		ubus_logger->set_level(spdlog::level::info);
		pid_logger->set_level(spdlog::level::info);
		cluster_logger->set_level(spdlog::level::warn);
		break;
	case 1:
		main_logger = std::make_shared<spdlog::logger>("main", sinks.begin(), sinks.end());
		main_logger->set_level(spdlog::level::info);
		ubus_logger->set_level(spdlog::level::info);
		pid_logger->set_level(spdlog::level::info);
		cluster_logger->set_level(spdlog::level::info);
		break;
	case 2:
		main_logger = std::make_shared<spdlog::logger>("main", sinks.begin(), sinks.end());
		pid_logger = std::make_shared<spdlog::logger>("pid", sinks.begin(), sinks.end());
		cluster_logger = std::make_shared<spdlog::logger>("cluster", sinks.begin(), sinks.end());
		main_logger->set_level(spdlog::level::debug);
		ubus_logger->set_level(spdlog::level::info);
		pid_logger->set_level(spdlog::level::info);
		cluster_logger->set_level(spdlog::level::info);
		break;
	case 3:
		main_logger = std::make_shared<spdlog::logger>("main", sinks.begin(), sinks.end());
		pid_logger = std::make_shared<spdlog::logger>("pid", sinks.begin(), sinks.end());
		cluster_logger = std::make_shared<spdlog::logger>("cluster", sinks.begin(), sinks.end());
		main_logger->set_level(spdlog::level::debug);
		ubus_logger->set_level(spdlog::level::debug);
		pid_logger->set_level(spdlog::level::debug);
		cluster_logger->set_level(spdlog::level::debug);
		break;
	default:
		break;
	}

	main_logger->flush_on(spdlog::level::err);
	ubus_logger->flush_on(spdlog::level::err);
	pid_logger->flush_on(spdlog::level::err);
	cluster_logger->flush_on(spdlog::level::err);
}

int main(int argc, char *argv[])
{
	cmd_init(argc, argv);
	log_init();
	uloop_init();

	ctx = ubus_connect(NULL);
	if (!ctx)
	{
		main_logger->error("Failed to connect to ubus.");
		std::exit(EXIT_FAILURE);
	}
	ubus_add_uloop(ctx);

	if (!main_init())
	{
		main_logger->info("Scheduler begin run...");
		main_logger->info("Running arg -> debug:{} rt:{} p:{} i:{} d:{} offset_adj:{}->{} delay_judge:{}->{} bp:{} cr:{} eps:{} minPts:{} scopelimit:{}",
						  output_debugMode, runtime_min, fuzzy_pid_params[0], fuzzy_pid_params[1], fuzzy_pid_params[2], offset_adj_func, offset_adj_enableTimes, delay_judge_func, delay_judge_enableTimes,
						  beacon_period_ms, beacon_channelRes_ms, eps, minPts, scopelimit);
		uloop_run();
	}

	main_logger->info("Scheduler begin quit...");
	run_over = true;

	ubus_free(ctx);
	uloop_timeout_cancel(&beacon_timeout);
	uloop_timeout_cancel(&beacon_last_timeout);
	if (runtime_min)
	{
		uloop_timeout_cancel(&runtime_timeout);
	}

	delete_fuzzy(com_fuzzy);
	com_fuzzy = NULL;
	for (auto it = iotDeviceMap.begin(); it != iotDeviceMap.end(); ++it)
	{
		it->second->pid->fuzzy_struct = NULL;
		delete_pid(it->second->pid);
		delete it->second;
	}

	uloop_done();
	std::exit(EXIT_SUCCESS);
}
