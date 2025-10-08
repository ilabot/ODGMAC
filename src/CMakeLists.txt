aux_source_directory(fuzzyPID SRC_fuzzyPID)
aux_source_directory(cluster SRC_cluster)

include_directories(fuzzyPID cluster)

add_executable(scheduler scheduler.cpp ${SRC_fuzzyPID} ${SRC_cluster})

target_link_libraries(scheduler ubox ubus blobmsg_json json-c websockets m pthread)
