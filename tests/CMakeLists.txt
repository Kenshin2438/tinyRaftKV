function(register_test name label timeout target)
  add_test(NAME ${name} COMMAND ${target} ${ARGN})
  set_tests_properties(${name} PROPERTIES LABELS ${label} TIMEOUT ${timeout})
endfunction()

add_executable(bootstrap_config_test correctness/bootstrap_config_test.cpp)
target_link_libraries(bootstrap_config_test PRIVATE tinyraftkv_node RocksDB::rocksdb)
register_test(bootstrap_config_restart correctness 12 bootstrap_config_test)

add_executable(kv_state_machine_test correctness/kv_state_machine_test.cpp)
target_link_libraries(kv_state_machine_test PRIVATE tinyraftkv_node tinyraftkv_proto)
register_test(kv_state_machine_deduplicates_operations correctness 12 kv_state_machine_test)

add_executable(raft_log_test correctness/raft_log_test.cpp)
target_link_libraries(raft_log_test PRIVATE tinyraftkv_node)
register_test(raft_append_rules correctness 12 raft_log_test append)
register_test(raft_vote_survives_restart correctness 12 raft_log_test vote)

add_executable(raft_partition_test correctness/raft_partition_test.cpp)
target_link_libraries(raft_partition_test PRIVATE tinyraftkv_node tinyraftkv_proto)
register_test(raft_partition_during_promotion correctness 12 raft_partition_test promotion)
register_test(raft_synchronous_step_down correctness 12 raft_partition_test step-down)
register_test(raft_self_removal_with_in_flight_write correctness 12 raft_partition_test self-removal)

add_executable(runtime_failure_test integration/runtime_failure_test.cpp)
target_link_libraries(runtime_failure_test PRIVATE tinyraftkv_node)
register_test(runtime_storage_failure integration 12 runtime_failure_test)

add_executable(raft_exchange_test integration/raft_exchange_test.cpp)
target_link_libraries(raft_exchange_test PRIVATE tinyraftkv_node tinyraftkv_proto)
register_test(raft_exchange_matches_request integration 12 raft_exchange_test)
