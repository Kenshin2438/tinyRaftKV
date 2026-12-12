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

add_executable(raft_exchange_test integration/raft_exchange_test.cpp)
target_link_libraries(raft_exchange_test PRIVATE tinyraftkv_node tinyraftkv_proto)
register_test(raft_exchange_matches_request integration 12 raft_exchange_test)
