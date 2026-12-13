add_library(test_cluster STATIC support/cluster.cpp)
target_link_libraries(test_cluster PUBLIC tinyraftkv_client)
add_dependencies(test_cluster tinyraftkv_server)

function(register_test name label timeout target)
  add_test(NAME ${name} COMMAND ${target} ${ARGN})
  set_tests_properties(${name} PROPERTIES LABELS ${label} TIMEOUT ${timeout})
endfunction()

function(register_lab target label)
  if(target STREQUAL "kv_lab")
    set(extra_args ${porcupine_checker} ${label})
  endif()
  foreach(scenario IN LISTS ARGN)
    set(name ${label}_${scenario})
    register_test(${name} mit 120 ${target} ${scenario} ${extra_args})
    set_property(TEST ${name} APPEND PROPERTY LABELS ${label})
  endforeach()
endfunction()

add_executable(raft_lab correctness/raft_lab.cpp)
target_link_libraries(raft_lab PRIVATE tinyraftkv_node tinyraftkv_proto)
register_lab(raft_lab raft-2a InitialElection ReElection ManyElections)
register_lab(raft_lab raft-2b BasicAgree RPCBytes FailAgree FailNoAgree ConcurrentStarts Rejoin Backup Count)
register_lab(raft_lab raft-2c Persist1 Persist2 Persist3 Figure8 UnreliableAgree Figure8Unreliable
  ReliableChurn UnreliableChurn)
register_lab(raft_lab raft-2d SnapshotBasic SnapshotInstall SnapshotInstallUnreliable SnapshotInstallCrash
  SnapshotInstallUnCrash SnapshotAllCrash)
register_test(raft_fast_backup_budget correctness 30 raft_lab FastBackupBudget)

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

add_executable(client_retry_test integration/client_retry_test.cpp)
target_link_libraries(client_retry_test PRIVATE tinyraftkv_client tinyraftkv_proto)
register_test(client_retries_timeout_on_another_endpoint integration 12 client_retry_test)

add_executable(runtime_failure_test integration/runtime_failure_test.cpp)
target_link_libraries(runtime_failure_test PRIVATE tinyraftkv_node)
register_test(runtime_storage_failure integration 12 runtime_failure_test)

add_executable(raft_exchange_test integration/raft_exchange_test.cpp)
target_link_libraries(raft_exchange_test PRIVATE tinyraftkv_node tinyraftkv_proto)
register_test(raft_exchange_matches_request integration 12 raft_exchange_test)

set(server $<TARGET_FILE:tinyraftkv_server>)
add_executable(cluster_test integration/cluster_test.cpp)
target_link_libraries(cluster_test PRIVATE test_cluster)
register_test(snapshot_promotion integration 60 cluster_test ${server} snapshot)
register_test(large_append_round_trip integration 30 cluster_test ${server} large-append)
register_test(learner_joins_with_only_local_address integration 30 cluster_test ${server} local)
register_test(learner_joins_via_follower integration 30 cluster_test ${server} follower)

add_executable(raft_exchange_load_test stress/raft_exchange_load_test.cpp)
target_link_libraries(raft_exchange_load_test PRIVATE test_cluster tinyraftkv_proto)
register_test(raft_exchange_under_load stress 30 raft_exchange_load_test ${server})

add_executable(concurrent_writes_test stress/concurrent_writes_test.cpp)
target_link_libraries(concurrent_writes_test PRIVATE test_cluster)
register_test(concurrent_writes_survive_failover stress 30 concurrent_writes_test ${server})

find_package(nlohmann_json CONFIG REQUIRED)
find_program(GO_EXECUTABLE NAMES go REQUIRED)
set(linearizability_directory ${CMAKE_CURRENT_SOURCE_DIR}/linearizability)
set(porcupine_checker ${CMAKE_CURRENT_BINARY_DIR}/porcupine_checker)
add_custom_command(
  OUTPUT ${porcupine_checker}
  COMMAND ${GO_EXECUTABLE} build -trimpath -buildvcs=false -o ${porcupine_checker} .
  WORKING_DIRECTORY ${linearizability_directory}
  DEPENDS
    ${linearizability_directory}/main.go
    ${linearizability_directory}/history.go
    ${linearizability_directory}/model.go
    ${linearizability_directory}/go.mod
    ${linearizability_directory}/go.sum
  VERBATIM
)
add_custom_target(porcupine_checker_build ALL DEPENDS ${porcupine_checker})
add_executable(kv_lab integration/kv_lab.cpp)
target_link_libraries(kv_lab PRIVATE test_cluster tinyraftkv_node tinyraftkv_proto nlohmann_json::nlohmann_json)
add_dependencies(kv_lab porcupine_checker_build)
register_lab(kv_lab kv-3a Basic Speed Concurrent Unreliable UnreliableOneKey OnePartition
  ManyPartitionsOneClient ManyPartitionsManyClients PersistOneClient PersistConcurrent
  PersistConcurrentUnreliable PersistPartition PersistPartitionUnreliable PersistPartitionUnreliableLinearizable)
register_lab(kv_lab kv-3b SnapshotRPC SnapshotSize Speed SnapshotRecover SnapshotRecoverManyClients
  SnapshotUnreliable SnapshotUnreliableRecover SnapshotUnreliableRecoverConcurrentPartition
  SnapshotUnreliableRecoverConcurrentPartitionLinearizable)
set_tests_properties(kv-3a_Speed kv-3b_Speed PROPERTIES RUN_SERIAL TRUE)
add_test(NAME linearizability_model COMMAND ${GO_EXECUTABLE} test ./...)
set_tests_properties(linearizability_model PROPERTIES
  LABELS correctness TIMEOUT 30 WORKING_DIRECTORY ${linearizability_directory})

add_executable(randomized_fault_test stress/randomized_fault_test.cpp)
target_link_libraries(randomized_fault_test PRIVATE tinyraftkv_node tinyraftkv_proto nlohmann_json::nlohmann_json)
add_dependencies(randomized_fault_test porcupine_checker_build)
foreach(seed IN ITEMS 7 29 61)
  register_test(
    randomized_fault_seed_${seed} stress 90 randomized_fault_test
    ${porcupine_checker} ${seed} ${CMAKE_CURRENT_BINARY_DIR}/randomized-fault-histories)
endforeach()

add_executable(kv_benchmark EXCLUDE_FROM_ALL performance/kv_benchmark.cpp)
target_link_libraries(kv_benchmark PRIVATE test_cluster)
add_custom_target(benchmark COMMAND kv_benchmark ${server} USES_TERMINAL)
add_custom_target(benchmark_matrix COMMAND kv_benchmark ${server} matrix USES_TERMINAL)

add_executable(failover_benchmark EXCLUDE_FROM_ALL performance/failover_benchmark.cpp)
target_link_libraries(failover_benchmark PRIVATE test_cluster)
add_custom_target(benchmark_failover COMMAND failover_benchmark ${server} USES_TERMINAL)

add_executable(compaction_benchmark EXCLUDE_FROM_ALL performance/compaction_benchmark.cpp)
target_link_libraries(compaction_benchmark PRIVATE tinyraftkv_node tinyraftkv_proto RocksDB::rocksdb)
add_custom_target(benchmark_compaction COMMAND compaction_benchmark USES_TERMINAL)

add_executable(snapshot_benchmark EXCLUDE_FROM_ALL performance/snapshot_benchmark.cpp)
target_link_libraries(snapshot_benchmark PRIVATE test_cluster tinyraftkv_node tinyraftkv_proto)
add_custom_target(benchmark_snapshot COMMAND snapshot_benchmark ${server} USES_TERMINAL)
