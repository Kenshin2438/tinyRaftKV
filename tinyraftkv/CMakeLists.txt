add_library(tinyraftkv_node STATIC
  kv/write_command.cpp
  raft/node.cpp
  raft/election.cpp
  raft/membership.cpp
  raft/read_index.cpp
  raft/replication.cpp
  raft/replicated_log.cpp
  raft/snapshot_transfer.cpp
  rpc/raft_message_codec.cpp
  rpc/raft_transport.cpp
  rpc/grpc_server.cpp
  runtime/node_runtime.cpp
  storage/kv_state_machine.cpp
  storage/raft_store.cpp
)
target_include_directories(tinyraftkv_node PUBLIC "${PROJECT_SOURCE_DIR}")
target_link_libraries(tinyraftkv_node PRIVATE tinyraftkv_proto RocksDB::rocksdb)

add_library(tinyraftkv_client STATIC client/client.cpp)
target_include_directories(tinyraftkv_client PUBLIC "${PROJECT_SOURCE_DIR}")
target_link_libraries(tinyraftkv_client PRIVATE tinyraftkv_proto)
