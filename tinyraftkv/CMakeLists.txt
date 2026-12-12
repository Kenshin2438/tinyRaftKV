add_library(tinyraftkv_node STATIC
  kv/write_command.cpp
  raft/replicated_log.cpp
  rpc/raft_message_codec.cpp
  rpc/raft_transport.cpp
  storage/kv_state_machine.cpp
  storage/raft_store.cpp
)
target_include_directories(tinyraftkv_node PUBLIC "${PROJECT_SOURCE_DIR}")
target_link_libraries(tinyraftkv_node PRIVATE tinyraftkv_proto RocksDB::rocksdb)
