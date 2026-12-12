set(rpc_schemas tinyraftkv/admin.proto tinyraftkv/kv.proto tinyraftkv/raft.proto)
set(message_schemas tinyraftkv/kv_command.proto tinyraftkv/response_status.proto)

add_library(tinyraftkv_proto STATIC ${rpc_schemas} ${message_schemas})
target_include_directories(tinyraftkv_proto PUBLIC "${CMAKE_CURRENT_BINARY_DIR}")
target_link_libraries(tinyraftkv_proto PUBLIC protobuf::libprotobuf gRPC::grpc++)

protobuf_generate(TARGET tinyraftkv_proto DEPENDENCIES ${message_schemas})
protobuf_generate(
  PROTOS ${rpc_schemas}
  OUT_VAR grpc_sources
  LANGUAGE grpc
  GENERATE_EXTENSIONS .grpc.pb.h .grpc.pb.cc
  PLUGIN "protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>"
  DEPENDENCIES ${message_schemas} gRPC::grpc_cpp_plugin
)
target_sources(tinyraftkv_proto PRIVATE ${grpc_sources})
