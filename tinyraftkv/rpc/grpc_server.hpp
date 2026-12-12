#pragma once

#include <string>
#include <tinyraftkv/raft/log_types.hpp>

namespace tinyraftkv::runtime {
class NodeRuntime;
}

namespace tinyraftkv::rpc {

void serve(raft::NodeId id, const std::string& listen_address, runtime::NodeRuntime& node);

}  // namespace tinyraftkv::rpc
