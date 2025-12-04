#pragma once

#include "rpc/msgpack.hpp"
#include "rsm/raft/log.h"

namespace chfs {

const std::string RAFT_RPC_START_NODE = "start node";
const std::string RAFT_RPC_STOP_NODE = "stop node";
const std::string RAFT_RPC_NEW_COMMEND = "new commend";
const std::string RAFT_RPC_CHECK_LEADER = "check leader";
const std::string RAFT_RPC_IS_STOPPED = "check stopped";
const std::string RAFT_RPC_SAVE_SNAPSHOT = "save snapshot";
const std::string RAFT_RPC_GET_SNAPSHOT = "get snapshot";

const std::string RAFT_RPC_REQUEST_VOTE = "request vote";
const std::string RAFT_RPC_APPEND_ENTRY = "append entries";
const std::string RAFT_RPC_INSTALL_SNAPSHOT = "install snapshot";

struct RequestVoteArgs {
  int term;           // current term of candidate
  int candidate_id;   // id of candidate requesting vote
  int last_log_index; // index of candidate's last log entry
  int last_log_term;  // term of candidate's last log entry

  MSGPACK_DEFINE(term, candidate_id, last_log_index, last_log_term)
};

struct RequestVoteReply {
  int term;          // current term, for candidate to update itself
  bool vote_granted; // true means candidate received vote

  MSGPACK_DEFINE(term, vote_granted)
};

template <typename Command> struct AppendEntriesArgs {
  int term;      // leader's term
  int leader_id; // so follower can redirect clients
  int prev_log_index;
  int prev_log_term;
  int leader_commit;
  std::vector<LogEntry<Command>> entries;
};

struct RpcAppendEntriesArgs {
  int term;
  int leader_id;
  int prev_log_index;
  int prev_log_term;
  int leader_commit;
  std::vector<int> entry_terms;
  std::vector<int> entry_sizes;
  std::vector<std::vector<u8>> entry_data;

  MSGPACK_DEFINE(term, leader_id, prev_log_index, prev_log_term, leader_commit,
                 entry_terms, entry_sizes, entry_data)
};

template <typename Command>
RpcAppendEntriesArgs
transform_append_entries_args(const AppendEntriesArgs<Command> &arg) {
  RpcAppendEntriesArgs rpc_arg;
  rpc_arg.term = arg.term;
  rpc_arg.leader_id = arg.leader_id;
  rpc_arg.prev_log_index = arg.prev_log_index;
  rpc_arg.prev_log_term = arg.prev_log_term;
  rpc_arg.leader_commit = arg.leader_commit;
  for (const auto &entry : arg.entries) {
    rpc_arg.entry_terms.push_back(entry.term);
    int cmd_size = static_cast<int>(entry.command.size());
    rpc_arg.entry_sizes.push_back(cmd_size);
    rpc_arg.entry_data.push_back(entry.command.serialize(cmd_size));
  }
  return rpc_arg;
}

template <typename Command>
AppendEntriesArgs<Command>
transform_rpc_append_entries_args(const RpcAppendEntriesArgs &rpc_arg) {
  AppendEntriesArgs<Command> arg;
  arg.term = rpc_arg.term;
  arg.leader_id = rpc_arg.leader_id;
  arg.prev_log_index = rpc_arg.prev_log_index;
  arg.prev_log_term = rpc_arg.prev_log_term;
  arg.leader_commit = rpc_arg.leader_commit;
  for (size_t i = 0; i < rpc_arg.entry_terms.size(); ++i) {
    Command command;
    int sz = (i < rpc_arg.entry_sizes.size()) ? rpc_arg.entry_sizes[i] : 0;
    if (i < rpc_arg.entry_data.size()) {
      command.deserialize(rpc_arg.entry_data[i], sz);
    }
    arg.entries.emplace_back(rpc_arg.entry_terms[i], command);
  }
  return arg;
}

struct AppendEntriesReply {
  int term;
  bool success;
  int match_index;
  int conflict_index;

  MSGPACK_DEFINE(term, success, match_index, conflict_index)
};

struct InstallSnapshotArgs {
  int term;
  int leader_id;
  int last_included_index;
  int last_included_term;
  std::vector<u8> snapshot;

  MSGPACK_DEFINE(term, leader_id, last_included_index, last_included_term,
                 snapshot)
};

struct InstallSnapshotReply {
  int term;
  bool success;

  MSGPACK_DEFINE(term, success)
};

} /* namespace chfs */