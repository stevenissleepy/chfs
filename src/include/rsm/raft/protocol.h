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
};

struct RpcAppendEntriesArgs {
  int term;
  int leader_id;

  MSGPACK_DEFINE(term, leader_id)
};

template <typename Command>
RpcAppendEntriesArgs
transform_append_entries_args(const AppendEntriesArgs<Command> &arg) {
  return RpcAppendEntriesArgs{arg.term, arg.leader_id};
}

template <typename Command>
AppendEntriesArgs<Command>
transform_rpc_append_entries_args(const RpcAppendEntriesArgs &rpc_arg) {
  return AppendEntriesArgs<Command>{rpc_arg.term, rpc_arg.leader_id};
}

struct AppendEntriesReply {
  int term;
  bool success;

  MSGPACK_DEFINE(term, success)
};

struct InstallSnapshotArgs {
  /* Lab3: Your code here */

  MSGPACK_DEFINE(

  )
};

struct InstallSnapshotReply {
  /* Lab3: Your code here */

  MSGPACK_DEFINE(

  )
};

} /* namespace chfs */