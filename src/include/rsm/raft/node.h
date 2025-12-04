#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <ctime>
#include <filesystem>
#include <memory>
#include <mutex>
#include <random>
#include <stdarg.h>
#include <thread>
#include <unistd.h>

#include "block/manager.h"
#include "librpc/client.h"
#include "librpc/server.h"
#include "rsm/raft/constant.h"
#include "rsm/raft/log.h"
#include "rsm/raft/protocol.h"
#include "rsm/state_machine.h"
#include "utils/thread_pool.h"

namespace chfs {

enum class RaftRole { Follower, Candidate, Leader };

struct RaftNodeConfig {
  int node_id;
  uint16_t port;
  std::string ip_address;
};

template <typename StateMachine, typename Command> class RaftNode {

#define RAFT_LOG(fmt, args...)                                                 \
  do {                                                                         \
    auto now = std::chrono::duration_cast<std::chrono::milliseconds>(          \
                   std::chrono::system_clock::now().time_since_epoch())        \
                   .count();                                                   \
    char buf[512];                                                             \
    sprintf(buf, "[%ld][%s:%d][node %d term %d role %d] " fmt "\n", now,       \
            __FILE__, __LINE__, my_id, current_term, role, ##args);            \
    thread_pool->enqueue([=]() { std::cerr << buf; });                         \
  } while (0);

public:
  RaftNode(int node_id, std::vector<RaftNodeConfig> node_configs);
  ~RaftNode();

  /* interfaces for test */
  void set_network(std::map<int, bool> &network_availablility);
  void set_reliable(bool flag);
  int get_list_state_log_num();
  int rpc_count();
  std::vector<u8> get_snapshot_direct();

private:
  /*
   * Start the raft node.
   * Please make sure all of the rpc request handlers have been registered
   * before this method.
   */
  auto start() -> int;

  /*
   * Stop the raft node.
   */
  auto stop() -> int;

  /* Returns whether this node is the leader, you should also return the current
   * term. */
  auto is_leader() -> std::tuple<bool, int>;

  /* Checks whether the node is stopped */
  auto is_stopped() -> bool;

  /*
   * Send a new command to the raft nodes.
   * The returned tuple of the method contains three values:
   * 1. bool:  True if this raft node is the leader that successfully appends
   * the log, false If this node is not the leader.
   * 2. int: Current term.
   * 3. int: Log index.
   */
  auto new_command(std::vector<u8> cmd_data, int cmd_size)
      -> std::tuple<bool, int, int>;

  /* Save a snapshot of the state machine and compact the log. */
  auto save_snapshot() -> bool;

  /* Get a snapshot of the state machine */
  auto get_snapshot() -> std::vector<u8>;

  /* Internal RPC handlers */
  auto request_vote(RequestVoteArgs arg) -> RequestVoteReply;
  auto append_entries(RpcAppendEntriesArgs arg) -> AppendEntriesReply;
  auto install_snapshot(InstallSnapshotArgs arg) -> InstallSnapshotReply;

  /* RPC helpers */
  void send_request_vote(int target, RequestVoteArgs arg);
  void handle_request_vote_reply(int target, const RequestVoteArgs arg,
                                 const RequestVoteReply reply);

  void send_append_entries(int target, AppendEntriesArgs<Command> arg);
  void handle_append_entries_reply(int target,
                                   const AppendEntriesArgs<Command> arg,
                                   const AppendEntriesReply reply);

  void send_install_snapshot(int target, InstallSnapshotArgs arg);
  void handle_install_snapshot_reply(int target, const InstallSnapshotArgs arg,
                                     const InstallSnapshotReply reply);

  /* background workers */
  void run_background_ping();
  void run_background_election();
  void run_background_commit();
  void run_background_apply();

  /* Data structures */
  bool network_stat; /* for test */

  std::mutex mtx;         /* A big lock to protect the whole data structure. */
  std::mutex clients_mtx; /* A lock to protect RpcClient pointers */
  std::unique_ptr<ThreadPool> thread_pool;
  std::unique_ptr<RaftLog<Command>> log_storage; /* To persist the raft log. */
  std::unique_ptr<StateMachine> state; /*  The state machine that applies the
                                          raft log, e.g. a kv store. */

  std::unique_ptr<RpcServer>
      rpc_server; /* RPC server to recieve and handle the RPC requests. */
  std::map<int, std::unique_ptr<RpcClient>>
      rpc_clients_map; /* RPC clients of all raft nodes including this node. */
  std::vector<RaftNodeConfig> node_configs; /* Configuration for all nodes */
  int my_id; /* The index of this node in rpc_clients, start from 0. */

  std::atomic_bool stopped;

  RaftRole role;
  int current_term;
  int leader_id;

  std::unique_ptr<std::thread> background_election;
  std::unique_ptr<std::thread> background_ping;
  std::unique_ptr<std::thread> background_commit;
  std::unique_ptr<std::thread> background_apply;

  int voted_for;
  int votes_received;
  std::chrono::steady_clock::time_point last_heartbeat;
  std::vector<int> next_index;  // index of the next log entry to each follower
  std::vector<int> match_index; // index of follower's highest log entry known
  int commit_index;             // where should I commit to
  int last_applied;             // where have I committed
};

// Constructor and Destructor
template <typename StateMachine, typename Command>
RaftNode<StateMachine, Command>::RaftNode(int node_id,
                                          std::vector<RaftNodeConfig> configs)
    : network_stat(true), node_configs(configs), my_id(node_id), stopped(true),
      role(RaftRole::Follower), current_term(0), leader_id(-1), voted_for(-1),
      votes_received(0), last_heartbeat(std::chrono::steady_clock::now()),
      commit_index(0), last_applied(0) {

  /* launch RPC server */
  auto my_config = node_configs[my_id];
  rpc_server =
      std::make_unique<RpcServer>(my_config.ip_address, my_config.port);

  /* Register the RPCs. */
  rpc_server->bind(RAFT_RPC_START_NODE, [this]() { return this->start(); });
  rpc_server->bind(RAFT_RPC_STOP_NODE, [this]() { return this->stop(); });
  rpc_server->bind(RAFT_RPC_CHECK_LEADER,
                   [this]() { return this->is_leader(); });
  rpc_server->bind(RAFT_RPC_IS_STOPPED,
                   [this]() { return this->is_stopped(); });
  rpc_server->bind(RAFT_RPC_NEW_COMMEND,
                   [this](std::vector<u8> data, int cmd_size) {
                     return this->new_command(data, cmd_size);
                   });
  rpc_server->bind(RAFT_RPC_SAVE_SNAPSHOT,
                   [this]() { return this->save_snapshot(); });
  rpc_server->bind(RAFT_RPC_GET_SNAPSHOT,
                   [this]() { return this->get_snapshot(); });

  rpc_server->bind(RAFT_RPC_REQUEST_VOTE, [this](RequestVoteArgs arg) {
    return this->request_vote(arg);
  });
  rpc_server->bind(RAFT_RPC_APPEND_ENTRY, [this](RpcAppendEntriesArgs arg) {
    return this->append_entries(arg);
  });
  rpc_server->bind(RAFT_RPC_INSTALL_SNAPSHOT, [this](InstallSnapshotArgs arg) {
    return this->install_snapshot(arg);
  });

  // initialize log storage and state machine
  auto log_root = std::filesystem::path("/tmp/raft_log");
  auto log_path = log_root / ("node_" + std::to_string(my_id) + ".bin");
  auto bm = std::make_shared<BlockManager>(log_path.string());
  log_storage = std::make_unique<RaftLog<Command>>(bm);
  current_term = log_storage->current_term();
  voted_for = log_storage->voted_for();
  state = std::make_unique<StateMachine>();

  auto snapshot_blob = log_storage->snapshot_data();
  int snapshot_idx = log_storage->snapshot_index();
  if (!snapshot_blob.empty()) {
    state->apply_snapshot(snapshot_blob);
  }
  commit_index = std::max(commit_index, snapshot_idx);
  last_applied = std::max(last_applied, snapshot_idx);

  // leader should remember next_index and match_index for each follower
  next_index.resize(node_configs.size(), 1);
  match_index.resize(node_configs.size(), 0);
  int last_log_index = log_storage->last_log_index();
  next_index[my_id] = last_log_index + 1;
  match_index[my_id] = last_log_index;

  rpc_server->run(true, configs.size());
}

template <typename StateMachine, typename Command>
RaftNode<StateMachine, Command>::~RaftNode() {
  stop();

  thread_pool.reset();
  rpc_server.reset();
  state.reset();
  log_storage.reset();
}

/******************************************************************

                        RPC Interfaces

*******************************************************************/

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::start() -> int {

  stopped.store(false);

  // initialize thread pool
  thread_pool = std::make_unique<ThreadPool>(node_configs.size());

  // create rpc clients
  {
    std::unique_lock<std::mutex> lock(clients_mtx);
    for (const auto &cfg : node_configs) {
      auto client = std::make_unique<RpcClient>(cfg.ip_address, cfg.port, true);
      rpc_clients_map[cfg.node_id] = std::move(client);
    }
  }

  // start background threads
  background_election =
      std::make_unique<std::thread>(&RaftNode::run_background_election, this);
  background_ping =
      std::make_unique<std::thread>(&RaftNode::run_background_ping, this);
  background_commit =
      std::make_unique<std::thread>(&RaftNode::run_background_commit, this);
  background_apply =
      std::make_unique<std::thread>(&RaftNode::run_background_apply, this);

  return 0;
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::stop() -> int {
  stopped.store(true);

  // wait for background threads to finish
  if (background_election && background_election->joinable()) {
    background_election->join();
  }
  if (background_ping && background_ping->joinable()) {
    background_ping->join();
  }
  if (background_commit && background_commit->joinable()) {
    background_commit->join();
  }
  if (background_apply && background_apply->joinable()) {
    background_apply->join();
  }

  return 0;
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::is_leader() -> std::tuple<bool, int> {
  return std::make_tuple(role == RaftRole::Leader, current_term);
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::is_stopped() -> bool {
  return stopped.load();
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::new_command(std::vector<u8> cmd_data,
                                                  int cmd_size)
    -> std::tuple<bool, int, int> {
  std::unique_lock<std::mutex> lock(mtx);
  // only leader can accept new commands
  if (stopped.load() || role != RaftRole::Leader) {
    return std::make_tuple(false, current_term, -1);
  }

  // validate the command data
  if (cmd_size <= 0 || static_cast<int>(cmd_data.size()) < cmd_size) {
    int last_log_index = log_storage->last_log_index();
    return std::make_tuple(false, current_term, last_log_index);
  }
  if (static_cast<int>(cmd_data.size()) > cmd_size) {
    cmd_data.resize(cmd_size);
  }

  // append the command to the log
  Command command;
  command.deserialize(cmd_data, cmd_size);
  int new_index = log_storage->append(current_term, command);
  match_index[my_id] = new_index;
  next_index[my_id] = new_index + 1;
  return std::make_tuple(true, current_term, new_index);
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::save_snapshot() -> bool {
  std::unique_lock<std::mutex> lock(mtx);
  if (stopped.load() || !state) {
    return false;
  }

  int target_index = last_applied;
  int current_snapshot = log_storage->snapshot_index();
  if (target_index <= current_snapshot) {
    return true;
  }

  int target_term = log_storage->term_at(target_index);
  auto snapshot_blob = state->snapshot();
  log_storage->set_snapshot(target_index, target_term, snapshot_blob);
  commit_index = std::max(commit_index, target_index);
  last_applied = std::max(last_applied, target_index);
  match_index[my_id] = log_storage->last_log_index();
  next_index[my_id] = match_index[my_id] + 1;
  return true;
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::get_snapshot() -> std::vector<u8> {
  std::unique_lock<std::mutex> lock(mtx);
  if (stopped.load() || !state) {
    return std::vector<u8>();
  }
  return state->snapshot();
}

/******************************************************************

                         Internal RPC Related

*******************************************************************/

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::request_vote(RequestVoteArgs args)
    -> RequestVoteReply {
  std::unique_lock<std::mutex> lock(mtx);

  RequestVoteReply reply;
  reply.term = current_term;
  reply.vote_granted = false;

  // reply false if candidate's term < my term
  if (args.term < current_term) {
    return reply;
  }

  // if candidate's term > my term,
  // update current term and convert to follower
  if (args.term > current_term) {
    current_term = args.term;
    role = RaftRole::Follower;
    leader_id = -1;
    voted_for = -1;
    log_storage->set_current_term(current_term);
    log_storage->set_voted_for(voted_for);
  }

  // require candidate's log is at least as up-to-date as my log
  int last_log_index = log_storage->last_log_index();
  int last_log_term = log_storage->last_log_term();
  bool log_up_to_date = (args.last_log_term > last_log_term) ||
                        (args.last_log_term == last_log_term &&
                         args.last_log_index >= last_log_index);
  if (log_up_to_date && (voted_for == -1 || voted_for == args.candidate_id)) {
    voted_for = args.candidate_id;
    reply.vote_granted = true;
    last_heartbeat = std::chrono::steady_clock::now();
    log_storage->set_voted_for(voted_for);
  }

  return reply;
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::handle_request_vote_reply(
    int target, const RequestVoteArgs arg, const RequestVoteReply reply) {
  std::unique_lock<std::mutex> lock(mtx);

  // if reply's term > current term, I can't be leader, convert to follower
  if (reply.term > current_term) {
    role = RaftRole::Follower;
    leader_id = -1;
    current_term = reply.term;
    voted_for = -1;
    votes_received = 0;
    last_heartbeat = std::chrono::steady_clock::now();
    log_storage->set_current_term(current_term);
    log_storage->set_voted_for(voted_for);
    return;
  }

  // only candidate cares about the reply
  if (role != RaftRole::Candidate) {
    return;
  }

  // if reply's term != current term, the reply is not for me
  if (arg.term != current_term) {
    return;
  }

  // if vote is not granted, do nothing
  if (!reply.vote_granted) {
    return;
  }

  // if vote is granted, count it
  votes_received += 1;

  // if votes received >= majority, become leader
  int majority = static_cast<int>(node_configs.size() / 2 + 1);
  if (votes_received >= majority) {
    role = RaftRole::Leader;
    leader_id = my_id;
    last_heartbeat = std::chrono::steady_clock::now();
    int last_log_index = log_storage->last_log_index();
    for (size_t i = 0; i < next_index.size(); ++i) {
      next_index[i] = last_log_index + 1;
      match_index[i] = 0;
    }
    match_index[my_id] = last_log_index;
  }
  return;
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::append_entries(
    RpcAppendEntriesArgs rpc_arg) -> AppendEntriesReply {
  auto args = transform_rpc_append_entries_args<Command>(rpc_arg);

  std::unique_lock<std::mutex> lock(mtx);
  int last_log_index = log_storage->last_log_index();
  AppendEntriesReply reply;
  reply.match_index = last_log_index;
  reply.conflict_index = last_log_index + 1;

  // term check: leader's term must >= my term
  if (args.term < current_term) {
    reply.success = false;
    reply.term = current_term;
    return reply;
  }

  // if leader's term > my term, update current term and convert to follower
  if (args.term > current_term) {
    role = RaftRole::Follower;
    current_term = args.term;
    voted_for = -1;
    log_storage->set_current_term(current_term);
    log_storage->set_voted_for(voted_for);
  }

  leader_id = args.leader_id;
  last_heartbeat = std::chrono::steady_clock::now();

  int snapshot_index = log_storage->snapshot_index();
  if (args.prev_log_index < snapshot_index) {
    reply.success = false;
    reply.term = current_term;
    reply.conflict_index = snapshot_index + 1;
    return reply;
  }

  // prev log check: my prev log must match leader's prev log
  if (args.prev_log_index > last_log_index) {
    reply.success = false;
    reply.term = current_term;
    reply.conflict_index = last_log_index + 1;
    return reply;
  }

  int prev_log_term = log_storage->term_at(args.prev_log_index);
  if (prev_log_term != args.prev_log_term) {
    int conflict_index = args.prev_log_index;
    int pre_conflict_term = log_storage->term_at(conflict_index - 1);
    while (conflict_index > 0 && pre_conflict_term == prev_log_term) {
      conflict_index--;
      pre_conflict_term = log_storage->term_at(conflict_index - 1);
    }
    reply.success = false;
    reply.term = current_term;
    reply.conflict_index = conflict_index;
    return reply;
  }

  // append new entries
  log_storage->truncate_from(args.prev_log_index + 1);
  for (const auto &entry : args.entries) {
    log_storage->append(entry.term, entry.command);
  }
  last_log_index = log_storage->last_log_index();

  // commit entries
  if (args.leader_commit > commit_index) {
    commit_index = std::min(args.leader_commit, last_log_index);
  }

  // set reply
  reply.success = true;
  reply.term = current_term;
  reply.match_index = args.prev_log_index + args.entries.size();
  reply.conflict_index = reply.match_index + 1;

  return reply;
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::handle_append_entries_reply(
    int node_id, const AppendEntriesArgs<Command> arg,
    const AppendEntriesReply reply) {
  std::unique_lock<std::mutex> lock(mtx);
  // only leader cares about the reply
  if (role != RaftRole::Leader) {
    return;
  }

  // term check: if reply's term > my term, convert to follower
  if (reply.term > current_term) {
    current_term = reply.term;
    role = RaftRole::Follower;
    leader_id = -1;
    voted_for = -1;
    votes_received = 0;
    last_heartbeat = std::chrono::steady_clock::now();
    log_storage->set_current_term(current_term);
    log_storage->set_voted_for(voted_for);
    return;
  }

  // prev_log check failed
  if (!reply.success) {
    if (node_id >= 0 && node_id < next_index.size()) {
      next_index[node_id] = std::max(1, reply.conflict_index);
    }
    return;
  }

  // update next_index and match_index
  match_index[node_id] = reply.match_index;
  next_index[node_id] = reply.match_index + 1;

  // try to commit entries
  int last_log_index = log_storage->last_log_index();
  int majority = static_cast<int>(node_configs.size() / 2 + 1);
  for (int idx = last_log_index; idx > commit_index; --idx) {
    int count = 0;
    for (size_t i = 0; i < match_index.size(); ++i) {
      int matched = match_index[i];
      if (static_cast<int>(i) == my_id) {
        matched = std::max(matched, last_log_index);
      }
      if (matched >= idx) {
        count++;
      }
    }
    if (count >= majority && log_storage->term_at(idx) == current_term) {
      commit_index = idx;
      break;
    }
  }
}

template <typename StateMachine, typename Command>
auto RaftNode<StateMachine, Command>::install_snapshot(InstallSnapshotArgs args)
    -> InstallSnapshotReply {
  InstallSnapshotReply reply;
  std::vector<u8> snapshot_blob;
  bool apply_snapshot = false;

  {
    std::unique_lock<std::mutex> lock(mtx);
    reply.term = current_term;
    reply.success = false;

    if (args.term < current_term) {
      return reply;
    }

    if (args.term > current_term) {
      current_term = args.term;
      role = RaftRole::Follower;
      leader_id = -1;
      voted_for = -1;
      votes_received = 0;
      log_storage->set_current_term(current_term);
      log_storage->set_voted_for(voted_for);
    }

    role = RaftRole::Follower;
    leader_id = args.leader_id;
    last_heartbeat = std::chrono::steady_clock::now();

    if (args.last_included_index <= log_storage->snapshot_index()) {
      reply.term = current_term;
      reply.success = true;
      return reply;
    }

    snapshot_blob = args.snapshot;
    log_storage->set_snapshot(args.last_included_index, args.last_included_term,
                              snapshot_blob);
    commit_index = std::max(commit_index, args.last_included_index);
    last_applied = std::max(last_applied, args.last_included_index);
    if (my_id >= 0 && my_id < static_cast<int>(match_index.size())) {
      match_index[my_id] = log_storage->last_log_index();
      next_index[my_id] = match_index[my_id] + 1;
    }

    reply.term = current_term;
    reply.success = true;
    apply_snapshot = true;
  }

  if (apply_snapshot && state) {
    state->apply_snapshot(snapshot_blob);
  }
  return reply;
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::handle_install_snapshot_reply(
    int node_id, const InstallSnapshotArgs arg,
    const InstallSnapshotReply reply) {
  std::unique_lock<std::mutex> lock(mtx);
  if (role != RaftRole::Leader) {
    return;
  }

  if (reply.term > current_term) {
    current_term = reply.term;
    role = RaftRole::Follower;
    leader_id = -1;
    voted_for = -1;
    votes_received = 0;
    last_heartbeat = std::chrono::steady_clock::now();
    log_storage->set_current_term(current_term);
    log_storage->set_voted_for(voted_for);
    return;
  }

  if (node_id < 0 || node_id >= static_cast<int>(next_index.size())) {
    return;
  }

  if (!reply.success) {
    next_index[node_id] =
        std::max(next_index[node_id], arg.last_included_index + 1);
    return;
  }

  match_index[node_id] = arg.last_included_index;
  next_index[node_id] = arg.last_included_index + 1;
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::send_request_vote(int target_id,
                                                        RequestVoteArgs arg) {
  std::unique_lock<std::mutex> clients_lock(clients_mtx);
  if (rpc_clients_map[target_id] == nullptr ||
      rpc_clients_map[target_id]->get_connection_state() !=
          rpc::client::connection_state::connected) {
    return;
  }

  auto res = rpc_clients_map[target_id]->call(RAFT_RPC_REQUEST_VOTE, arg);
  clients_lock.unlock();
  if (res.is_ok()) {
    handle_request_vote_reply(target_id, arg,
                              res.unwrap()->as<RequestVoteReply>());
  } else {
    // RPC fails
  }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::send_append_entries(
    int target_id, AppendEntriesArgs<Command> arg) {
  std::unique_lock<std::mutex> clients_lock(clients_mtx);
  if (rpc_clients_map[target_id] == nullptr ||
      rpc_clients_map[target_id]->get_connection_state() !=
          rpc::client::connection_state::connected) {
    return;
  }

  RpcAppendEntriesArgs rpc_arg = transform_append_entries_args(arg);
  auto res = rpc_clients_map[target_id]->call(RAFT_RPC_APPEND_ENTRY, rpc_arg);
  clients_lock.unlock();
  if (res.is_ok()) {
    handle_append_entries_reply(target_id, arg,
                                res.unwrap()->as<AppendEntriesReply>());
  } else {
    // RPC fails
  }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::send_install_snapshot(
    int target_id, InstallSnapshotArgs arg) {
  std::unique_lock<std::mutex> clients_lock(clients_mtx);
  if (rpc_clients_map[target_id] == nullptr ||
      rpc_clients_map[target_id]->get_connection_state() !=
          rpc::client::connection_state::connected) {
    return;
  }

  auto res = rpc_clients_map[target_id]->call(RAFT_RPC_INSTALL_SNAPSHOT, arg);
  clients_lock.unlock();
  if (res.is_ok()) {
    handle_install_snapshot_reply(target_id, arg,
                                  res.unwrap()->as<InstallSnapshotReply>());
  } else {
    // RPC fails
  }
}

/******************************************************************

                        Background Workers

*******************************************************************/

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::run_background_election() {
  // get a random election timeout duration
  auto random_timeout = []() {
    static thread_local std::mt19937 rng(
        std::chrono::steady_clock::now().time_since_epoch().count());
    std::uniform_int_distribution<int> dist(ElectionTimeoutMin,
                                            ElectionTimeoutMax);
    return std::chrono::milliseconds(dist(rng));
  };

  auto election_timeout = random_timeout();

  // wait for the election timeout and start election
  while (true) {
    if (is_stopped()) {
      return;
    }

    // sleep for a short duration to avoid busy waiting
    std::this_thread::sleep_for(
        std::chrono::milliseconds(BackgroundElectionInterval));
    std::unique_lock<std::mutex> lock(mtx);
    auto now = std::chrono::steady_clock::now();

    // only follower and candidate care about election timeout
    if (role == RaftRole::Leader) {
      last_heartbeat = now;
      election_timeout = random_timeout();
      lock.unlock();
      continue;
    }

    // wait until election timeout
    if (now - last_heartbeat < election_timeout) {
      lock.unlock();
      continue;
    }

    current_term += 1;
    role = RaftRole::Candidate; // convert to candidate
    voted_for = my_id;          // vote for self
    votes_received = 1;         // receive self vote
    leader_id = -1;             // no leader for now
    log_storage->set_current_term(current_term);
    log_storage->set_voted_for(voted_for);
    last_heartbeat = now;                // reset last rpc time
    election_timeout = random_timeout(); // get a new election timeout

    // send RequestVote RPCs to all other nodes
    RequestVoteArgs args;
    args.term = current_term;
    args.candidate_id = my_id;
    args.last_log_index = log_storage->last_log_index();
    args.last_log_term = log_storage->last_log_term();

    auto peers = node_configs;
    lock.unlock();

    for (const auto &cfg : peers) {
      auto node_id = cfg.node_id;
      if (node_id != my_id) {
        thread_pool->enqueue(&RaftNode::send_request_vote, this, node_id, args);
      }
    }
  }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::run_background_commit() {

  while (true) {
    if (is_stopped()) {
      return;
    }
    // replicate logs per replicate_interval
    std::this_thread::sleep_for(
        std::chrono::milliseconds(BackgroundCommitInterval));

    // prepare AppendEntries tasks
    typedef std::pair<int, AppendEntriesArgs<Command>> AppendTask;
    typedef std::pair<int, InstallSnapshotArgs> SnapshotTask;
    std::vector<AppendTask> append_tasks;
    std::vector<SnapshotTask> snapshot_tasks;
    {
      std::unique_lock<std::mutex> lock(mtx);
      // only leader can replicate logs
      if (role != RaftRole::Leader) {
        continue;
      }

      int last_log_index = log_storage->last_log_index();
      int snapshot_idx = log_storage->snapshot_index();
      int snapshot_term = log_storage->snapshot_term();
      std::vector<u8> snapshot_blob;
      bool snapshot_loaded = false;
      auto peers = node_configs;
      for (const auto &cfg : peers) {
        if (cfg.node_id == my_id) {
          continue;
        }

        int next_idx = next_index[cfg.node_id];
        if (next_idx <= snapshot_idx) {
          if (!snapshot_loaded) {
            snapshot_blob = log_storage->snapshot_data();
            snapshot_loaded = true;
          }
          InstallSnapshotArgs snap_args{};
          snap_args.term = current_term;
          snap_args.leader_id = my_id;
          snap_args.last_included_index = snapshot_idx;
          snap_args.last_included_term = snapshot_term;
          snap_args.snapshot = snapshot_blob;
          snapshot_tasks.emplace_back(cfg.node_id, std::move(snap_args));
          continue;
        }
        if (next_idx > last_log_index) {
          continue;
        }

        AppendEntriesArgs<Command> args;
        args.term = current_term;
        args.leader_id = my_id;
        args.leader_commit = commit_index;
        args.prev_log_index = next_idx - 1;
        args.prev_log_term = log_storage->term_at(args.prev_log_index);
        args.entries = log_storage->get_entries(next_idx, last_log_index);

        append_tasks.emplace_back(cfg.node_id, std::move(args));
      }
    }

    for (auto &task : snapshot_tasks) {
      auto id = task.first;
      auto args = task.second;
      thread_pool->enqueue(&RaftNode::send_install_snapshot, this, id, args);
    }

    // send AppendEntries tasks to followers
    for (auto &task : append_tasks) {
      auto id = task.first;
      auto args = task.second;
      thread_pool->enqueue(&RaftNode::send_append_entries, this, id, args);
    }
  }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::run_background_apply() {
  while (true) {
    if (is_stopped()) {
      return;
    }

    std::this_thread::sleep_for(
        std::chrono::milliseconds(BackgroundApplyInterval));

    std::vector<Command> commands;
    {
      std::unique_lock<std::mutex> lock(mtx);
      if (!state) {
        continue;
      }
      while (last_applied < commit_index) {
        LogEntry<Command> entry;
        if (!log_storage->entry_at(last_applied + 1, entry)) {
          break;
        }
        commands.push_back(entry.command);
        last_applied += 1;
      }
    }

    for (auto &cmd : commands) {
      state->apply_log(cmd);
    }
  }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::run_background_ping() {

  while (true) {
    if (is_stopped()) {
      return;
    }

    // send heartbeats per heartbeat_interval
    std::this_thread::sleep_for(
        std::chrono::milliseconds(BackgroundPingInterval));

    // only work for leader
    std::unique_lock<std::mutex> lock(mtx);
    if (role != RaftRole::Leader) {
      lock.unlock();
      continue;
    }

    // prepare AppendEntriesArgs
    AppendEntriesArgs<Command> args;
    args.term = current_term;
    args.leader_id = my_id;
    args.leader_commit = commit_index;
    args.prev_log_index = log_storage->last_log_index();
    args.prev_log_term = log_storage->last_log_term();

    auto peers = node_configs;
    lock.unlock();

    for (const auto &cfg : peers) {
      if (cfg.node_id != my_id) {
        thread_pool->enqueue(&RaftNode::send_append_entries, this, cfg.node_id,
                             args);
      }
    }
  }
}

/******************************************************************

                          Test Functions (must not edit)

*******************************************************************/

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::set_network(
    std::map<int, bool> &network_availability) {
  std::unique_lock<std::mutex> clients_lock(clients_mtx);

  /* turn off network */
  if (!network_availability[my_id]) {
    for (auto &&client : rpc_clients_map) {
      if (client.second != nullptr)
        client.second.reset();
    }

    return;
  }

  for (auto node_network : network_availability) {
    int node_id = node_network.first;
    bool node_status = node_network.second;

    if (node_status && rpc_clients_map[node_id] == nullptr) {
      RaftNodeConfig target_config;
      for (auto config : node_configs) {
        if (config.node_id == node_id)
          target_config = config;
      }

      rpc_clients_map[node_id] = std::make_unique<RpcClient>(
          target_config.ip_address, target_config.port, true);
    }

    if (!node_status && rpc_clients_map[node_id] != nullptr) {
      rpc_clients_map[node_id].reset();
    }
  }
}

template <typename StateMachine, typename Command>
void RaftNode<StateMachine, Command>::set_reliable(bool flag) {
  std::unique_lock<std::mutex> clients_lock(clients_mtx);
  for (auto &&client : rpc_clients_map) {
    if (client.second) {
      client.second->set_reliable(flag);
    }
  }
}

template <typename StateMachine, typename Command>
int RaftNode<StateMachine, Command>::get_list_state_log_num() {
  /* only applied to ListStateMachine*/
  std::unique_lock<std::mutex> lock(mtx);

  return state->num_append_logs;
}

template <typename StateMachine, typename Command>
int RaftNode<StateMachine, Command>::rpc_count() {
  int sum = 0;
  std::unique_lock<std::mutex> clients_lock(clients_mtx);

  for (auto &&client : rpc_clients_map) {
    if (client.second) {
      sum += client.second->count();
    }
  }

  return sum;
}

template <typename StateMachine, typename Command>
std::vector<u8> RaftNode<StateMachine, Command>::get_snapshot_direct() {
  if (is_stopped()) {
    return std::vector<u8>();
  }

  std::unique_lock<std::mutex> lock(mtx);

  return state->snapshot();
}

} // namespace chfs