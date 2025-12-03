#include "distributed/metadata_server.h"
#include "common/util.h"
#include "filesystem/directory_op.h"
#include <fstream>

namespace chfs {

inline auto MetadataServer::bind_handlers() {
  server_->bind("mknode",
                [this](u8 type, inode_id_t parent, std::string const &name) {
                  return this->mknode(type, parent, name);
                });
  server_->bind("unlink", [this](inode_id_t parent, std::string const &name) {
    return this->unlink(parent, name);
  });
  server_->bind("lookup", [this](inode_id_t parent, std::string const &name) {
    return this->lookup(parent, name);
  });
  server_->bind("get_block_map",
                [this](inode_id_t id) { return this->get_block_map(id); });
  server_->bind("alloc_block",
                [this](inode_id_t id) { return this->allocate_block(id); });
  server_->bind("free_block",
                [this](inode_id_t id, block_id_t block, mac_id_t machine_id) {
                  return this->free_block(id, block, machine_id);
                });
  server_->bind("readdir", [this](inode_id_t id) { return this->readdir(id); });
  server_->bind("get_type_attr",
                [this](inode_id_t id) { return this->get_type_attr(id); });
}

inline auto MetadataServer::init_fs(const std::string &data_path) {
  /**
   * Check whether the metadata exists or not.
   * If exists, we wouldn't create one from scratch.
   */
  bool is_initialed = is_file_exist(data_path);

  auto block_manager = std::shared_ptr<BlockManager>(nullptr);
  if (is_log_enabled_) {
    block_manager =
        std::make_shared<BlockManager>(data_path, KDefaultBlockCnt, true);
  } else {
    block_manager = std::make_shared<BlockManager>(data_path, KDefaultBlockCnt);
  }

  CHFS_ASSERT(block_manager != nullptr, "Cannot create block manager.");

  if (is_initialed) {
    auto origin_res = FileOperation::create_from_raw(block_manager);
    std::cout << "Restarting..." << std::endl;
    if (origin_res.is_err()) {
      std::cerr << "Original FS is bad, please remove files manually."
                << std::endl;
      exit(1);
    }

    operation_ = origin_res.unwrap();
  } else {
    operation_ = std::make_shared<FileOperation>(block_manager,
                                                 DistributedMaxInodeSupported);
    std::cout << "We should init one new FS..." << std::endl;
    /**
     * If the filesystem on metadata server is not initialized, create
     * a root directory.
     */
    auto init_res = operation_->alloc_inode(InodeType::Directory);
    if (init_res.is_err()) {
      std::cerr << "Cannot allocate inode for root directory." << std::endl;
      exit(1);
    }

    CHFS_ASSERT(init_res.unwrap() == 1, "Bad initialization on root dir.");
  }

  running = false;
  num_data_servers =
      0; // Default no data server. Need to call `reg_server` to add.

  if (is_log_enabled_) {
    if (may_failed_)
      operation_->block_manager_->set_may_fail(true);
    commit_log = std::make_shared<CommitLog>(operation_->block_manager_,
                                             is_checkpoint_enabled_);
  }

  bind_handlers();

  /**
   * The metadata server wouldn't start immediately after construction.
   * It should be launched after all the data servers are registered.
   */
}

MetadataServer::MetadataServer(u16 port, const std::string &data_path,
                               bool is_log_enabled, bool is_checkpoint_enabled,
                               bool may_failed)
    : is_log_enabled_(is_log_enabled), may_failed_(may_failed),
      is_checkpoint_enabled_(is_checkpoint_enabled) {
  server_ = std::make_unique<RpcServer>(port);
  init_fs(data_path);
  if (is_log_enabled_) {
    commit_log = std::make_shared<CommitLog>(operation_->block_manager_,
                                             is_checkpoint_enabled);
  }
}

MetadataServer::MetadataServer(std::string const &address, u16 port,
                               const std::string &data_path,
                               bool is_log_enabled, bool is_checkpoint_enabled,
                               bool may_failed)
    : is_log_enabled_(is_log_enabled), may_failed_(may_failed),
      is_checkpoint_enabled_(is_checkpoint_enabled) {
  server_ = std::make_unique<RpcServer>(address, port);
  init_fs(data_path);
  if (is_log_enabled_) {
    commit_log = std::make_shared<CommitLog>(operation_->block_manager_,
                                             is_checkpoint_enabled);
  }
}

auto MetadataServer::read_inode_block(inode_id_t id, u8 *buffer) -> bool {
  // get the inode block id
  auto get_res = operation_->inode_manager_->get(id);
  if (get_res.is_err()) {
    return false;
  }
  auto block_id = get_res.unwrap();
  if (block_id == KInvalidBlockID) {
    return false;
  }

  // read the inode block
  auto read_res = operation_->block_manager_->read_block(block_id, buffer);
  if (read_res.is_err()) {
    return false;
  }

  return true;
}

auto MetadataServer::write_inode_block(inode_id_t id, u8 *buffer) -> bool {
  // get the inode block id
  auto get_res = operation_->inode_manager_->get(id);
  if (get_res.is_err()) {
    return false;
  }
  auto block_id = get_res.unwrap();
  if (block_id == KInvalidBlockID) {
    return false;
  }

  // write the inode block
  auto write_res = operation_->block_manager_->write_block(block_id, buffer);
  if (write_res.is_err()) {
    return false;
  }

  return true;
}

auto MetadataServer::mknode(u8 type, inode_id_t parent, const std::string &name)
    -> inode_id_t {

  // directory type
  if (type == DirectoryType) {
    std::lock_guard<std::mutex> lock(inode_mutex_);
    auto create_res = operation_->mkdir(parent, name.data());
    if (create_res.is_err()) {
      return KInvalidInodeID;
    }

    if (may_failed_) {
      return KInvalidBlockID;
    }

    return create_res.unwrap();
  }

  // regular file type
  if (type == RegularFileType) {
    std::lock_guard<std::mutex> lock(inode_mutex_);
    auto create_res = operation_->mkfile(parent, name.data());
    if (create_res.is_err()) {
      return KInvalidInodeID;
    }

    return create_res.unwrap();
  }

  return KInvalidInodeID;
}

auto MetadataServer::unlink(inode_id_t parent, const std::string &name)
    -> bool {
  // lookup the inode
  std::lock_guard<std::mutex> lock(inode_mutex_);
  auto inode_id = this->lookup(parent, name.data());
  if (inode_id == KInvalidInodeID) {
    return false;
  }

  // free the blocks by rpc
  auto block_map = get_block_map(inode_id);
  for (const auto &[block_id, client_mac, version] : block_map) {
    auto client = clients_.at(client_mac);
    auto response = client->call("free_block", block_id);
    if (response.is_err() || !response.unwrap()->as<bool>()) {
      return false;
    }
  }

  // remove the inode in metadata server
  this->operation_->unlink(parent, name.data());

  // this->operation_->inode_manager_->free_inode(inode_id);

  // // remove the entry in parent directory
  // std::list<DirectoryEntry> entries;
  // auto read_res = chfs::read_directory(this->operation_.get(), parent,
  // entries); if (read_res.is_err()) {
  //   return false;
  // }
  // auto previous_dir = chfs::dir_list_to_string(entries);
  // auto new_dir = chfs::rm_from_directory(previous_dir, name);
  // auto new_dir_bin = std::vector<u8>(new_dir.begin(), new_dir.end());
  // auto write_res = this->operation_->write_file(parent, new_dir_bin);
  // if (write_res.is_err()) {
  //   return false;
  // }

  return true;
}

auto MetadataServer::lookup(inode_id_t parent, const std::string &name)
    -> inode_id_t {

  auto lookup_res = operation_->lookup(parent, name.data());
  if (lookup_res.is_err()) {
    return KInvalidInodeID;
  }

  return lookup_res.unwrap();
}

auto MetadataServer::get_block_map(inode_id_t id) -> std::vector<BlockInfo> {

  // read the inode block
  auto block_size = operation_->block_manager_->block_size();
  u8 *buffer = new u8[block_size];
  if (!read_inode_block(id, buffer)) {
    delete[] buffer;
    return {};
  }
  auto inode_ptr = reinterpret_cast<Inode *>(buffer);

  // get the block map
  std::vector<BlockInfo> block_map;
  for (uint i = 0; i < inode_ptr->get_nblocks(); i = i + 2) {
    auto block_id = inode_ptr->blocks[i];
    auto mac_id = inode_ptr->blocks[i + 1];
    if (block_id == KInvalidBlockID) {
      break;
    }

    auto cli = clients_[mac_id];
    auto response = cli->call("get_block_version", block_id);
    if (response.is_err()) {
      break;
    }

    auto version = response.unwrap()->as<version_t>();
    block_map.push_back(BlockInfo(inode_ptr->blocks[i], mac_id, version));
  }

  delete[] buffer;
  return block_map;
}

auto MetadataServer::allocate_block(inode_id_t id) -> BlockInfo {

  std::lock_guard<std::mutex> lock(inode_mutex_);

  // read the inode block
  auto block_size = operation_->block_manager_->block_size();
  u8 *buffer = new u8[block_size];
  if (!read_inode_block(id, buffer)) {
    delete[] buffer;
    return BlockInfo(KInvalidBlockID, 0, 0);
  }
  auto inode_ptr = reinterpret_cast<Inode *>(buffer);

  // find the position to store the new block id
  usize idx = 0;
  auto nblocks = inode_ptr->get_nblocks();
  while (idx < nblocks && inode_ptr->blocks[idx] != KInvalidBlockID)
    idx += 2;
  if (idx + 1 >= nblocks) {
    delete[] buffer;
    return BlockInfo(KInvalidBlockID, 0, 0);
  }

  // randomly select a data server
  std::vector<mac_id_t> mac_ids;
  for (const auto &p : clients_)
    mac_ids.push_back(p.first);
  auto rand_num = generator.rand(0, mac_ids.size() - 1);
  auto mac_id = mac_ids[rand_num];

  // allocate a new block on the selected data server
  auto client = clients_.at(mac_id);
  auto response = client->call("alloc_block");
  if (response.is_err()) {
    delete[] buffer;
    return BlockInfo(KInvalidBlockID, 0, 0);
  }
  auto [block_id, version] =
      response.unwrap()->as<std::pair<chfs::block_id_t, chfs::version_t>>();

  // update the inode block
  inode_ptr->blocks[idx] = block_id;
  inode_ptr->blocks[idx + 1] = mac_id;
  inode_ptr->set_size(
      std::max(inode_ptr->get_size(),
               static_cast<u64>(idx / 2 + 1) * static_cast<u64>(block_size)));
  auto write_res = write_inode_block(id, buffer);
  if (!write_res) {
    delete[] buffer;
    return BlockInfo(KInvalidBlockID, 0, 0);
  }

  delete[] buffer;
  return BlockInfo(block_id, mac_id, version);
}

auto MetadataServer::free_block(inode_id_t id, block_id_t block_id,
                                mac_id_t machine_id) -> bool {
  // check if the parameters are valid
  if (id > operation_->inode_manager_->get_max_inode_supported() ||
      block_id == KInvalidBlockID) {
    return false;
  }

  std::lock_guard<std::mutex> lock(inode_mutex_);

  // read the inode block
  auto block_size = operation_->block_manager_->block_size();
  u8 *buffer = new u8[block_size];
  if (!read_inode_block(id, buffer)) {
    delete[] buffer;
    return false;
  }
  auto inode_ptr = reinterpret_cast<Inode *>(buffer);

  // find the block in inode
  usize idx = 0;
  auto nblocks = inode_ptr->get_nblocks();
  while (idx < nblocks && inode_ptr->blocks[idx] != KInvalidBlockID) {
    if (inode_ptr->blocks[idx] == block_id &&
        inode_ptr->blocks[idx + 1] == machine_id) {
      break;
    }
    idx += 2;
  }
  if (inode_ptr->blocks[idx] != block_id ||
      inode_ptr->blocks[idx + 1] != machine_id) {
    delete[] buffer;
    return false;
  }

  // free the block in data server
  auto client = clients_.at(machine_id);
  auto response = client->call("free_block", block_id);
  if (response.is_err() || response.unwrap()->as<bool>() == false) {
    delete[] buffer;
    return false;
  }

  // remove the block from inode block table
  usize j = idx;
  while (j + 2 < nblocks && inode_ptr->blocks[j + 2] != KInvalidBlockID) {
    inode_ptr->blocks[j] = inode_ptr->blocks[j + 2];
    inode_ptr->blocks[j + 1] = inode_ptr->blocks[j + 3];
    j += 2;
  }
  inode_ptr->blocks[j] = KInvalidBlockID;
  inode_ptr->blocks[j + 1] = KInvalidBlockID;
  auto write_res = write_inode_block(id, buffer);
  if (!write_res) {
    delete[] buffer;
    return false;
  }

  delete[] buffer;
  return true;
}

auto MetadataServer::readdir(inode_id_t node)
    -> std::vector<std::pair<std::string, inode_id_t>> {
  // Read the directory entries
  std::list<DirectoryEntry> entries;
  auto read_res = chfs::read_directory(this->operation_.get(), node, entries);
  if (read_res.is_err()) {
    return {};
  }

  // Convert to vector of pairs
  std::vector<std::pair<std::string, inode_id_t>> result;
  for (const auto &entry : entries) {
    result.emplace_back(entry.name, entry.id);
  }

  return result;
}

auto MetadataServer::get_type_attr(inode_id_t id)
    -> std::tuple<u64, u64, u64, u64, u8> {

  // read the inode block
  auto block_size = operation_->block_manager_->block_size();
  u8 *buffer = new u8[block_size];
  if (!read_inode_block(id, buffer)) {
    delete[] buffer;
    return {};
  }
  auto inode_ptr = reinterpret_cast<Inode *>(buffer);

  // get the type and attributes
  auto type = static_cast<u8>(inode_ptr->get_type());
  auto attr = inode_ptr->get_attr();
  delete[] buffer;
  return {attr.size, attr.atime, attr.mtime, attr.ctime, type};
}

auto MetadataServer::reg_server(const std::string &address, u16 port,
                                bool reliable) -> bool {
  num_data_servers += 1;
  auto cli = std::make_shared<RpcClient>(address, port, reliable);
  clients_.insert(std::make_pair(num_data_servers, cli));

  return true;
}

auto MetadataServer::run() -> bool {
  if (running)
    return false;

  // Currently we only support async start
  server_->run(true, num_worker_threads);
  running = true;
  return true;
}

} // namespace chfs