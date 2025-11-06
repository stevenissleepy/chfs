#include "distributed/dataserver.h"
#include "common/util.h"

namespace chfs {

auto DataServer::initialize(std::string const &data_path) {
  /**
   * At first check whether the file exists or not.
   * If so, which means the distributed chfs has
   * already been initialized and can be rebuilt from
   * existing data.
   */
  bool is_initialized = is_file_exist(data_path);

  auto bm = std::shared_ptr<BlockManager>(
      new BlockManager(data_path, KDefaultBlockCnt));
  if (is_initialized) {
    block_allocator_ = std::make_shared<BlockAllocator>(bm, 0, false);
  } else {
    // We need to reserve some blocks for storing the version of each block
    block_allocator_ =
        std::shared_ptr<BlockAllocator>(new BlockAllocator(bm, 0, true));
  }

  // Initialize the RPC server and bind all handlers
  server_->bind("read_data", [this](block_id_t block_id, usize offset,
                                    usize len, version_t version) {
    return this->read_data(block_id, offset, len, version);
  });
  server_->bind("write_data", [this](block_id_t block_id, usize offset,
                                     std::vector<u8> &buffer) {
    return this->write_data(block_id, offset, buffer);
  });
  server_->bind("alloc_block", [this]() { return this->alloc_block(); });
  server_->bind("free_block", [this](block_id_t block_id) {
    return this->free_block(block_id);
  });

  // Launch the rpc server to listen for requests
  server_->run(true, num_worker_threads);
}

DataServer::DataServer(u16 port, const std::string &data_path)
    : server_(std::make_unique<RpcServer>(port)) {
  initialize(data_path);
}

DataServer::DataServer(std::string const &address, u16 port,
                       const std::string &data_path)
    : server_(std::make_unique<RpcServer>(address, port)) {
  initialize(data_path);
}

DataServer::~DataServer() { server_.reset(); }

auto DataServer::read_data(block_id_t block_id, usize offset, usize len,
                           version_t version) -> std::vector<u8> {

  // read the version of the block first
  auto block_size = block_allocator_->bm->block_size();
  auto buffer = new u8[block_size];
  auto read_res = block_allocator_->bm->read_block(1, buffer);
  if (read_res.is_err()) {
    delete[] buffer;
    return {};
  }

  // validate the version
  auto block_version =
      *reinterpret_cast<version_t *>(buffer + block_id * sizeof(version_t));
  if (block_version != version) {
    delete[] buffer;
    return {};
  }

  // read the actual data
  read_res = block_allocator_->bm->read_block(block_id, buffer);
  if (read_res.is_err()) {
    delete[] buffer;
    return {};
  }

  std::vector<u8> data(buffer + offset, buffer + offset + len);
  delete[] buffer;
  return data;
}

auto DataServer::write_data(block_id_t block_id, usize offset,
                            std::vector<u8> &buffer) -> bool {

  auto write_res = block_allocator_->bm->write_partial_block(
      block_id, buffer.data(), offset, buffer.size());
  if (write_res.is_err()) {
    return false;
  }

  return true;
}

auto DataServer::alloc_block() -> std::pair<block_id_t, version_t> {
  // allocate a block
  auto alloc_res = block_allocator_->allocate();
  if (alloc_res.is_err()) {
    return {};
  }
  auto block_id = alloc_res.unwrap();

  // read the version info
  auto block_size = block_allocator_->bm->block_size();
  auto buffer = new u8[block_size];
  auto read_res = block_allocator_->bm->read_block(1, buffer);
  if (read_res.is_err()) {
    delete[] buffer;
    return {};
  }

  // update the version info
  auto block_version =
      *reinterpret_cast<version_t *>(buffer + block_id * sizeof(version_t));
  block_version += 1;
  auto version = reinterpret_cast<const u8 *>(&block_version);

  // write back the updated version info
  auto write_res = block_allocator_->bm->write_partial_block(
      1, version, block_id * sizeof(version_t), sizeof(version_t));
  if (write_res.is_err()) {
    delete[] buffer;
    return {};
  }

  delete[] buffer;
  return {block_id, block_version};
}

auto DataServer::free_block(block_id_t block_id) -> bool {
  // read the version info
  auto block_size = block_allocator_->bm->block_size();
  auto buffer = new u8[block_size];
  auto read_res = block_allocator_->bm->read_block(1, buffer);
  if (read_res.is_err()) {
    delete[] buffer;
    return false;
  }

  // update the version info
  auto block_version =
      *reinterpret_cast<version_t *>(buffer + block_id * sizeof(version_t));
  block_version += 1;
  auto version = reinterpret_cast<const u8 *>(&block_version);

  // delete the block from allocator
  auto free_res = block_allocator_->deallocate(block_id);
  if (free_res.is_err()) {
    delete[] buffer;
    return false;
  }

  // write back the updated version info
  auto write_res = block_allocator_->bm->write_partial_block(
      1, version, block_id * sizeof(version_t), sizeof(version_t));
  if (write_res.is_err()) {
    delete[] buffer;
    return false;
  }

  delete[] buffer;
  return true;
}
} // namespace chfs