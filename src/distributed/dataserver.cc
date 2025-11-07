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
    // calculate how many blocks are needed to store version info
    first_version_block_id = 0;
    auto ver_entry_sz = sizeof(version_t);
    auto ver_per_block = bm->block_size() / ver_entry_sz;
    auto version_info_blocks_num = bm->total_blocks() / ver_per_block;

    // reverse some blocks for version info storage
    auto first_bimap_block_id = version_info_blocks_num;
    block_allocator_ =
        std::make_shared<BlockAllocator>(bm, first_bimap_block_id, false);

    // calculate the first data block id
    first_data_block_id =
        first_bimap_block_id + block_allocator_->total_bitmap_block();
  }

  else {
    // calculate how many blocks are needed to store version info
    first_version_block_id = 0;
    auto ver_entry_sz = sizeof(version_t);
    auto ver_per_block = bm->block_size() / ver_entry_sz;
    auto version_info_blocks_num = bm->total_blocks() / ver_per_block;

    // reserve some blocks for version info storage
    auto first_bimap_block_id = version_info_blocks_num;
    block_allocator_ = std::shared_ptr<BlockAllocator>(
        new BlockAllocator(bm, first_bimap_block_id, true));

    // calculate the first data block id
    first_data_block_id =
        first_bimap_block_id + block_allocator_->total_bitmap_block();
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
  auto get_res = get_block_version(block_id);
  if (get_res.is_err()) {
    delete[] buffer;
    return {};
  }
  auto block_version = get_res.unwrap();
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

  // get the version info
  auto get_res = get_block_version(block_id);
  if (get_res.is_err()) {
    return {};
  }
  auto block_version = get_res.unwrap();
  
  // update the version info
  block_version += 1;
  auto update_res = update_block_version(block_id, block_version);
  if (update_res.is_err()) {
    return {};
  }

  return {block_id, block_version};
}

auto DataServer::free_block(block_id_t block_id) -> bool {
  // read the version info
  auto get_res = get_block_version(block_id);
  if (get_res.is_err()) {
    return false;
  }
  auto block_version = get_res.unwrap();

  // delete the block from allocator
  auto free_res = block_allocator_->deallocate(block_id);
  if (free_res.is_err()) {
    return false;
  }

  // update the version info
  block_version += 1;
  auto update_res = update_block_version(block_id, block_version);
  if (update_res.is_err()) {
    return false;
  }

  return true;
}

auto DataServer::get_block_version(block_id_t block_id)
    -> ChfsResult<version_t> {
  auto bm = block_allocator_->bm;
  auto block_size = bm->block_size();
  const usize ver_entry_sz = sizeof(version_t);
  const usize ver_per_block = block_size / ver_entry_sz;

  // 读取包含该 entry 的 version block
  usize idx = static_cast<usize>(block_id - first_data_block_id);
  block_id_t ver_block_idx = static_cast<block_id_t>(idx / ver_per_block);
  block_id_t ver_blk_id =
      static_cast<block_id_t>(first_version_block_id + ver_block_idx);

  std::vector<u8> buf(block_size);
  auto read_res = bm->read_block(ver_blk_id, buf.data());
  if (read_res.is_err()) {
    return ChfsResult<version_t>(read_res.unwrap_error());
  }

  // 从 block 中按 offset 安全读取 version
  version_t version = 0;
  usize inner_idx = idx % ver_per_block;
  std::memcpy(&version, buf.data() + inner_idx * ver_entry_sz, ver_entry_sz);

  return ChfsResult<version_t>(version);
}

auto DataServer::update_block_version(block_id_t block_id, version_t version)
    -> ChfsNullResult {
  auto bm = block_allocator_->bm;
  auto block_size = bm->block_size();
  const usize ver_entry_sz = sizeof(version_t);
  const usize ver_per_block = block_size / ver_entry_sz;

  // 读取包含该 entry 的 version block
  usize idx = static_cast<usize>(block_id - first_data_block_id);
  block_id_t ver_block_idx = static_cast<block_id_t>(idx / ver_per_block);
  block_id_t ver_blk_id =
      static_cast<block_id_t>(first_version_block_id + ver_block_idx);

  std::vector<u8> buf(block_size);
  auto read_res = bm->read_block(ver_blk_id, buf.data());
  if (read_res.is_err()) {
    return ChfsNullResult(read_res.unwrap_error());
  }

  // 更新 block 中的 version entry
  usize inner_idx = idx % ver_per_block;
  std::memcpy(buf.data() + inner_idx * ver_entry_sz, &version, ver_entry_sz);

  // 写回更新后的 version block
  auto write_res = bm->write_block(ver_blk_id, buf.data());
  if (write_res.is_err()) {
    return ChfsNullResult(write_res.unwrap_error());
  }

  return KNullOk;
}

} // namespace chfs