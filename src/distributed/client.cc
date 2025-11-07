#include "distributed/client.h"
#include "common/macros.h"
#include "common/util.h"

namespace chfs {

ChfsClient::ChfsClient() : num_data_servers(0) {}

auto ChfsClient::reg_server(ServerType type, const std::string &address,
                            u16 port, bool reliable) -> ChfsNullResult {
  switch (type) {
  case ServerType::DATA_SERVER:
    num_data_servers += 1;
    data_servers_.insert({num_data_servers, std::make_shared<RpcClient>(
                                                address, port, reliable)});
    break;
  case ServerType::METADATA_SERVER:
    metadata_server_ = std::make_shared<RpcClient>(address, port, reliable);
    break;
  default:
    std::cerr << "Unknown Type" << std::endl;
    exit(1);
  }

  return KNullOk;
}

auto ChfsClient::mknode(FileType type, inode_id_t parent,
                        const std::string &name) -> ChfsResult<inode_id_t> {
  // create node on metadata server
  auto res =
      metadata_server_->call("mknode", static_cast<u8>(type), parent, name);
  if (res.is_err()) {
    return ChfsResult<inode_id_t>(res.unwrap_error());
  }

  // parse the result
  auto inode_id = res.unwrap()->as<inode_id_t>();
  if (inode_id == KInvalidInodeID) {
    return ChfsResult<inode_id_t>(ErrorType::INVALID);
  }

  return ChfsResult<inode_id_t>(inode_id);
}

auto ChfsClient::unlink(inode_id_t parent, std::string const &name)
    -> ChfsNullResult {
  // delete file from metadata server
  auto res = metadata_server_->call("unlink", parent, name);
  if (res.is_err()) {
    return res.unwrap_error();
  }

  // parse the result
  if (!res.unwrap()->as<bool>()) {
    return ErrorType::INVALID;
  }
  return KNullOk;
}

auto ChfsClient::lookup(inode_id_t parent, const std::string &name)
    -> ChfsResult<inode_id_t> {
  // get inode id from metadata server
  auto res = metadata_server_->call("lookup", parent, name);
  if (res.is_err()) {
    return ChfsResult<inode_id_t>(res.unwrap_error());
  }

  // parse the result
  auto inode_id = res.unwrap()->as<inode_id_t>();
  if (inode_id == KInvalidInodeID) {
    return ChfsResult<inode_id_t>(ErrorType::NotExist);
  }

  return ChfsResult<inode_id_t>(inode_id);
}

auto ChfsClient::readdir(inode_id_t id)
    -> ChfsResult<std::vector<std::pair<std::string, inode_id_t>>> {
  // get directory entries from metadata server
  auto res = metadata_server_->call("readdir", id);
  if (res.is_err()) {
    return ChfsResult<std::vector<std::pair<std::string, inode_id_t>>>(
        res.unwrap_error());
  }

  // parse the result
  auto entries =
      res.unwrap()->as<std::vector<std::pair<std::string, inode_id_t>>>();
  if (entries.empty()) {
    return ChfsResult<std::vector<std::pair<std::string, inode_id_t>>>(
        ErrorType::INVALID);
  }
  return ChfsResult<std::vector<std::pair<std::string, inode_id_t>>>(entries);
}

auto ChfsClient::get_type_attr(inode_id_t id)
    -> ChfsResult<std::pair<InodeType, FileAttr>> {
  // get inode type and attributes from metadata server
  auto res = metadata_server_->call("get_type_attr", id);
  if (res.is_err()) {
    return ChfsResult<std::pair<InodeType, FileAttr>>(res.unwrap_error());
  }

  // parse the result
  auto [size, atime, mtime, ctime, type] =
      res.unwrap()->as<std::tuple<u64, u64, u64, u64, u8>>();
  InodeType inode_type = static_cast<InodeType>(type);
  FileAttr attr;
  attr.size = size;
  attr.atime = atime;
  attr.mtime = mtime;
  attr.ctime = ctime;

  return ChfsResult<std::pair<InodeType, FileAttr>>({inode_type, attr});
}

auto ChfsClient::read_file(inode_id_t id, usize offset, usize size)
    -> ChfsResult<std::vector<u8>> {
  // get block map from metadata server
  auto get_res = get_block_map(id);
  if (get_res.is_err()) {
    return ChfsResult<std::vector<u8>>(get_res.unwrap_error());
  }
  auto blockmaps = get_res.unwrap();
  if (blockmaps.empty()) {
    return ChfsResult<std::vector<u8>>(ErrorType::INVALID);
  }

  // read the data from data servers
  std::vector<u8> data;
  for (auto &[block_id, mac_id, version] : blockmaps) {
    auto cli = data_servers_[mac_id];
    auto res = cli->call("read_data", block_id, 0, DiskBlockSize, version);
    if (res.is_err()) {
      return ChfsResult<std::vector<u8>>(res.unwrap_error());
    }

    auto block_data = res.unwrap()->as<std::vector<u8>>();
    data.insert(data.end(), block_data.begin(), block_data.end());
  }
  if (data.size() < offset + size) {
    return ChfsResult<std::vector<u8>>(ErrorType::INVALID);
  }

  // extract the required portion
  return ChfsResult<std::vector<u8>>(
      std::vector<u8>(data.begin() + offset, data.begin() + offset + size));
}

auto ChfsClient::write_file(inode_id_t id, usize offset, std::vector<u8> data)
    -> ChfsNullResult {
  // get block map from metadata server
  auto get_res = get_block_map(id);
  if (get_res.is_err()) {
    return ChfsNullResult(get_res.unwrap_error());
  }
  auto blockmaps = get_res.unwrap();

  // allocate new blocks if needed
  auto block_size = DiskBlockSize;
  auto old_block_num = blockmaps.size();
  auto new_file_sz = offset + data.size();
  auto new_block_num = (new_file_sz + block_size - 1) / block_size;

  for (auto i = old_block_num; i < new_block_num; ++i) {
    auto alloc_res = alloc_block(id);
    if (alloc_res.is_err()) {
      return ChfsNullResult(alloc_res.unwrap_error());
    }
    auto new_block_info = alloc_res.unwrap();
    blockmaps.push_back(new_block_info);
  }

  // write data to blocks
  usize data_written = 0;
  while (data_written < data.size()) {
    // Determine current block and offset
    usize current_pos = offset + data_written;
    usize block_idx = current_pos / block_size;
    usize offset_in_block = current_pos % block_size;

    // Determine how much to write in this chunk
    usize data_remaining = data.size() - data_written;
    usize block_space_remaining = block_size - offset_in_block;
    usize len_to_write = std::min(data_remaining, block_space_remaining);
    std::vector<u8> chunk(data.begin() + data_written,
                          data.begin() + data_written + len_to_write);

    // write block
    auto write_res = write_block(blockmaps[block_idx], offset_in_block, chunk);
    if (write_res.is_err()) {
      return ChfsNullResult(write_res.unwrap_error());
    }

    data_written += len_to_write;
  }

  return KNullOk;
}

auto ChfsClient::free_file_block(inode_id_t id, block_id_t block_id,
                                 mac_id_t mac_id) -> ChfsNullResult {
  // free block on metadata server
  auto res = metadata_server_->call("free_block", id, block_id, mac_id);
  if (res.is_err()) {
    auto error_code = res.unwrap_error();
    return ChfsNullResult(error_code);
  }

  // parse the result
  if (!res.unwrap()->as<bool>()) {
    auto error_code = ErrorType::NotExist;
    return ChfsNullResult(error_code);
  }
  return KNullOk;
}

/* utility functions */
auto ChfsClient::get_block_map(inode_id_t id)
    -> ChfsResult<std::vector<BlockInfo>> {
  // get block map from metadata server
  auto res = metadata_server_->call("get_block_map", id);
  if (res.is_err()) {
    return ChfsResult<std::vector<BlockInfo>>(res.unwrap_error());
  }

  // parse the result
  auto blockmaps = res.unwrap()->as<std::vector<BlockInfo>>();
  return ChfsResult<std::vector<BlockInfo>>(blockmaps);
}

auto ChfsClient::alloc_block(inode_id_t id) -> ChfsResult<BlockInfo> {
  // allocate block from metadata server
  auto res = metadata_server_->call("alloc_block", id);
  if (res.is_err()) {
    return ChfsResult<BlockInfo>(res.unwrap_error());
  }

  // parse the result
  auto block_info = res.unwrap()->as<BlockInfo>();
  return ChfsResult<BlockInfo>(block_info);
}

auto ChfsClient::write_block(BlockInfo block_info, usize offset,
                             std::vector<u8> &data) -> ChfsNullResult {
  auto [block_id, mac_id, _] = block_info;
  auto cli = data_servers_[mac_id];
  auto res = cli->call("write_data", block_id, offset, data);
  if (res.is_err()) {
    return ChfsNullResult(res.unwrap_error());
  }

  return KNullOk;
}

} // namespace chfs