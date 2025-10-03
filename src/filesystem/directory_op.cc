#include <algorithm>
#include <sstream>

#include "filesystem/directory_op.h"

namespace chfs {

/**
 * Some helper functions
 */
auto string_to_inode_id(std::string &data) -> inode_id_t {
  std::stringstream ss(data);
  inode_id_t inode;
  ss >> inode;
  return inode;
}

auto inode_id_to_string(inode_id_t id) -> std::string {
  std::stringstream ss;
  ss << id;
  return ss.str();
}

auto dir_list_to_string(const std::list<DirectoryEntry> &entries)
    -> std::string {
  std::ostringstream oss;
  usize cnt = 0;
  for (const auto &entry : entries) {
    oss << entry.name << ':' << entry.id;
    if (cnt < entries.size() - 1) {
      oss << '/';
    }
    cnt += 1;
  }
  return oss.str();
}

auto append_to_directory(std::string src, std::string filename, inode_id_t id)
    -> std::string {
  if (!src.empty() && src.back() != '/') {
    src += '/';
  }
  src += filename + ':' + inode_id_to_string(id);

  return src;
}

void parse_directory(std::string &src, std::list<DirectoryEntry> &list) {
  if (src.empty()) {
    return;
  }

  std::stringstream ss(src);
  std::string entry_str;

  // Split by '/'
  while (std::getline(ss, entry_str, '/')) {
    if (entry_str.empty()) {
      continue;
    }

    size_t colon_pos = entry_str.find(':');

    // Malformed entry, skip
    if (colon_pos == std::string::npos) {
      continue;
    }

    std::string name = entry_str.substr(0, colon_pos);
    std::string id_str = entry_str.substr(colon_pos + 1);

    if (!name.empty() && !id_str.empty()) {
      list.push_back({name, string_to_inode_id(id_str)});
    }
  }
}

auto rm_from_directory(std::string src, std::string filename) -> std::string {
  std::list<DirectoryEntry> entries;
  parse_directory(src, entries);

  entries.remove_if([&filename](const DirectoryEntry &entry) {
    return entry.name == filename;
  });

  return dir_list_to_string(entries);
}

auto read_directory(FileOperation *fs, inode_id_t id,
                    std::list<DirectoryEntry> &list) -> ChfsNullResult {
  auto read_res = fs->read_file(id);
  if (read_res.is_err()) {
    return ChfsNullResult(read_res.unwrap_error());
  }

  auto data = read_res.unwrap();
  std::string content(data.begin(), data.end());
  parse_directory(content, list);

  return KNullOk;
}

auto FileOperation::lookup(inode_id_t id, const char *name)
    -> ChfsResult<inode_id_t> {
  std::list<DirectoryEntry> list;

  auto read_res = read_directory(this, id, list);
  if (read_res.is_err()) {
    return ChfsResult<inode_id_t>(read_res.unwrap_error());
  }

  std::string target_name(name);
  for (const auto &entry : list) {
    if (entry.name == target_name) {
      return ChfsResult<inode_id_t>(entry.id);
    }
  }

  return ChfsResult<inode_id_t>(ErrorType::NotExist);
}

auto FileOperation::mk_helper(inode_id_t id, const char *name, InodeType type)
    -> ChfsResult<inode_id_t> {
  // 1. Check if `name` already exists in the parent.
  //    If already exist, return ErrorType::AlreadyExist.
  auto lookup_res = this->lookup(id, name);
  if (lookup_res.is_err() && lookup_res.unwrap_error() != ErrorType::NotExist) {
    return ChfsResult<inode_id_t>(lookup_res.unwrap_error());
  }
  if (lookup_res.is_ok()) {
    return ChfsResult<inode_id_t>(ErrorType::AlreadyExist);
  }

  // 2. Create the new inode.
  auto inode_res = this->alloc_inode(type);
  if (inode_res.is_err()) {
    return ChfsResult<inode_id_t>(inode_res.unwrap_error());
  }
  auto new_inode_id = inode_res.unwrap();

  // 3. Append the new entry to the parent directory.
  auto read_res = this->read_file(id);
  if (read_res.is_err()) {
    remove_file(new_inode_id);
    return ChfsResult<inode_id_t>(read_res.unwrap_error());
  }
  auto data = read_res.unwrap();
  std::string new_dir(data.begin(), data.end());
  new_dir = append_to_directory(new_dir, name, new_inode_id);
  std::vector<u8> new_dir_vec(new_dir.begin(), new_dir.end());

  auto write_res = write_file(id, new_dir_vec);
  if (write_res.is_err()) {
    return ChfsResult<inode_id_t>(write_res.unwrap_error());
  }

  return ChfsResult<inode_id_t>(new_inode_id);
}

auto FileOperation::unlink(inode_id_t parent, const char *name)
    -> ChfsNullResult {

  // TODO:
  // 1. Remove the file, you can use the function `remove_file`
  // 2. Remove the entry from the directory.
  // UNIMPLEMENTED();

  auto lookup_result = lookup(parent, name);
  if (lookup_result.is_err()) {
    return ChfsNullResult(lookup_result.unwrap_error());
  }
  remove_file(lookup_result.unwrap());
  // 2. Remove the entry from the directory.
  auto read_parent_result = read_file(parent);
  if (read_parent_result.is_err()) {
    std::cout << "ERROR: "
              << static_cast<int>(read_parent_result.unwrap_error()) << "  "
              << __LINE__ << std::endl;
    return ChfsNullResult(read_parent_result.unwrap_error());
  }
  auto previous_vec = read_parent_result.unwrap();
  auto previous_string = std::string(previous_vec.begin(), previous_vec.end());
  auto after_string = rm_from_directory(previous_string, name);
  auto write_parent_result = write_file(
      parent, std::vector<u8>(after_string.begin(), after_string.end()));
  if (write_parent_result.is_err()) {
    std::cout << "ERROR: "
              << static_cast<int>(read_parent_result.unwrap_error()) << "  "
              << __LINE__ << std::endl;
    return ChfsNullResult(write_parent_result.unwrap_error());
  }

  return KNullOk;
}

} // namespace chfs
