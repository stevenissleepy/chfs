#include <vector>

#include "common/bitmap.h"
#include "metadata/inode.h"
#include "metadata/manager.h"

namespace chfs {

/**
 * Transform a raw inode ID that index the table to a logic inode ID (and vice
 * verse) This prevents the inode ID with 0 to mix up with the invalid one
 */
#define RAW_2_LOGIC(i) (i + 1)
#define LOGIC_2_RAW(i) (i - 1)

InodeManager::InodeManager(std::shared_ptr<BlockManager> bm,
                           u64 max_inode_supported)
    : bm(bm) {
  // 1. calculate the number of bitmap blocks for the inodes
  auto inode_bits_per_block = bm->block_size() * KBitsPerByte;
  auto blocks_needed = max_inode_supported / inode_bits_per_block;

  // we align the bitmap to simplify bitmap calculations
  if (blocks_needed * inode_bits_per_block < max_inode_supported) {
    blocks_needed += 1;
  }
  this->n_bitmap_blocks = blocks_needed;

  // we may enlarge the max inode supported
  this->max_inode_supported = blocks_needed * KBitsPerByte * bm->block_size();

  // 2. initialize the inode table
  auto inode_per_block = bm->block_size() / sizeof(block_id_t);
  auto table_blocks = this->max_inode_supported / inode_per_block;
  if (table_blocks * inode_per_block < this->max_inode_supported) {
    table_blocks += 1;
  }
  this->n_table_blocks = table_blocks;

  // 3. clear the bitmap blocks and table blocks
  for (u64 i = 0; i < this->n_table_blocks; ++i) {
    bm->zero_block(i + 1); // 1: the super block
  }

  for (u64 i = 0; i < this->n_bitmap_blocks; ++i) {
    bm->zero_block(i + 1 + this->n_table_blocks);
  }
}

auto InodeManager::create_from_block_manager(std::shared_ptr<BlockManager> bm,
                                             u64 max_inode_supported)
    -> ChfsResult<InodeManager> {
  auto inode_bits_per_block = bm->block_size() * KBitsPerByte;
  auto n_bitmap_blocks = max_inode_supported / inode_bits_per_block;

  CHFS_VERIFY(n_bitmap_blocks * inode_bits_per_block == max_inode_supported,
              "Wrong max_inode_supported");

  auto inode_per_block = bm->block_size() / sizeof(block_id_t);
  auto table_blocks = max_inode_supported / inode_per_block;
  if (table_blocks * inode_per_block < max_inode_supported) {
    table_blocks += 1;
  }

  InodeManager res = {bm, max_inode_supported, table_blocks, n_bitmap_blocks};
  return ChfsResult<InodeManager>(res);
}

auto InodeManager::allocate_inode(InodeType type, block_id_t bid)
    -> ChfsResult<inode_id_t> {
  auto iter_res = BlockIterator::create(this->bm.get(), 1 + n_table_blocks,
                                        1 + n_table_blocks + n_bitmap_blocks);
  if (iter_res.is_err()) {
    return ChfsResult<inode_id_t>(iter_res.unwrap_error());
  }

  inode_id_t count = 0;

  // Find an available inode ID.
  for (auto iter = iter_res.unwrap(); iter.has_next();
       iter.next(bm->block_size()).unwrap(), count++) {
    auto data = iter.unsafe_get_value_ptr<u8>();
    auto bitmap = Bitmap(data, bm->block_size());
    auto free_idx = bitmap.find_first_free();

    if (free_idx) {
      // If there is an available inode ID.

      // Setup the bitmap.
      bitmap.set(free_idx.value());
      auto res = iter.flush_cur_block();
      if (res.is_err()) {
        return ChfsResult<inode_id_t>(res.unwrap_error());
      }

      // 1. Initialize the inode with the given type.
      std::vector<u8> buffer(bm->block_size());
      Inode inode(type, bm->block_size());
      inode.flush_to_buffer(buffer.data());

      auto write_res = bm->write_block(bid, buffer.data());
      if (write_res.is_err()) {
        return ChfsResult<inode_id_t>(write_res.unwrap_error());
      }

      // 2. Setup the inode table.
      auto inode_id =
          free_idx.value() + count * bm->block_size() * KBitsPerByte;
      auto set_res = this->set_table(inode_id, bid);
      if (set_res.is_err()) {
        return ChfsResult<inode_id_t>(set_res.unwrap_error());
      }

      // 3. Return the id of the allocated inode.
      return ChfsResult<inode_id_t>(RAW_2_LOGIC(inode_id));
    }
  }

  return ChfsResult<inode_id_t>(ErrorType::OUT_OF_RESOURCE);
}

auto InodeManager::set_table(inode_id_t idx, block_id_t bid) -> ChfsNullResult {
  bool invalid = false;
  invalid |= (idx >= max_inode_supported);
  invalid |= (bid >= bm->total_blocks());
  invalid |= (bid < n_table_blocks + n_bitmap_blocks && bid != KInvalidBlockID);
  if (invalid)
    return ChfsNullResult(ErrorType::INVALID_ARG);

  auto inode_per_block = bm->block_size() / sizeof(block_id_t);
  auto inode_block_id = RAW_2_LOGIC(idx / inode_per_block);
  auto inode_block_off = idx % inode_per_block;

  bm->write_partial_block(inode_block_id, reinterpret_cast<const u8 *>(&bid),
                          inode_block_off * sizeof(block_id_t),
                          sizeof(block_id_t));

  return KNullOk;
}

auto InodeManager::get(inode_id_t id) -> ChfsResult<block_id_t> {
  block_id_t res_block_id = 0;

  auto inode_id = LOGIC_2_RAW(id);
  if (inode_id >= max_inode_supported) {
    return ChfsResult<block_id_t>(ErrorType::INVALID_ARG);
  }

  auto inode_per_block = bm->block_size() / sizeof(block_id_t);
  auto inode_block_id = RAW_2_LOGIC(inode_id / inode_per_block);
  auto inode_block_off = inode_id % inode_per_block;

  std::vector<u8> buffer(bm->block_size());
  auto res = bm->read_block(inode_block_id, buffer.data());
  if (res.is_err()) {
    return ChfsResult<block_id_t>(res.unwrap_error());
  }

  auto offset = buffer.data() + inode_block_off * sizeof(block_id_t);
  memcpy(&res_block_id, offset, sizeof(block_id_t));
  return ChfsResult<block_id_t>(res_block_id);
}

auto InodeManager::free_inode_cnt() const -> ChfsResult<u64> {
  auto iter_res = BlockIterator::create(this->bm.get(), 1 + n_table_blocks,
                                        1 + n_table_blocks + n_bitmap_blocks);

  if (iter_res.is_err()) {
    return ChfsResult<u64>(iter_res.unwrap_error());
  }

  u64 count = 0;
  for (auto iter = iter_res.unwrap(); iter.has_next();) {
    auto data = iter.unsafe_get_value_ptr<u8>();
    auto bitmap = Bitmap(data, bm->block_size());

    count += bitmap.count_zeros();

    auto iter_res = iter.next(bm->block_size());
    if (iter_res.is_err()) {
      return ChfsResult<u64>(iter_res.unwrap_error());
    }
  }
  return ChfsResult<u64>(count);
}

auto InodeManager::get_attr(inode_id_t id) -> ChfsResult<FileAttr> {
  std::vector<u8> buffer(bm->block_size());
  auto res = this->read_inode(id, buffer);
  if (res.is_err()) {
    return ChfsResult<FileAttr>(res.unwrap_error());
  }
  Inode *inode_p = reinterpret_cast<Inode *>(buffer.data());
  return ChfsResult<FileAttr>(inode_p->inner_attr);
}

auto InodeManager::get_type(inode_id_t id) -> ChfsResult<InodeType> {
  std::vector<u8> buffer(bm->block_size());
  auto res = this->read_inode(id, buffer);
  if (res.is_err()) {
    return ChfsResult<InodeType>(res.unwrap_error());
  }
  Inode *inode_p = reinterpret_cast<Inode *>(buffer.data());
  return ChfsResult<InodeType>(inode_p->type);
}

auto InodeManager::get_type_attr(inode_id_t id)
    -> ChfsResult<std::pair<InodeType, FileAttr>> {
  std::vector<u8> buffer(bm->block_size());
  auto res = this->read_inode(id, buffer);
  if (res.is_err()) {
    return ChfsResult<std::pair<InodeType, FileAttr>>(res.unwrap_error());
  }
  Inode *inode_p = reinterpret_cast<Inode *>(buffer.data());
  return ChfsResult<std::pair<InodeType, FileAttr>>(
      std::make_pair(inode_p->type, inode_p->inner_attr));
}

// Note: the buffer must be as large as block size
auto InodeManager::read_inode(inode_id_t id, std::vector<u8> &buffer)
    -> ChfsResult<block_id_t> {
  if (id >= max_inode_supported - 1) {
    return ChfsResult<block_id_t>(ErrorType::INVALID_ARG);
  }

  // get inode block id
  auto get_res = this->get(id);
  if (get_res.is_err()) {
    return ChfsResult<block_id_t>(get_res.unwrap_error());
  }
  auto block_id = get_res.unwrap();
  if (block_id == KInvalidBlockID) {
    return ChfsResult<block_id_t>(ErrorType::INVALID_ARG);
  }

  // read inode block
  auto read_res = bm->read_block(block_id, buffer.data());
  if (read_res.is_err()) {
    return ChfsResult<block_id_t>(read_res.unwrap_error());
  }
  
  return ChfsResult<block_id_t>(block_id);
}

auto InodeManager::free_inode(inode_id_t id) -> ChfsNullResult {

  // simple pre-checks
  if (id >= max_inode_supported - 1) {
    return ChfsNullResult(ErrorType::INVALID_ARG);
  }

  // 1. Clear the inode table entry.
  auto inode_id = LOGIC_2_RAW(id);
  auto get_res = this->get(id);
  if (get_res.is_err()) {
    return ChfsNullResult(get_res.unwrap_error());
  }

  auto block_id = get_res.unwrap();
  if (block_id == KInvalidBlockID) {
    return ChfsNullResult(ErrorType::INVALID_ARG);
  }
  auto set_res = this->set_table(inode_id, KInvalidBlockID);
  if (set_res.is_err()) {
    return ChfsNullResult(set_res.unwrap_error());
  }

  // 2. Clear the inode bitmap.
  auto block_size_bit = bm->block_size() * KBitsPerByte;
  auto bitmap_block_id = 1 + n_table_blocks + inode_id / block_size_bit;
  auto bitmap_block_off = inode_id % block_size_bit;
  auto create_res = BlockIterator::create(this->bm.get(), bitmap_block_id,
                                          bitmap_block_id + 1);
  if (create_res.is_err()) {
    return ChfsNullResult(create_res.unwrap_error());
  }
  auto bitmap_ptr = create_res.unwrap().unsafe_get_value_ptr<u8>();
  Bitmap bitmap(bitmap_ptr, bm->block_size());
  bitmap.clear(bitmap_block_off);

  return KNullOk;
}

} // namespace chfs