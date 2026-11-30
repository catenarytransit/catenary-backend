#pragma once

// ASTER interchange version 1. These are wire records, not OSR ABI objects.
// The Rust importer validates every reference before constructing the mmap CSR.
#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <vector>

namespace aster {

// Shared mixed-cycling permissions. Low bits retain each record's original
// meaning (arc direction / segment matching). These bits never change the
// strict native foot or bicycle adjacency/costs exported for comparison.
inline constexpr std::uint32_t kPushAllowed = 1U << 8U;
inline constexpr std::uint32_t kRideAllowed = 1U << 9U;
inline constexpr std::uint32_t kDismountRequired = 1U << 10U;
inline constexpr std::uint32_t kFootAccessible = 1U << 11U;
inline constexpr std::uint32_t kCyclingPolicyMask =
    kPushAllowed | kRideAllowed | kDismountRequired | kFootAccessible;

static_assert(std::endian::native == std::endian::little,
              "ASTER interchange writers require little-endian hosts");
static_assert(sizeof(double) == 8 && std::numeric_limits<double>::is_iec559);

struct node_record {
  double lat, lon;
  std::uint32_t osr_node, state, flags, reserved;
};
struct arc_record {
  std::uint32_t source, target, cost, duration;
  std::uint32_t distance_mm, segment_id, flags, reserved;
};
struct segment_record {
  std::uint32_t first_point, point_count, way;
  // UINT32_MAX on one side denotes a dangling geometry endpoint which OSR
  // did not retain as a routing node. That side has no endpoint_record.
  std::uint32_t from_osr_node, to_osr_node, flags;
  double cost_speed_mps, duration_speed_mps;
  std::uint32_t fixed_cost, reserved;
};
struct point_record { double lat, lon; };
struct endpoint_record { std::uint32_t segment, node, roles, side; };

static_assert(sizeof(node_record) == 32);
static_assert(sizeof(arc_record) == 32);
static_assert(sizeof(segment_record) == 48);
static_assert(sizeof(point_record) == 16);
static_assert(sizeof(endpoint_record) == 16);

inline std::uint32_t checked_u32(std::uint64_t value,
                                 std::string const& description) {
  // UINT32_MAX is reserved for invalid IDs throughout the importer.
  if (value >= std::numeric_limits<std::uint32_t>::max()) {
    throw std::runtime_error(description + " exceeds ASTER's u32 capacity");
  }
  return static_cast<std::uint32_t>(value);
}

template <typename T> class record_writer {
 public:
  explicit record_writer(std::filesystem::path const& path) {
    file_.exceptions(std::ios::failbit | std::ios::badbit);
    file_.open(path, std::ios::binary | std::ios::trunc);
  }
  void write(T const& value) {
    static_assert(std::is_trivially_copyable_v<T>);
    file_.write(reinterpret_cast<char const*>(&value), sizeof(T));
    ++count_;
  }
  void close() { file_.close(); }
  std::uint64_t count() const { return count_; }
 private:
  std::ofstream file_;
  std::uint64_t count_ = 0;
};

template <typename T, typename Fn>
void read_records(std::filesystem::path const& path, Fn&& fn) {
  auto const size = std::filesystem::file_size(path);
  if (size % sizeof(T) != 0) {
    throw std::runtime_error("truncated record file: " + path.string());
  }
  auto file = std::ifstream(path, std::ios::binary);
  file.exceptions(std::ios::badbit);
  if (!file) { throw std::runtime_error("cannot open " + path.string()); }
  auto buffer = std::array<T, 4096>{};
  std::uint64_t remaining = size / sizeof(T);
  while (remaining != 0) {
    auto const count = static_cast<std::size_t>(
        std::min<std::uint64_t>(remaining, buffer.size()));
    auto const bytes = count * sizeof(T);
    file.read(reinterpret_cast<char*>(buffer.data()), bytes);
    if (file.gcount() != static_cast<std::streamsize>(bytes)) {
      throw std::runtime_error("short read: " + path.string());
    }
    for (std::size_t i = 0; i != count; ++i) { fn(buffer[i]); }
    remaining -= count;
  }
}

inline void prepare_output(std::filesystem::path const& output) {
  if (std::filesystem::exists(output) &&
      !std::filesystem::is_empty(output)) {
    throw std::runtime_error("output directory must be empty: " + output.string());
  }
  std::filesystem::create_directories(output);
}

}  // namespace aster
