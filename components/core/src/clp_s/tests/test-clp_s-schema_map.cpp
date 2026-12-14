#include <cstddef>
#include <cstdint>
#include <iterator>
#include <set>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include <clp_s/Defs.hpp>
#include <clp_s/Schema.hpp>
#include <clp_s/SchemaMap.hpp>

namespace {
/**
 * @param schema_map
 * @return Whether the IDs in `schema_map` are contiguous and start at zero.
 */
[[nodiscard]] auto schema_ids_are_zero_based_and_contiguous(clp_s::SchemaMap const& schema_map)
        -> bool;

/**
 * @param node_id
 * @return A schema containing a single unordered node with ID `node_id`.
 */
[[nodiscard]] auto make_schema(clp_s::mpt_node_id_t node_id) -> clp_s::Schema;

auto schema_ids_are_zero_based_and_contiguous(clp_s::SchemaMap const& schema_map) -> bool {
    std::set<int32_t> schema_ids;
    for (auto it{schema_map.schema_map_begin()}; schema_map.schema_map_end() != it; ++it) {
        schema_ids.emplace(it->second);
    }
    auto const num_schemas{static_cast<size_t>(
            std::distance(schema_map.schema_map_begin(), schema_map.schema_map_end())
    )};
    if (schema_ids.size() != num_schemas) {
        return false;
    }
    if (schema_ids.empty()) {
        return true;
    }
    return 0 == *schema_ids.begin()
           && static_cast<int32_t>(num_schemas - 1) == *schema_ids.rbegin();
}

auto make_schema(clp_s::mpt_node_id_t node_id) -> clp_s::Schema {
    clp_s::Schema schema;
    schema.insert_unordered(node_id);
    return schema;
}
}  // namespace

TEST_CASE("clp-s-schema-map-ids-restart-at-zero-after-clear", "[clp-s][schema-map]") {
    constexpr size_t cNumArchives{3};
    constexpr int32_t cNumSchemasPerArchive{4};

    clp_s::SchemaMap schema_map;
    for (size_t archive_idx{0}; archive_idx < cNumArchives; ++archive_idx) {
        // Use a different set of schemas for each archive so that IDs are newly assigned rather
        // than reused from a previous archive.
        std::vector<clp_s::Schema> schemas;
        auto const first_node_id{static_cast<int32_t>(archive_idx) * cNumSchemasPerArchive};
        for (int32_t i{0}; i < cNumSchemasPerArchive; ++i) {
            schemas.emplace_back(make_schema(first_node_id + i));
        }

        for (int32_t i{0}; i < cNumSchemasPerArchive; ++i) {
            REQUIRE(i == schema_map.add_schema(schemas.at(static_cast<size_t>(i))));
        }

        // Adding an existing schema returns its existing ID without allocating a new one.
        REQUIRE(0 == schema_map.add_schema(schemas.front()));
        REQUIRE(schema_ids_are_zero_based_and_contiguous(schema_map));

        schema_map.clear();
        REQUIRE(schema_map.schema_map_end() == schema_map.schema_map_begin());
    }

    // A schema that was assigned a non-zero ID before clearing is assigned ID zero afterwards.
    clp_s::SchemaMap reused_schema_map;
    auto const first_schema{make_schema(0)};
    auto const second_schema{make_schema(1)};
    REQUIRE(0 == reused_schema_map.add_schema(first_schema));
    REQUIRE(1 == reused_schema_map.add_schema(second_schema));
    reused_schema_map.clear();
    REQUIRE(0 == reused_schema_map.add_schema(second_schema));
    REQUIRE(1 == reused_schema_map.add_schema(first_schema));
    REQUIRE(schema_ids_are_zero_based_and_contiguous(reused_schema_map));
}
