#ifndef CLP_S_SCHEMAMAP_HPP
#define CLP_S_SCHEMAMAP_HPP

#include <cstddef>
#include <cstdint>
#include <map>
#include <string>

#include "Schema.hpp"

namespace clp_s {
class SchemaMap {
public:
    using schema_map_t = std::map<Schema, int32_t>;

    /**
     * Return a schema's Id and add the schema to the
     * schema map if it does not already exist.
     * @param schema
     * @return the Id of the schema
     */
    int32_t add_schema(Schema const& schema);

    /**
     * Write the contents of the SchemaMap to the schema map file
     * @param archives_dir
     * @param compression_level
     * @return the compressed size of the SchemaMap in bytes
     */
    [[nodiscard]] size_t store(std::string const& archives_dir, int compression_level);

    /**
     * Clears the schema map and resets schema ID assignment, so that the next schema added is
     * assigned ID zero.
     */
    auto clear() -> void {
        m_schema_map.clear();
        m_current_schema_id = 0;
    }

    /**
     * Get const iterators into the schema map
     * @return const it to the schema map
     */
    [[nodiscard]] schema_map_t::const_iterator schema_map_begin() const {
        return m_schema_map.cbegin();
    }

    [[nodiscard]] schema_map_t::const_iterator schema_map_end() const {
        return m_schema_map.cend();
    }

private:
    int32_t m_current_schema_id{0};
    schema_map_t m_schema_map;
};
}  // namespace clp_s

#endif  // CLP_S_SCHEMAMAP_HPP
