#pragma once

#include <cmath>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <jansson.h>
#include "Replication/Structs/SPendingConfig.h"

namespace cig::territory
{
	using Document = std::unique_ptr<json_t, decltype(&json_decref)>;
	inline const char* const protectionNames[] = { "Unprotected", "Protected", "Exclusive" };

	inline bool ReadUInt(json_t* value, uint32_t& result)
	{
		if (!json_is_number(value))
		{
			return false;
		}
		const double number = json_number_value(value);
		if (number < 0 || number > UINT32_MAX || number != std::floor(number))
		{
			return false;
		}
		result = static_cast<uint32_t>(number);
		return true;
	}

	inline bool ParseDgsClaimParams(json_t* object, SDGSClaimParams& params)
	{
		if (!json_is_object(object))
		{
			return false;
		}
		json_t* label = json_object_get(object, "Label");
		json_t* bias = json_object_get(object, "ReservedBias");
		json_t* protection = json_object_get(object, "OverloadProtection");
		json_t* fresh = json_object_get(object, "RequireFreshDgs");
		if ((label && !json_is_string(label)) || (bias && !json_is_number(bias)) ||
			(protection && !json_is_string(protection)) || (fresh && !json_is_boolean(fresh)))
		{
			return false;
		}
		if (protection)
		{
			unsigned int index = 0;
			while (index < 3 && _stricmp(json_string_value(protection), protectionNames[index]) != 0)
			{
				++index;
			}
			if (index == 3)
			{
				return false;
			}
			params.protection = static_cast<EDGSClaimOverloadProtection>(index);
		}
		if (label)
		{
			params.label = json_string_value(label);
		}
		if (bias)
		{
			params.SetReservation(static_cast<float>(json_number_value(bias)));
		}
		if (fresh)
		{
			params.requireFreshDgs = json_is_true(fresh);
		}
		return true;
	}

	inline std::unique_ptr<CTerritoryGrid> ParseGrid(json_t* group)
	{
		json_t* box = json_object_get(group, "BoxGrid");
		json_t* oct = json_object_get(group, "OctGrid");
		if (box && !oct)
		{
			json_t* sizes = json_object_get(box, "CellSize");
			json_t* dims = json_object_get(box, "GridDims");
			if (json_array_size(sizes) != 3 || json_array_size(dims) != 3)
			{
				return nullptr;
			}
			CBoxGridIndexer::Position cellSize{};
			CBoxGridIndexer::Coordinates dimensions{};
			for (size_t axis = 0; axis < 3; ++axis)
			{
				cellSize[axis] = json_number_value(json_array_get(sizes, axis));
				if (!ReadUInt(json_array_get(dims, axis), dimensions[axis]))
				{
					return nullptr;
				}
			}
			CBoxGridIndexer indexer;
			if (indexer.Initialize(cellSize, dimensions))
			{
				return std::make_unique<CTerritoryGrid>(indexer);
			}
		}
		uint32_t depth = 0;
		if (oct && !box && ReadUInt(json_object_get(oct, "Subdivisions"), depth) && depth <= 14)
		{
			return std::make_unique<CTerritoryGrid>(COctahedralTileGrid<>(depth));
		}
		return nullptr;
	}

	inline bool ReadTuple(json_t* tuple, std::vector<uint32_t>& values)
	{
		const size_t count = json_array_size(tuple);
		if (count == 0)
		{
			return false;
		}
		values.resize(count);
		for (size_t i = 0; i < count; ++i)
		{
			if (!ReadUInt(json_array_get(tuple, i), values[i]))
			{
				return false;
			}
		}
		return true;
	}

	template<typename TNormalize>
	std::optional<SPendingConfig> ParseTerritoryConfig(json_t* root, const char* level, const SDGSClaimParams& defaults,
		bool releaseUnused, const TNormalize& normalize)
	{
		uint32_t version = 0;
		const char* configuredLevel = json_string_value(json_object_get(root, "LevelName"));
		if (!ReadUInt(json_object_get(root, "Version"), version) || version != 4 ||
			(level && *level && (!configuredLevel || _stricmp(level, configuredLevel) != 0)))
		{
			return std::nullopt;
		}
		SPendingConfig config;
		std::unordered_set<std::string> names;
		std::unordered_map<std::string, size_t> groups;
		std::vector<json_t*> accepted;
		json_t* territories = json_object_get(root, "Territories");
		for (size_t i = 0; i < json_array_size(territories); ++i)
		{
			json_t* object = json_array_get(territories, i);
			const char* name = json_string_value(json_object_get(object, "Name"));
			if (!name || !names.emplace(name).second)
			{
				continue;
			}
			if (config.territories.size() >= 0xFFFE)
			{
				return std::nullopt;
			}
			accepted.push_back(object);
			const uint16_t index = static_cast<uint16_t>(config.territories.size());
			STerritory& territory = config.territories.emplace_back();
			territory.name = name;
			json_t* release = json_object_get(object, "ReleaseViewOnUnused");
			territory.explicitRelease = json_is_boolean(release);
			territory.releaseViewOnUnused = territory.explicitRelease ? json_is_true(release) : releaseUnused;
			SDGSClaimParams params = defaults;
			if (const char* label = json_string_value(json_object_get(object, "UnitClaimLabel")))
			{
				params.label = label;
				territory.explicitLabel = true;
			}
			json_t* bias = json_object_get(object, "LoadCostBias");
			if (json_is_number(bias))
			{
				params.SetReservation(static_cast<float>(json_number_value(bias)));
			}
			territory.explicitBias = json_is_number(bias);
			json_t* overrides = json_object_get(object, "DgsClaimParams");
			if (ParseDgsClaimParams(overrides, params))
			{
				territory.explicitLabel |= json_object_get(overrides, "Label") != nullptr;
				territory.explicitBias |= json_object_get(overrides, "ReservedBias") != nullptr;
				territory.explicitProtection = json_object_get(overrides, "OverloadProtection") != nullptr;
				territory.explicitFresh = json_object_get(overrides, "RequireFreshDgs") != nullptr;
			}
			territory.claim = std::make_unique<CDGSClaim>(std::move(params), true);
			json_t* roots = json_object_get(object, "StreamingGroups");
			for (size_t j = 0; j < json_array_size(roots); ++j)
			{
				json_t* source = json_array_get(roots, j);
				const char* groupName = json_string_value(json_object_get(source, "Name"));
				const char* guid = json_string_value(json_object_get(source, "SuperGUID"));
				if (!groupName || !guid)
				{
					continue;
				}
				std::unique_ptr<CTerritoryGrid> grid;
				if (json_object_get(source, "BoxGrid") || json_object_get(source, "OctGrid"))
				{
					if (territory.gridHost != SIZE_MAX)
					{
						continue;
					}
					grid = ParseGrid(source);
					if (!grid)
					{
						continue;
					}
				}
				std::string key = normalize(guid);
				const size_t groupIndex = config.groups.size();
				if (key.empty() || !groups.emplace(key, groupIndex).second)
				{
					continue;
				}
				SStreamingGroupData& group = config.groups.emplace_back();
				group.name = groupName;
				group.superGUID = std::move(key);
				group.territoryIndex = index;
				territory.groups.push_back(groupIndex);
				if (grid)
				{
					group.grid = std::move(grid);
					territory.gridHost = groupIndex;
				}
			}
		}
		for (size_t i = 0; i < accepted.size(); ++i)
		{
			STerritory& territory = config.territories[i];
			for (bool box : {true, false})
			{
				json_t* claim = json_object_get(accepted[i], box ? "BoxCells" : "OctTiles");
				const char* guid = json_string_value(json_object_get(claim, "SuperGUID"));
				if (!guid)
				{
					continue;
				}
				const std::unordered_map<std::string, size_t>::const_iterator host = groups.find(normalize(guid));
				if (host == groups.end())
				{
					continue;
				}
				const SStreamingGroupData& group = config.groups[host->second];
				if (!group.grid || box != (group.grid->Box() != nullptr))
				{
					continue;
				}
				json_t* cells = json_object_get(claim, "Cells");
				for (size_t j = 0; j < json_array_size(cells); ++j)
				{
					json_t* tuple = json_array_get(cells, j);
					json_t* first = json_array_get(tuple, 0);
					STerritoryCellClaim cell;
					if (json_is_array(first))
					{
						if (!box || json_array_size(tuple) != 2 || !ReadTuple(json_array_get(tuple, 1), cell.last))
						{
							continue;
						}
						tuple = first;
					}
					if (ReadTuple(tuple, cell.first) && group.grid->Claim(cell, static_cast<uint16_t>(i)))
					{
						(box ? territory.boxCells : territory.octTiles).push_back(std::move(cell));
						(box ? territory.boxHost : territory.octHost) = host->second;
						territory.parent = group.territoryIndex;
					}
				}
			}
		}
		if (config.territories.empty())
		{
			return std::nullopt;
		}
		return config;
	}

	template<typename TTuple>
	json_t* WriteTuple(const TTuple& tuple)
	{
		json_t* array = json_array();
		for (uint32_t value : tuple)
		{
			json_array_append_new(array, json_integer(value));
		}
		return array;
	}

	inline Document WriteTerritoryConfig(const SPendingConfig& config, const char* level, std::vector<json_t*>& groups)
	{
		Document result(json_object(), json_decref);
		json_object_set_new(result.get(), "Version", json_integer(4));
		if (level && *level)
		{
			json_object_set_new(result.get(), "LevelName", json_string(level));
		}
		json_t* list = json_array();
		json_object_set_new(result.get(), "Territories", list);
		groups.assign(config.groups.size(), nullptr);
		for (const STerritory& territory : config.territories)
		{
			json_t* object = json_object();
			json_array_append_new(list, object);
			json_object_set_new(object, "Name", json_string(territory.name.c_str()));
			if (territory.explicitRelease)
			{
				json_object_set_new(object, "ReleaseViewOnUnused", json_boolean(territory.releaseViewOnUnused));
			}
			const SDGSClaimParams& params = territory.claim->GetParams();
			if (territory.explicitLabel || territory.explicitBias || territory.explicitProtection || territory.explicitFresh)
			{
				json_t* claim = json_object();
				json_object_set_new(object, "DgsClaimParams", claim);
				if (territory.explicitLabel)
				{
					json_object_set_new(claim, "Label", json_string(params.label.c_str()));
				}
				if (territory.explicitBias)
				{
					json_object_set_new(claim, "ReservedBias", json_real(params.reservedBias));
				}
				if (territory.explicitProtection)
				{
					json_object_set_new(claim, "OverloadProtection", json_string(protectionNames[static_cast<unsigned int>(params.protection)]));
				}
				if (territory.explicitFresh)
				{
					json_object_set_new(claim, "RequireFreshDgs", json_boolean(params.requireFreshDgs));
				}
			}
			json_t* debug = json_object();
			json_object_set_new(object, "Debug", debug);
			json_object_set_new(debug, "EntityCount", json_integer(territory.entityCount));
			if (territory.parent < config.territories.size())
			{
				json_object_set_new(debug, "Parent", json_string(config.territories[territory.parent].name.c_str()));
			}
			json_t* roots = json_array();
			json_object_set_new(object, "StreamingGroups", roots);
			for (size_t index : territory.groups)
			{
				const SStreamingGroupData& group = config.groups[index];
				json_t* root = json_object();
				groups[index] = root;
				json_array_append_new(roots, root);
				json_object_set_new(root, "Name", json_string(group.name.c_str()));
				json_object_set_new(root, "SuperGUID", json_string(group.superGUID.c_str()));
				if (!group.grid)
				{
					continue;
				}
				json_t* grid = json_object();
				if (const CBoxGridIndexer* box = group.grid->Box())
				{
					json_object_set_new(root, "BoxGrid", grid);
					json_t* sizes = json_array();
					json_object_set_new(grid, "CellSize", sizes);
					for (double size : box->GetCellSize())
					{
						json_array_append_new(sizes, json_real(size));
					}
					json_object_set_new(grid, "GridDims", WriteTuple(box->GetGridDimensions()));
				}
				else
				{
					json_object_set_new(root, "OctGrid", grid);
					json_object_set_new(grid, "Subdivisions", json_integer(group.grid->Oct()->GetSubdivisions()));
				}
			}
			for (bool box : {true, false})
			{
				const size_t host = box ? territory.boxHost : territory.octHost;
				if (host == SIZE_MAX)
				{
					continue;
				}
				json_t* ownership = json_object();
				json_object_set_new(object, box ? "BoxCells" : "OctTiles", ownership);
				json_object_set_new(ownership, "SuperGUID", json_string(config.groups[host].superGUID.c_str()));
				json_t* cells = json_array();
				json_object_set_new(ownership, "Cells", cells);
				for (const STerritoryCellClaim& cell : box ? territory.boxCells : territory.octTiles)
				{
					json_t* tuple = WriteTuple(cell.first);
					if (!cell.last.empty())
					{
						json_t* range = json_array();
						json_array_append_new(range, tuple);
						json_array_append_new(range, WriteTuple(cell.last));
						tuple = range;
					}
					json_array_append_new(cells, tuple);
				}
			}
		}
		return result;
	}
}
