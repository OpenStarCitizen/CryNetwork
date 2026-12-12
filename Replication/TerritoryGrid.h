#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>
#include "Replication/BoxGridIndexer.h"
#include "Replication/OctahedralTileGrid.h"
#include "Replication/Structs/STerritoryCellClaim.h"

class CTerritoryGrid
{
public:
	explicit CTerritoryGrid(const CBoxGridIndexer& box) : m_indexer(box) {}
	explicit CTerritoryGrid(const COctahedralTileGrid<>& oct) : m_indexer(oct) {}

	const CBoxGridIndexer* Box() const { return std::get_if<CBoxGridIndexer>(&m_indexer); }
	const COctahedralTileGrid<>* Oct() const { return std::get_if<COctahedralTileGrid<>>(&m_indexer); }

	template<typename TVector>
	uint32_t GetIndex(const TVector& position) const
	{
		if (const CBoxGridIndexer* box = Box())
		{
			return box->GetCellIndex(position);
		}
		return Oct()->GetTileIndex(position);
	}

	STerritoryCellClaim GetCell(uint32_t index) const
	{
		if (const CBoxGridIndexer* box = Box())
		{
			const CBoxGridIndexer::Coordinates coords = box->GetCellCoords(index);
			return {{coords.begin(), coords.end()}, {}};
		}
		return {Oct()->GetTilePath(index), {}};
	}

	bool Claim(const STerritoryCellClaim& cell, uint16_t owner)
	{
		if (const CBoxGridIndexer* box = Box())
		{
			if (cell.first.size() != 3 || (!cell.last.empty() && cell.last.size() != 3))
			{
				return false;
			}
			CBoxGridIndexer::Coordinates coords{};
			for (size_t axis = 0; axis < 3; ++axis)
			{
				coords[axis] = cell.first[axis];
				const uint32_t end = cell.last.empty() ? coords[axis] : cell.last[axis];
				if (coords[axis] > end || end >= box->GetGridDimensions()[axis])
				{
					return false;
				}
			}
			if (!cell.last.empty())
			{
				m_ranges.emplace_back(cell, owner);
				return true;
			}
			return m_owners.emplace(box->IndexFromCoords(coords), owner).second;
		}

		if (cell.first.empty() || !cell.last.empty() || cell.first.front() >= 8)
		{
			return false;
		}
		const uint32_t subdivisions = Oct()->GetSubdivisions();
		uint32_t tile = cell.first.front();
		uint32_t depth = 0;
		while (depth < subdivisions && depth + 1 < cell.first.size())
		{
			const uint32_t ordinal = cell.first[depth + 1];
			if (ordinal >= 4)
			{
				return false;
			}
			tile = COctahedralTileGrid<>::Child(tile, depth, ordinal);
			++depth;
		}
		m_minDepth = std::min(m_minDepth, depth);
		return m_owners.emplace(TileKey(tile, depth), owner).second;
	}

	template<typename TVector>
	uint16_t Resolve(const TVector& position, uint16_t inherited) const
	{
		uint32_t index = GetIndex(position);
		uint16_t owner = 0xFFFF;
		if (const CBoxGridIndexer* box = Box())
		{
			owner = Lookup(index);
			if (!m_ranges.empty())
			{
				const CBoxGridIndexer::Coordinates coords = box->GetCellCoords(index);
				for (const std::pair<STerritoryCellClaim, uint16_t>& range : m_ranges)
				{
					const STerritoryCellClaim& cell = range.first;
					if (coords[0] >= cell.first[0] && coords[0] <= cell.last[0] &&
						coords[1] >= cell.first[1] && coords[1] <= cell.last[1] &&
						coords[2] >= cell.first[2] && coords[2] <= cell.last[2])
					{
						owner = std::min(owner, range.second);
					}
				}
			}
		}
		else
		{
			uint32_t depth = Oct()->GetSubdivisions();
			while (true)
			{
				owner = std::min(owner, Lookup(TileKey(index, depth)));
				if (depth <= m_minDepth)
				{
					break;
				}
				index = COctahedralTileGrid<>::Parent(index, depth);
				--depth;
			}
		}
		return owner == 0xFFFF ? inherited : owner;
	}

private:
	static uint64_t TileKey(uint32_t tile, uint32_t depth)
	{
		return (uint64_t(depth) << 32) | tile;
	}

	uint16_t Lookup(uint64_t index) const
	{
		const std::unordered_map<uint64_t, uint16_t>::const_iterator entry = m_owners.find(index);
		return entry == m_owners.end() ? 0xFFFF : entry->second;
	}

	std::variant<CBoxGridIndexer, COctahedralTileGrid<>> m_indexer;
	std::unordered_map<uint64_t, uint16_t> m_owners;
	std::vector<std::pair<STerritoryCellClaim, uint16_t>> m_ranges;
	uint32_t m_minDepth = 14;
};
