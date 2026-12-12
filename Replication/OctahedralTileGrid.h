#pragma once

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <vector>

template<typename TCoord = double>
class COctahedralTileGrid
{
public:
	explicit COctahedralTileGrid(uint32_t subdivisions = 0)
		: m_subdivisions(std::min(subdivisions, 14u))
	{
	}

	uint32_t GetSubdivisions() const { return m_subdivisions; }
	uint32_t GetResolution() const { return 2u << m_subdivisions; }
	uint32_t GetTileCount() const { return 8u << (2 * m_subdivisions); }

	template<typename TVector>
	uint32_t GetTileIndex(const TVector& direction) const
	{
		const TCoord sum = std::abs(direction[0]) + std::abs(direction[1]) + std::abs(direction[2]);
		if (sum < TCoord(0.0001))
		{
			return 0;
		}

		const TCoord inverse = TCoord(1) / sum;
		TCoord x = direction[0] * inverse;
		TCoord y = direction[1] * inverse;
		if (direction[2] < 0)
		{
			const TCoord originalX = x;
			x = (1 - std::abs(y)) * (x >= 0 ? 1 : -1);
			y = (1 - std::abs(originalX)) * (y >= 0 ? 1 : -1);
		}

		const uint32_t resolution = GetResolution();
		const TCoord half = TCoord(resolution) * TCoord(0.5);
		x = (x + 1) * half;
		y = (y + 1) * half;
		const uint32_t column = std::min(static_cast<uint32_t>(x), resolution - 1);
		const uint32_t row = std::min(static_cast<uint32_t>(y), resolution - 1);
		const TCoord u = x - column;
		const TCoord v = y - row;
		const bool opposite = (x >= half) != (y >= half);
		const bool second = opposite ? v > u : u + v > 1;
		return (Spread(column) << 1) | (Spread(row) << 2) | static_cast<uint32_t>(second);
	}

	static uint32_t Child(uint32_t tile, uint32_t depth, uint32_t ordinal)
	{
		static const uint8_t offsets[4][4] = { {0, 1, 2, 4}, {3, 5, 6, 7}, {0, 2, 3, 6}, {1, 4, 5, 7} };
		const uint32_t quadrant = tile >> (2 * depth + 1);
		const uint32_t opposite = (quadrant ^ (quadrant >> 1)) & 1;
		return ((tile & ~1u) << 2) | offsets[2 * opposite + (tile & 1)][ordinal];
	}

	static uint32_t Parent(uint32_t tile, uint32_t depth)
	{
		const uint32_t base = (tile >> 2) & ~1u;
		for (uint32_t child = 0; child < 4; ++child)
		{
			if (Child(base, depth - 1, child) == tile)
			{
				return base;
			}
		}
		return base | 1;
	}

	std::vector<uint32_t> GetTilePath(uint32_t tile) const
	{
		std::vector<uint32_t> path(m_subdivisions + 1);
		for (uint32_t depth = m_subdivisions; depth > 0; --depth)
		{
			const uint32_t parent = Parent(tile, depth);
			while (Child(parent, depth - 1, path[depth]) != tile)
			{
				++path[depth];
			}
			tile = parent;
		}
		path[0] = tile;
		return path;
	}

private:
	static uint32_t Spread(uint32_t bits)
	{
		bits = (bits | (bits << 8)) & 0x00FF00FFu;
		bits = (bits | (bits << 4)) & 0x0F0F0F0Fu;
		bits = (bits | (bits << 2)) & 0x33333333u;
		return (bits | (bits << 1)) & 0x55555555u;
	}

	uint32_t m_subdivisions;
};
