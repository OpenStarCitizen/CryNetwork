#pragma once

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>

class CBoxGridIndexer
{
public:
	using Coordinates = std::array<uint32_t, 3>;
	using Position = std::array<double, 3>;

	bool Initialize(const Position& cellSize, const Coordinates& dimensions)
	{
		Coordinates remaining{};
		unsigned int total = 0;
		for (unsigned int axis = 0; axis < 3; ++axis)
		{
			if (dimensions[axis] == 0 || cellSize[axis] < 0.0001 || !std::isfinite(cellSize[axis] * 0.5 * dimensions[axis]))
			{
				return false;
			}
			for (uint32_t value = dimensions[axis] - 1; value != 0; value >>= 1)
			{
				++remaining[axis];
				++total;
			}
		}
		if (total > 32)
		{
			return false;
		}

		m_cellSize = cellSize;
		m_gridDimensions = dimensions;
		m_totalBits = total;
		m_depositMasks = {};
		for (unsigned int axis = 0; axis < 3; ++axis)
		{
			m_posOffset[axis] = cellSize[axis] * 0.5 * dimensions[axis];
			m_cellScale[axis] = 1.0 / cellSize[axis];
		}
		for (unsigned int bit = 0; bit < total; )
		{
			for (unsigned int axis = 0; axis < 3; ++axis)
			{
				if (remaining[axis] != 0)
				{
					m_depositMasks[axis] |= 1u << bit;
					++bit;
					--remaining[axis];
				}
			}
		}
		return true;
	}

	template<typename TVector>
	uint32_t GetCellIndex(const TVector& position) const
	{
		Coordinates coords{};
		for (unsigned int axis = 0; axis < 3; ++axis)
		{
			const double scaled = (position[axis] + m_posOffset[axis]) * m_cellScale[axis];
			coords[axis] = static_cast<uint32_t>(std::clamp(scaled, 0.0, double(m_gridDimensions[axis] - 1)));
		}
		return IndexFromCoords(coords);
	}

	uint32_t IndexFromCoords(const Coordinates& coords) const
	{
		uint32_t index = 0;
		for (unsigned int axis = 0; axis < 3; ++axis)
		{
			uint32_t value = coords[axis];
			for (uint32_t mask = m_depositMasks[axis]; mask; mask &= mask - 1)
			{
				if (value & 1)
				{
					index |= mask & (0u - mask);
				}
				value >>= 1;
			}
		}
		return index;
	}

	Coordinates GetCellCoords(uint32_t index) const
	{
		Coordinates coords{};
		for (unsigned int axis = 0; axis < 3; ++axis)
		{
			uint32_t bit = 1;
			for (uint32_t mask = m_depositMasks[axis]; mask; mask &= mask - 1)
			{
				if (index & (mask & (0u - mask)))
				{
					coords[axis] |= bit;
				}
				bit <<= 1;
			}
		}
		return coords;
	}

	const Position& GetCellSize() const { return m_cellSize; }
	const Coordinates& GetGridDimensions() const { return m_gridDimensions; }
	unsigned int GetTotalBits() const { return m_totalBits; }
	uint64_t GetMaxCellCount() const { return uint64_t(1) << m_totalBits; }

private:
	Position m_posOffset{};
	Position m_cellScale{};
	Position m_cellSize{};
	Coordinates m_gridDimensions{1, 1, 1};
	Coordinates m_depositMasks{};
	unsigned int m_totalBits = 0;
};
