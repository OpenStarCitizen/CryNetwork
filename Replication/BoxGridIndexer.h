#pragma once

#include <algorithm>
#include <cstdint>

#include <CryMath/Cry_Math.h>
#include <CryMath/Cry_Geo.h>

class CBoxGridIndexer
{
public:
	CBoxGridIndexer()
		: m_posOffset(0.0, 0.0, 0.0)
		, m_cellScale(0.0, 0.0, 0.0)
		, m_gridDimensions{ 0u, 0u, 0u }
		, m_depositMasks{ 0u, 0u, 0u }
		, m_totalBits(0u)
	{
	}

	CBoxGridIndexer(const Vec3_tpl<double>& minBounds, const Vec3_tpl<double>& maxBounds, const unsigned int bitsPerAxis[3])
		: m_posOffset(0.0, 0.0, 0.0)
		, m_cellScale(0.0, 0.0, 0.0)
		, m_gridDimensions{ 0u, 0u, 0u }
		, m_depositMasks{ 0u, 0u, 0u }
		, m_totalBits(0u)
	{
		Initialize(minBounds, maxBounds, bitsPerAxis[0], bitsPerAxis[1], bitsPerAxis[2]);
	}

	void Initialize(const Vec3_tpl<double>& minBounds, const Vec3_tpl<double>& maxBounds, unsigned int xBits, unsigned int yBits, unsigned int zBits)
	{
		m_posOffset = minBounds;
		const unsigned int axisBits[3] = { xBits, yBits, zBits };
		m_totalBits = xBits + yBits + zBits;

		for (unsigned int axis = 0u; axis < 3u; ++axis)
		{
			const unsigned int bits = axisBits[axis];
			m_gridDimensions[axis] = bits < 32u ? (1u << bits) : 0xFFFFFFFFu;
			const double extent = maxBounds[axis] - minBounds[axis];
			m_cellScale[axis] = extent > 0.0 ? static_cast<double>(m_gridDimensions[axis]) / extent : 0.0;
			m_depositMasks[axis] = 0u;
		}

		unsigned int remainingBits[3] = { xBits, yBits, zBits };
		unsigned int outBit = 0u;
		unsigned int axisBit[3] = { 0u, 0u, 0u };
		while (outBit < m_totalBits && outBit < 32u)
		{
			bool anyAssigned = false;
			for (unsigned int axis = 0u; axis < 3u; ++axis)
			{
				if (axisBit[axis] < remainingBits[axis] && outBit < 32u)
				{
					m_depositMasks[axis] |= (1u << outBit);
					++axisBit[axis];
					++outBit;
					anyAssigned = true;
				}
			}
			if (!anyAssigned)
			{
				break;
			}
		}
	}

	unsigned int GetCellIndex(const Vec3_tpl<double>& worldPos) const
	{
		unsigned int index = 0u;
		for (unsigned int axis = 0u; axis < 3u; ++axis)
		{
			const unsigned int coord = QuantizeAxis(worldPos[axis], axis);
			index |= DepositBits(coord, m_depositMasks[axis]);
		}
		return index;
	}

	void GetCellCoords(unsigned int cellIndex, unsigned int outCoords[3]) const
	{
		for (unsigned int axis = 0u; axis < 3u; ++axis)
		{
			outCoords[axis] = ExtractBits(cellIndex, m_depositMasks[axis]);
		}
	}

	void GetCellBounds(unsigned int cellIndex, Vec3_tpl<double>& outMin, Vec3_tpl<double>& outMax) const
	{
		unsigned int coords[3] = { 0u, 0u, 0u };
		GetCellCoords(cellIndex, coords);
		for (unsigned int axis = 0u; axis < 3u; ++axis)
		{
			const double invScale = m_cellScale[axis] > 0.0 ? (1.0 / m_cellScale[axis]) : 0.0;
			outMin[axis] = m_posOffset[axis] + static_cast<double>(coords[axis]) * invScale;
			outMax[axis] = m_posOffset[axis] + static_cast<double>(coords[axis] + 1u) * invScale;
		}
	}

	unsigned int GetTotalBits() const
	{
		return m_totalBits;
	}

	unsigned int GetMaxCellCount() const
	{
		return m_totalBits < 32u ? (1u << m_totalBits) : 0xFFFFFFFFu;
	}

	const Vec3_tpl<double>& GetPosOffset() const
	{
		return m_posOffset;
	}

	const Vec3_tpl<double>& GetCellScale() const
	{
		return m_cellScale;
	}

	const unsigned int* GetGridDimensions() const
	{
		return m_gridDimensions;
	}

	const unsigned int* GetDepositMasks() const
	{
		return m_depositMasks;
	}

private:
	unsigned int QuantizeAxis(double value, unsigned int axis) const
	{
		const unsigned int dim = m_gridDimensions[axis];
		if (dim == 0u || m_cellScale[axis] <= 0.0)
		{
			return 0u;
		}
		const double scaled = (value - m_posOffset[axis]) * m_cellScale[axis];
		if (scaled <= 0.0)
		{
			return 0u;
		}
		const double maxCoord = static_cast<double>(dim - 1u);
		if (scaled >= maxCoord)
		{
			return dim - 1u;
		}
		return static_cast<unsigned int>(scaled);
	}

	static unsigned int DepositBits(unsigned int value, unsigned int mask)
	{
		unsigned int result = 0u;
		unsigned int srcBit = 1u;
		for (unsigned int bit = 0u; bit < 32u && mask != 0u; ++bit)
		{
			const unsigned int testBit = 1u << bit;
			if ((mask & testBit) != 0u)
			{
				if ((value & srcBit) != 0u)
				{
					result |= testBit;
				}
				srcBit <<= 1u;
				mask &= ~testBit;
			}
		}
		return result;
	}

	static unsigned int ExtractBits(unsigned int value, unsigned int mask)
	{
		unsigned int result = 0u;
		unsigned int dstBit = 1u;
		for (unsigned int bit = 0u; bit < 32u && mask != 0u; ++bit)
		{
			const unsigned int testBit = 1u << bit;
			if ((mask & testBit) != 0u)
			{
				if ((value & testBit) != 0u)
				{
					result |= dstBit;
				}
				dstBit <<= 1u;
				mask &= ~testBit;
			}
		}
		return result;
	}

	Vec3_tpl<double> m_posOffset;
	Vec3_tpl<double> m_cellScale;
	unsigned int m_gridDimensions[3];
	unsigned int m_depositMasks[3];
	unsigned int m_totalBits;
};
