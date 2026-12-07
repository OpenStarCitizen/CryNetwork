#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>

#include <CryMath/Cry_Math.h>

template <typename TCoord = double>
class COctahedralTileGrid
{
public:
	explicit COctahedralTileGrid(uint32_t resolution = 1u)
		: m_resolution(resolution > 0u ? resolution : 1u)
	{
	}

	void SetResolution(uint32_t resolution)
	{
		m_resolution = resolution > 0u ? resolution : 1u;
	}

	uint32_t GetResolution() const
	{
		return m_resolution;
	}

	uint32_t GetTileCount() const
	{
		return m_resolution * m_resolution;
	}

	static Vec2_tpl<TCoord> EncodeDirection(const Vec3_tpl<TCoord>& direction)
	{
		const TCoord absSum = std::abs(direction.x) + std::abs(direction.y) + std::abs(direction.z);
		if (absSum <= static_cast<TCoord>(0))
		{
			return Vec2_tpl<TCoord>(static_cast<TCoord>(0.5), static_cast<TCoord>(0.5));
		}

		TCoord octX = direction.x / absSum;
		TCoord octY = direction.y / absSum;
		if (direction.z < static_cast<TCoord>(0))
		{
			const TCoord foldedX = (static_cast<TCoord>(1) - std::abs(octY)) * (octX >= static_cast<TCoord>(0) ? static_cast<TCoord>(1) : static_cast<TCoord>(-1));
			const TCoord foldedY = (static_cast<TCoord>(1) - std::abs(octX)) * (octY >= static_cast<TCoord>(0) ? static_cast<TCoord>(1) : static_cast<TCoord>(-1));
			octX = foldedX;
			octY = foldedY;
		}

		return Vec2_tpl<TCoord>(
			octX * static_cast<TCoord>(0.5) + static_cast<TCoord>(0.5),
			octY * static_cast<TCoord>(0.5) + static_cast<TCoord>(0.5));
	}

	static Vec3_tpl<TCoord> DecodeDirection(const Vec2_tpl<TCoord>& uv)
	{
		const TCoord octX = uv.x * static_cast<TCoord>(2) - static_cast<TCoord>(1);
		const TCoord octY = uv.y * static_cast<TCoord>(2) - static_cast<TCoord>(1);
		Vec3_tpl<TCoord> dir(
			octX,
			octY,
			static_cast<TCoord>(1) - std::abs(octX) - std::abs(octY));

		if (dir.z < static_cast<TCoord>(0))
		{
			const TCoord oldX = dir.x;
			dir.x = (static_cast<TCoord>(1) - std::abs(dir.y)) * (oldX >= static_cast<TCoord>(0) ? static_cast<TCoord>(1) : static_cast<TCoord>(-1));
			dir.y = (static_cast<TCoord>(1) - std::abs(oldX)) * (dir.y >= static_cast<TCoord>(0) ? static_cast<TCoord>(1) : static_cast<TCoord>(-1));
		}

		dir.Normalize();
		return dir;
	}

	uint32_t GetTileIndex(const Vec3_tpl<TCoord>& direction) const
	{
		const Vec2_tpl<TCoord> uv = EncodeDirection(direction);
		const uint32_t maxCoord = m_resolution - 1u;
		const TCoord scaledX = std::clamp(uv.x, static_cast<TCoord>(0), static_cast<TCoord>(1)) * static_cast<TCoord>(m_resolution);
		const TCoord scaledY = std::clamp(uv.y, static_cast<TCoord>(0), static_cast<TCoord>(1)) * static_cast<TCoord>(m_resolution);
		const uint32_t tileX = std::min(static_cast<uint32_t>(scaledX), maxCoord);
		const uint32_t tileY = std::min(static_cast<uint32_t>(scaledY), maxCoord);
		return tileY * m_resolution + tileX;
	}

	Vec3_tpl<TCoord> GetTileCenterDirection(uint32_t tileIndex) const
	{
		const uint32_t tileX = tileIndex % m_resolution;
		const uint32_t tileY = tileIndex / m_resolution;
		const TCoord invResolution = static_cast<TCoord>(1) / static_cast<TCoord>(m_resolution);
		const Vec2_tpl<TCoord> uv(
			(static_cast<TCoord>(tileX) + static_cast<TCoord>(0.5)) * invResolution,
			(static_cast<TCoord>(tileY) + static_cast<TCoord>(0.5)) * invResolution);
		return DecodeDirection(uv);
	}

private:
	uint32_t m_resolution;
};
